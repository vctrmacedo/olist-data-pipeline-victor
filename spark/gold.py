"""Gold: tabelas prontas para o BI. Lê a Silver (Parquet no MinIO), grava a Gold no MinIO e uma cópia no Postgres.

O filtro de período do YAML (`periodo.data_inicio` a `periodo.data_fim`, pela data da compra) é aplicado
aqui, e só aqui, pela função `filtrar_periodo`. A conferência de qualidade usa a mesma função.

Regras de negócio (PLANEJAMENTO.md, seções 4.7 e 4.8):
  - Receita: pedidos que não foram cancelados nem ficaram indisponíveis. Faturamento sem frete = soma de `preco`;
    com frete = preço + frete.
  - Perdas: valor dos pedidos `canceled` (cancelamento) e `unavailable` (indisponibilidade). Pedido sem itens usa o
    valor pago (`valor_total` da Silver já faz isso).
  - Notas: só entra a avaliação `conta_na_media` (a mais recente do pedido, contada uma vez). A nota de um pedido
    conta uma vez para cada categoria e para cada vendedor dele, e não uma por item.
  - Logística: só pedidos entregues, com datas coerentes (`data_incoerente` falso).

Contagens de pedidos NÃO podem ser somadas entre categorias (um pedido pode ter várias) nem entre vendedores.
Cada função recebe e devolve DataFrames, para poder ser testada com amostras pequenas (tests/spark/test_gold.py).
"""
import sys
import time

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import config

DINHEIRO = T.DecimalType(14, 2)
STATUS_SEM_RECEITA = ("canceled", "unavailable")
CURVA_A = 80.0   # vendedores que juntos fazem até 80% do faturamento
CURVA_B = 95.0   # até 95%; o resto é C

TABELAS = ["fato_itens", "vendas_diaria", "vendas_mensal", "vendas_categoria", "perdas", "logistica_estado",
           "logistica_vendedor", "satisfacao", "pagamentos", "ranking_vendedores"]


# --- Período e utilidades -------------------------------------------------------------

def filtrar_periodo(df: DataFrame, coluna: str, data_inicio, data_fim) -> DataFrame:
    """Mantém as linhas cuja data (sem a hora) está entre data_inicio e data_fim, as duas inclusive."""
    dia = F.to_date(F.col(coluna))
    return df.filter((dia >= F.lit(str(data_inicio)).cast("date")) & (dia <= F.lit(str(data_fim)).cast("date")))


def _mes(coluna: str):
    """Primeiro dia do mês da data (ex.: 2017-11-24 vira 2017-11-01)."""
    return F.trunc(F.to_date(F.col(coluna)), "month")


def _media(coluna, casas: int = 2):
    return F.round(F.avg(coluna), casas)


def _percentual(parte, total, casas: int = 2):
    return F.round(parte.cast("double") * 100.0 / total.cast("double"), casas)


def faixa_atraso(dias_atraso):
    """Agrupa os dias de atraso (negativo = adiantado) em faixas; sem entrega fica nulo."""
    return (F.when(dias_atraso.isNull(), F.lit(None).cast("string"))
            .when(dias_atraso <= 0, "1 - sem atraso")
            .when(dias_atraso <= 3, "2 - 1 a 3 dias")
            .when(dias_atraso <= 7, "3 - 4 a 7 dias")
            .otherwise("4 - mais de 7 dias"))


def faixa_valor(valor):
    return (F.when(valor <= 50, "1 - até R$ 50")
            .when(valor <= 100, "2 - R$ 50 a 100")
            .when(valor <= 200, "3 - R$ 100 a 200")
            .when(valor <= 500, "4 - R$ 200 a 500")
            .otherwise("5 - acima de R$ 500"))


# --- Fato -----------------------------------------------------------------------------

def montar_fato_itens(itens: DataFrame, pedidos: DataFrame) -> DataFrame:
    """Um item por linha, com os dados do pedido. `pedidos` já deve estar filtrado pelo período.

    `conta_receita` é falso para pedidos cancelados ou indisponíveis (os itens deles ficam na tabela, mas
    não entram no faturamento).
    """
    p = pedidos.select(
        "order_id", "data_compra", F.to_date("data_compra").alias("data"), _mes("data_compra").alias("mes"),
        "status", (~F.col("status").isin(*STATUS_SEM_RECEITA)).alias("conta_receita"),
        "customer_unique_id", "cliente_estado", "cliente_cidade", "forma_pagamento_principal",
        "dias_atraso", "atrasado", "data_incoerente")
    return (itens.join(p, "order_id", "inner")
            .select(
                "order_id", "item", "data_compra", "data", "mes", "status", "conta_receita",
                "customer_unique_id", "cliente_estado", "cliente_cidade",
                "seller_id", "vendedor_estado", "vendedor_cidade",
                "product_id", "categoria", "categoria_en",
                F.col("preco").cast(DINHEIRO).alias("preco"),
                F.col("frete").cast(DINHEIRO).alias("frete"),
                (F.col("preco") + F.col("frete")).cast(DINHEIRO).alias("preco_com_frete"),
                "forma_pagamento_principal", "dias_atraso", "atrasado", "data_incoerente"))


# --- Vendas ---------------------------------------------------------------------------

def _vendas(fato: DataFrame, *chaves) -> DataFrame:
    """Métricas de venda (só receita) agrupadas pelas chaves. Pedidos são contados sem repetição."""
    v = (fato.filter("conta_receita").groupBy(*chaves).agg(
        F.countDistinct("order_id").alias("pedidos"),
        F.count("*").alias("itens"),
        F.sum("preco").alias("faturamento_sem_frete"),
        F.sum("frete").alias("frete_total")))
    com_frete = F.col("faturamento_sem_frete") + F.col("frete_total")
    return (v.withColumn("faturamento_com_frete", com_frete)
             .withColumn("ticket_medio", F.round(com_frete / F.col("pedidos"), 2).cast(DINHEIRO))
             .withColumn("ticket_medio_sem_frete", F.round(F.col("faturamento_sem_frete") / F.col("pedidos"), 2).cast(DINHEIRO)))


def montar_vendas_diaria(fato: DataFrame) -> DataFrame:
    return _vendas(fato, "data").orderBy("data")


def montar_vendas_categoria(fato: DataFrame) -> DataFrame:
    """Por mês e categoria. `pedidos` aqui não soma entre categorias: um pedido pode ter várias."""
    return _vendas(fato, "mes", "categoria", "categoria_en")


def montar_perdas(pedidos: DataFrame) -> DataFrame:
    """Receita perdida por mês, estado do cliente e motivo (cancelamento ou indisponibilidade).

    O conjunto de dados não traz a causa; o motivo é o próprio status do pedido.
    """
    return (pedidos.filter(F.col("status").isin(*STATUS_SEM_RECEITA))
            .withColumn("motivo", F.when(F.col("status") == "canceled", "cancelamento").otherwise("indisponibilidade"))
            .groupBy(_mes("data_compra").alias("mes"), F.col("cliente_estado").alias("estado"), "motivo")
            .agg(F.count("*").alias("pedidos"),
                 F.sum(F.when(F.col("qtd_itens") == 0, 1).otherwise(0)).alias("pedidos_sem_itens"),
                 F.sum(F.coalesce(F.col("valor_total"), F.lit(0))).cast(DINHEIRO).alias("valor_perdido")))


def montar_vendas_mensal(fato: DataFrame, perdas: DataFrame) -> DataFrame:
    """Por mês e estado do cliente: faturamento com e sem frete, frete total, ticket médio e perdas."""
    vendas = _vendas(fato, "mes", F.col("cliente_estado").alias("estado"))
    perdas_largas = perdas.groupBy("mes", "estado").agg(
        F.sum(F.when(F.col("motivo") == "cancelamento", F.col("valor_perdido"))).alias("perda_cancelamento"),
        F.sum(F.when(F.col("motivo") == "indisponibilidade", F.col("valor_perdido"))).alias("perda_indisponibilidade"),
        F.sum("pedidos").alias("pedidos_perdidos"))
    zero = lambda c: F.coalesce(F.col(c), F.lit(0))
    return (vendas.join(perdas_largas, ["mes", "estado"], "full_outer")
            .select(
                "mes", "estado",
                zero("pedidos").alias("pedidos"), zero("itens").alias("itens"),
                zero("faturamento_sem_frete").cast(DINHEIRO).alias("faturamento_sem_frete"),
                zero("frete_total").cast(DINHEIRO).alias("frete_total"),
                zero("faturamento_com_frete").cast(DINHEIRO).alias("faturamento_com_frete"),
                "ticket_medio", "ticket_medio_sem_frete",
                zero("perda_cancelamento").cast(DINHEIRO).alias("perda_cancelamento"),
                zero("perda_indisponibilidade").cast(DINHEIRO).alias("perda_indisponibilidade"),
                zero("pedidos_perdidos").alias("pedidos_perdidos")))


# --- Logística --------------------------------------------------------------------------

def _entregues_coerentes(pedidos: DataFrame) -> DataFrame:
    """Pedidos entregues, com data de entrega e sem datas incoerentes (estes distorceriam os prazos)."""
    return pedidos.filter((F.col("status") == "delivered") & F.col("data_entrega").isNotNull() & ~F.col("data_incoerente"))


def montar_logistica_estado(pedidos: DataFrame) -> DataFrame:
    """Por mês e estado do cliente: prazo real x prometido, % de atraso e peso do frete."""
    e = _entregues_coerentes(pedidos).withColumn(
        "dias_prometidos", F.datediff(F.to_date("data_entrega_estimada"), F.to_date("data_compra")))
    return (e.groupBy(_mes("data_compra").alias("mes"), F.col("cliente_estado").alias("estado")).agg(
        F.count("*").alias("pedidos_entregues"),
        _media("dias_entrega").alias("dias_entrega_medio"),
        _media("dias_prometidos").alias("dias_prometidos_medio"),
        _media("dias_atraso").alias("dias_atraso_medio"),
        F.sum(F.col("atrasado").cast("int")).alias("pedidos_atrasados"),
        F.sum("frete_total").cast(DINHEIRO).alias("frete_total"),
        F.sum("valor_itens").cast(DINHEIRO).alias("valor_itens"))
        .withColumn("pct_atraso", _percentual(F.col("pedidos_atrasados"), F.col("pedidos_entregues")))
        .withColumn("frete_pct_do_valor", _percentual(F.col("frete_total"), F.col("valor_itens"))))


def entregas_por_vendedor(pedidos: DataFrame, itens: DataFrame) -> DataFrame:
    """Uma linha por (pedido, vendedor) entregue: a postagem e o atraso do pedido são atribuídos a cada vendedor dele.

    O prazo de postagem do vendedor é o maior `data_limite_postagem` dos itens dele no pedido.
    """
    por_vendedor = itens.groupBy("order_id", "seller_id").agg(
        F.max("data_limite_postagem").alias("limite_postagem"), F.max("vendedor_estado").alias("vendedor_estado"))
    return (_entregues_coerentes(pedidos).join(por_vendedor, "order_id", "inner")
            .select("order_id", "seller_id", "vendedor_estado", _mes("data_compra").alias("mes"),
                    F.datediff(F.to_date("data_postagem"), F.to_date("data_compra")).alias("dias_postagem"),
                    (F.col("data_postagem") <= F.col("limite_postagem")).alias("postou_no_prazo"),
                    "atrasado"))


def _resumo_logistico(entregas: DataFrame, *chaves) -> DataFrame:
    return (entregas.groupBy(*chaves).agg(
        F.count("*").alias("pedidos_entregues"),
        F.sum(F.col("atrasado").cast("int")).alias("pedidos_atrasados"),
        _media("dias_postagem").alias("dias_postagem_medio"),
        F.sum(F.col("postou_no_prazo").cast("int")).alias("postagens_no_prazo"),
        F.count("postou_no_prazo").alias("postagens_com_data"))
        .withColumn("pct_atraso", _percentual(F.col("pedidos_atrasados"), F.col("pedidos_entregues")))
        .withColumn("pct_postagem_no_prazo", _percentual(F.col("postagens_no_prazo"), F.col("postagens_com_data"))))


def montar_logistica_vendedor(entregas: DataFrame) -> DataFrame:
    """Por vendedor e mês: % de pedidos entregues com atraso e prazo de postagem. Filtre `pedidos_entregues` no BI."""
    return _resumo_logistico(entregas, "seller_id", "vendedor_estado", "mes")


# --- Satisfação ---------------------------------------------------------------------------

def notas_validas(avaliacoes: DataFrame, pedidos: DataFrame) -> DataFrame:
    """Uma nota por pedido do período: só as avaliações `conta_na_media`."""
    p = pedidos.select("order_id", _mes("data_compra").alias("mes"), "dias_atraso")
    return (avaliacoes.filter("conta_na_media AND nota IS NOT NULL")
            .select("order_id", "nota").join(p, "order_id", "inner"))


def montar_satisfacao(notas: DataFrame, itens: DataFrame) -> DataFrame:
    """Nota média por mês e dimensão (`categoria`, `vendedor` ou `faixa_atraso`), em formato longo.

    A nota de um pedido conta uma vez para cada categoria (ou vendedor) dele. Como `soma_notas` e
    `qtd_avaliacoes` são somáveis, o BI recalcula a média com soma(soma_notas) / soma(qtd_avaliacoes).
    A dimensão `faixa_atraso` só tem pedidos entregues.
    """
    por = lambda coluna, nome: (notas.join(itens.select("order_id", coluna).distinct(), "order_id")
                                .select("mes", F.lit(nome).alias("dimensao"), F.col(coluna).alias("valor"), "nota"))
    categoria = por("categoria", "categoria")
    vendedor = por("seller_id", "vendedor")
    faixa = (notas.withColumn("valor", faixa_atraso(F.col("dias_atraso"))).filter(F.col("valor").isNotNull())
             .select("mes", F.lit("faixa_atraso").alias("dimensao"), "valor", "nota"))
    return (categoria.unionByName(vendedor).unionByName(faixa)
            .groupBy("mes", "dimensao", "valor").agg(
                F.count("*").alias("qtd_avaliacoes"),
                F.sum("nota").alias("soma_notas"),
                _media("nota", 3).alias("nota_media"),
                F.sum(F.when(F.col("nota") <= 2, 1).otherwise(0)).alias("qtd_notas_baixas")))


# --- Pagamentos ---------------------------------------------------------------------------

def montar_formas_pagamento(pagamentos: DataFrame, pedidos: DataFrame) -> DataFrame:
    """Por mês, forma e faixa de valor do pagamento: quantidade, valor e parcelas (só pedidos que geram receita).

    A participação de cada forma é calculada no BI (valor da forma / valor total), pois percentuais não somam.
    """
    p = (pedidos.filter(~F.col("status").isin(*STATUS_SEM_RECEITA))
         .select("order_id", _mes("data_compra").alias("mes")))
    return (pagamentos.join(p, "order_id", "inner")
            .groupBy("mes", F.col("forma"), faixa_valor(F.col("valor")).alias("faixa_valor")).agg(
                F.count("*").alias("qtd_pagamentos"),
                F.sum("valor").cast(DINHEIRO).alias("valor_total"),
                F.sum("parcelas").alias("soma_parcelas"),
                _media("parcelas").alias("parcelas_media")))


# --- Ranking ------------------------------------------------------------------------------

def montar_ranking_vendedores(fato: DataFrame, entregas: DataFrame, notas: DataFrame, itens: DataFrame) -> DataFrame:
    """Um vendedor por linha, no período todo, ordenado por faturamento, com a curva ABC de Pareto.

    Curva ABC: com os vendedores do maior para o menor faturamento, o vendedor é A enquanto o faturamento
    acumulado ANTES dele for menor que 80% do total, B até 95% e C depois. Assim o vendedor que cruza o limite
    fica na classe de cima e nenhuma classe fica vazia.
    """
    vendas = (fato.filter("conta_receita").groupBy("seller_id").agg(
        F.max("vendedor_estado").alias("vendedor_estado"),
        F.countDistinct("order_id").alias("pedidos"),
        F.count("*").alias("itens"),
        F.sum("preco").cast(DINHEIRO).alias("faturamento_sem_frete"),
        F.sum("frete").cast(DINHEIRO).alias("frete_total")))
    logistica = _resumo_logistico(entregas, "seller_id").select(
        "seller_id", "pedidos_entregues", "pct_atraso", "dias_postagem_medio")
    nota = (notas.join(itens.select("order_id", "seller_id").distinct(), "order_id")
            .groupBy("seller_id").agg(F.count("*").alias("qtd_avaliacoes"), _media("nota", 3).alias("nota_media")))

    faturamento = F.col("faturamento_sem_frete").cast("double")
    todos = Window.partitionBy()  # janela única: o total de todos os vendedores
    ordem = Window.orderBy(faturamento.desc(), F.col("seller_id").asc())
    acumulado = F.sum(faturamento).over(ordem.rowsBetween(Window.unboundedPreceding, Window.currentRow))
    total = F.sum(faturamento).over(todos)
    r = (vendas.join(logistica, "seller_id", "left").join(nota, "seller_id", "left")
         .withColumn("posicao", F.row_number().over(ordem))
         .withColumn("pct_faturamento", F.round(faturamento * 100.0 / total, 4))
         .withColumn("pct_acumulado", F.round(acumulado * 100.0 / total, 4)))
    anterior = F.col("pct_acumulado") - F.col("pct_faturamento")
    return (r.withColumn("curva_abc", F.when(anterior < CURVA_A, "A").when(anterior < CURVA_B, "B").otherwise("C"))
            .select("posicao", "seller_id", "vendedor_estado", "pedidos", "itens", "faturamento_sem_frete", "frete_total",
                    "pct_faturamento", "pct_acumulado", "curva_abc",
                    "pedidos_entregues", "pct_atraso", "dias_postagem_medio", "qtd_avaliacoes", "nota_media")
            .orderBy("posicao"))


# --- Montagem completa ------------------------------------------------------------------------

def montar_gold(pedidos: DataFrame, itens: DataFrame, pagamentos: DataFrame, avaliacoes: DataFrame) -> dict:
    """Todas as tabelas Gold. `pedidos` já filtrado pelo período; as demais são as saídas da Silver."""
    fato = montar_fato_itens(itens, pedidos)
    perdas = montar_perdas(pedidos)
    entregas = entregas_por_vendedor(pedidos, itens)
    notas = notas_validas(avaliacoes, pedidos)
    return {
        "fato_itens": fato,
        "vendas_diaria": montar_vendas_diaria(fato),
        "vendas_mensal": montar_vendas_mensal(fato, perdas),
        "vendas_categoria": montar_vendas_categoria(fato),
        "perdas": perdas,
        "logistica_estado": montar_logistica_estado(pedidos),
        "logistica_vendedor": montar_logistica_vendedor(entregas),
        "satisfacao": montar_satisfacao(notas, itens),
        "pagamentos": montar_formas_pagamento(pagamentos, pedidos),
        "ranking_vendedores": montar_ranking_vendedores(fato, entregas, notas, itens),
    }


# --- Job ------------------------------------------------------------------------------------------

def gravar_postgres(df: DataFrame, schema: str, tabela: str) -> None:
    """Grava no Postgres sem apagar a tabela: `truncate` esvazia e recarrega, mantendo a estrutura que o BI usa."""
    props = config.propriedades_postgres() | {"batchsize": "5000", "reWriteBatchedInserts": "true"}
    (df.write.mode("overwrite").option("truncate", "true").jdbc(config.url_postgres(), f"{schema}.{tabela}", properties=props))


def contar_postgres(spark, schema: str, tabela: str) -> int:
    return spark.read.jdbc(config.url_postgres(), f"(SELECT count(*) AS n FROM {schema}.{tabela}) AS c",
                           properties=config.propriedades_postgres()).first()["n"]


def main() -> int:
    spark = config.criar_sessao("olist-gold")
    cfg = config.ler_config(spark)
    bucket, schema = cfg["destino"]["bucket"], cfg["destino"]["schema_gold_postgres"]
    inicio, fim = cfg["periodo"]["data_inicio"], cfg["periodo"]["data_fim"]
    silver = lambda t: spark.read.parquet(f"s3a://{bucket}/silver/{t}")
    gold = lambda t: f"s3a://{bucket}/gold/{t}"
    print(f"Gold: s3a://{bucket}/silver/ -> s3a://{bucket}/gold/ e Postgres ({schema}). Período: {inicio} a {fim}", flush=True)

    # `ano` e `mes` são colunas de partição da Silver; a Gold usa o próprio `mes` (data do 1º dia do mês).
    todos_pedidos = silver("pedidos").drop("ano", "mes")
    pedidos = filtrar_periodo(todos_pedidos, "data_compra", inicio, fim).cache()
    tabelas = montar_gold(pedidos, silver("itens"), silver("pagamentos"), silver("avaliacoes"))

    escritas = {}
    for nome, df in tabelas.items():
        t0 = time.time()
        # Tabelas pequenas num arquivo só (sem 8 arquivinhos de shuffle); a fato pode ter mais de um.
        saida = df if nome == "fato_itens" else df.coalesce(1)
        saida.write.mode("overwrite").parquet(gold(nome))
        lida = spark.read.parquet(gold(nome))
        escritas[nome] = lida.count()
        gravar_postgres(lida, schema, nome)
        print(f"{nome:20} {escritas[nome]:>8,} linhas ({time.time() - t0:.0f}s)", flush=True)

    erros = []
    for nome, n in escritas.items():
        n_pg = contar_postgres(spark, schema, nome)
        if n_pg != n:
            erros.append(f"{nome}: {n:,} linhas no MinIO, {n_pg:,} no Postgres")

    # Conferências básicas (as completas ficam na fase de qualidade)
    fato = spark.read.parquet(gold("fato_itens"))
    itens_periodo = silver("itens").join(pedidos.select("order_id"), "order_id")
    soma_fato = fato.agg(F.sum("preco")).first()[0]
    soma_silver = itens_periodo.agg(F.sum("preco")).first()[0]
    if soma_fato != soma_silver:
        erros.append(f"fato_itens: soma de preco {soma_fato} x itens da Silver no período {soma_silver}")
    receita = fato.filter("conta_receita").agg(F.sum("preco")).first()[0]
    soma_mensal = spark.read.parquet(gold("vendas_mensal")).agg(F.sum("faturamento_sem_frete")).first()[0]
    soma_diaria = spark.read.parquet(gold("vendas_diaria")).agg(F.sum("faturamento_sem_frete")).first()[0]
    if not (receita == soma_mensal == soma_diaria):
        erros.append(f"faturamento: fato {receita}, vendas_mensal {soma_mensal}, vendas_diaria {soma_diaria}")
    print(f"faturamento sem frete no período: R$ {receita:,.2f} (fato = mensal = diária: "
          f"{receita == soma_mensal == soma_diaria})", flush=True)
    fora = todos_pedidos.count() - pedidos.count()
    print(f"pedidos no período: {pedidos.count():,} ({fora:,} fora do período, só na Silver)", flush=True)

    spark.stop()
    if erros:
        for e in erros:
            print(f"ERRO: {e}", file=sys.stderr, flush=True)
        return 1
    print("Gold concluída.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
