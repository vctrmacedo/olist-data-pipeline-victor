"""Qualidade dos dados: regras que PARAM o pipeline (erro) e itens que só são REPORTADOS (aviso).

Roda em duas etapas, para que dado ruim não chegue ao BI:
  python3 qualidade.py silver   depois da Silver, antes da Gold: chaves, notas, valores e integridade
  python3 qualidade.py gold     depois da Gold: a Gold tem de fechar com a Silver (usa o mesmo filtro de período)

Cada regra é uma função que recebe DataFrames e devolve `Resultado`, para testar com amostras pequenas
(tests/spark/test_qualidade.py). Os limites de nota vêm do YAML (`qualidade.nota_minima` e `nota_maxima`).
Saída: 0 se nenhuma regra grave falhou; 1 caso contrário (o `spark.ps1` interrompe o pipeline).
"""
import sys
from typing import NamedTuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import config
import gold


class Resultado(NamedTuple):
    nome: str
    ok: bool
    detalhe: str
    grave: bool = True   # falso = apenas reporta (aviso), nunca para o pipeline


def _n(df: DataFrame) -> int:
    return df.count()


def _zero(nome: str, quantidade: int, o_que: str, grave: bool = True) -> Resultado:
    """Regra do tipo 'não pode haver nenhum'."""
    return Resultado(nome, quantidade == 0, f"{quantidade:,} {o_que}" if quantidade else "nenhum", grave)


# --- Etapa Silver ------------------------------------------------------------------------------

def verificar_pedidos(pedidos: DataFrame) -> list:
    """`order_id` nunca nulo e nunca repetido."""
    nulos = _n(pedidos.filter(F.col("order_id").isNull() | (F.trim(F.col("order_id")) == "")))
    repetidos = _n(pedidos.groupBy("order_id").count().filter("count > 1"))
    return [_zero("pedidos: order_id preenchido", nulos, "pedidos sem order_id"),
            _zero("pedidos: order_id único", repetidos, "order_id repetidos")]


def verificar_notas(avaliacoes: DataFrame, minimo: int, maximo: int) -> list:
    """Toda nota existe e está entre o mínimo e o máximo do YAML."""
    fora = _n(avaliacoes.filter(F.col("nota").isNull() | (F.col("nota") < minimo) | (F.col("nota") > maximo)))
    return [_zero(f"avaliações: nota entre {minimo} e {maximo}", fora, "avaliações com nota nula ou fora do intervalo")]


def verificar_valores(itens: DataFrame, pagamentos: DataFrame) -> list:
    """Preço, frete e valor pago não podem ser negativos nem nulos."""
    ruins = _n(itens.filter(F.col("preco").isNull() | F.col("frete").isNull() | (F.col("preco") < 0) | (F.col("frete") < 0)))
    ruins_pg = _n(pagamentos.filter(F.col("valor").isNull() | (F.col("valor") < 0)))
    return [_zero("itens: preço e frete não negativos", ruins, "itens com preço ou frete nulo ou negativo"),
            _zero("pagamentos: valor não negativo", ruins_pg, "pagamentos com valor nulo ou negativo")]


def verificar_integridade(pedidos: DataFrame, itens: DataFrame, pagamentos: DataFrame, avaliacoes: DataFrame) -> list:
    """Todo item, pagamento e avaliação pertence a um pedido que existe."""
    chaves = pedidos.select("order_id").distinct()
    orfaos = lambda df: _n(df.select("order_id").distinct().join(chaves, "order_id", "left_anti"))
    return [_zero("itens: pertencem a um pedido", orfaos(itens), "pedidos de itens que não existem"),
            _zero("pagamentos: pertencem a um pedido", orfaos(pagamentos), "pedidos de pagamentos que não existem"),
            _zero("avaliações: pertencem a um pedido", orfaos(avaliacoes), "pedidos de avaliações que não existem")]


def reportar(pedidos: DataFrame, itens: DataFrame) -> list:
    """Só informa; nunca para o pipeline."""
    total = max(_n(pedidos), 1)
    incoerentes = _n(pedidos.filter("data_incoerente"))
    sem_valor = _n(pedidos.filter("origem_valor = 'sem_valor'"))
    sem_categoria = _n(itens.filter(F.col("categoria") == "sem_categoria"))
    return [
        Resultado("aviso: pedidos com data incoerente", True, f"{incoerentes:,} de {total:,} ({incoerentes * 100 / total:.2f}%), marcados e mantidos", False),
        Resultado("aviso: pedidos sem nenhum valor", True, f"{sem_valor:,}", False),
        Resultado("aviso: itens sem categoria", True, f"{sem_categoria:,}", False),
    ]


# --- Etapa Gold ----------------------------------------------------------------------------------

def _soma(df: DataFrame, coluna: str):
    return df.agg(F.sum(coluna)).first()[0] or 0


def verificar_gold(pedidos: DataFrame, itens: DataFrame, tabelas: dict, inicio, fim, minimo: int, maximo: int) -> list:
    """A Gold fecha com a Silver. `pedidos` e `itens` são os da Silver; `tabelas` são as da Gold, por nome.

    O período é aplicado com a mesma função da Gold (`gold.filtrar_periodo`).
    """
    no_periodo = gold.filtrar_periodo(pedidos, "data_compra", inicio, fim)
    itens_periodo = itens.join(no_periodo.select("order_id", "status"), "order_id")
    esperado_todos = _soma(itens_periodo, "preco")
    esperado_receita = _soma(itens_periodo.filter(~F.col("status").isin(*gold.STATUS_SEM_RECEITA)), "preco")
    perdas_esperadas = _soma(no_periodo.filter(F.col("status").isin(*gold.STATUS_SEM_RECEITA)), "valor_total")

    comparacoes = [
        ("fato_itens (todos os itens) = itens da Silver no período", _soma(tabelas["fato_itens"], "preco"), esperado_todos),
        ("vendas_mensal = receita dos itens da Silver", _soma(tabelas["vendas_mensal"], "faturamento_sem_frete"), esperado_receita),
        ("vendas_diaria = receita dos itens da Silver", _soma(tabelas["vendas_diaria"], "faturamento_sem_frete"), esperado_receita),
        ("vendas_categoria = receita dos itens da Silver", _soma(tabelas["vendas_categoria"], "faturamento_sem_frete"), esperado_receita),
        ("ranking_vendedores = receita dos itens da Silver", _soma(tabelas["ranking_vendedores"], "faturamento_sem_frete"), esperado_receita),
        ("perdas = valor dos pedidos cancelados e indisponíveis", _soma(tabelas["perdas"], "valor_perdido"), perdas_esperadas),
    ]
    resultados = [Resultado(nome, obtido == esperado, f"Gold R$ {obtido:,.2f} x Silver R$ {esperado:,.2f}")
                  for nome, obtido, esperado in comparacoes]

    fora_periodo = _n(gold.filtrar_periodo(tabelas["fato_itens"], "data_compra", inicio, fim)) - _n(tabelas["fato_itens"])
    resultados.append(_zero("fato_itens: só pedidos do período", abs(fora_periodo), "itens fora do período"))
    notas = tabelas["satisfacao"].filter((F.col("nota_media") < minimo) | (F.col("nota_media") > maximo))
    resultados.append(_zero(f"satisfacao: nota média entre {minimo} e {maximo}", _n(notas), "linhas com média fora do intervalo"))
    return resultados


# --- Job ------------------------------------------------------------------------------------------

def imprimir(resultados: list) -> int:
    """Mostra o relatório e devolve quantas regras graves falharam."""
    falhas = 0
    for r in resultados:
        marca = "AVISO" if not r.grave else ("OK   " if r.ok else "FALHA")
        print(f"[{marca}] {r.nome}: {r.detalhe}", flush=True)
        falhas += (not r.ok) and r.grave
    return falhas


def main(etapa: str) -> int:
    spark = config.criar_sessao(f"olist-qualidade-{etapa}")
    cfg = config.ler_config(spark)
    bucket = cfg["destino"]["bucket"]
    minimo, maximo = cfg["qualidade"]["nota_minima"], cfg["qualidade"]["nota_maxima"]
    ler = lambda camada, t: spark.read.parquet(f"s3a://{bucket}/{camada}/{t}")
    print(f"Qualidade ({etapa}): notas entre {minimo} e {maximo}", flush=True)

    if etapa == "silver":
        pedidos, itens, pagamentos, avaliacoes = (ler("silver", t) for t in ("pedidos", "itens", "pagamentos", "avaliacoes"))
        resultados = (verificar_pedidos(pedidos) + verificar_notas(avaliacoes, minimo, maximo)
                      + verificar_valores(itens, pagamentos) + verificar_integridade(pedidos, itens, pagamentos, avaliacoes)
                      + reportar(pedidos, itens))
    else:
        pedidos, itens = ler("silver", "pedidos"), ler("silver", "itens")
        tabelas = {t: ler("gold", t) for t in gold.TABELAS}
        resultados = verificar_gold(pedidos, itens, tabelas, cfg["periodo"]["data_inicio"], cfg["periodo"]["data_fim"], minimo, maximo)

    falhas = imprimir(resultados)
    spark.stop()
    if falhas:
        print(f"ERRO: {falhas} regra(s) de qualidade falharam; o pipeline foi interrompido.", file=sys.stderr, flush=True)
        return 1
    print(f"Qualidade ({etapa}) concluída: {sum(r.grave for r in resultados)} regras conferidas.", flush=True)
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("silver", "gold"):
        sys.exit("Uso: qualidade.py silver|gold")
    sys.exit(main(sys.argv[1]))
