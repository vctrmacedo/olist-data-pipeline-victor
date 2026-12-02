"""Silver: dados limpos, com tipos corretos e os problemas conhecidos tratados. Lê a Bronze (Parquet no MinIO).

Nada é descartado: o que está estranho é marcado (`data_incoerente`, `sem_categoria`), e o filtro de período
do YAML só é aplicado na Gold. Cada transformação é uma função que recebe e devolve DataFrames, para
poder ser testada com amostras pequenas (tests/spark/test_silver.py).

Saídas (s3a://<bucket>/silver/...):
  pedidos        um pedido por linha, com valores, pagamento, nota e entrega (particionado por ano e mês)
  itens          um item por linha, com categoria (pt e en) e vendedor
  pagamentos     um pagamento por linha
  avaliacoes     todas as avaliações, com as marcas que evitam contar em duplicidade
  clientes, vendedores, produtos   dimensões limpas
  geolocalizacao um CEP por linha, com a mediana das coordenadas
"""
import sys
import time

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

import config

FORMATO_DATA = "yyyy-MM-dd HH:mm:ss"
DINHEIRO = T.DecimalType(12, 2)
SEM_CATEGORIA = "sem_categoria"

# Retângulo que contém o Brasil: coordenadas fora dele são descartadas na geolocalização.
LATITUDE = (-34.0, 6.0)
LONGITUDE = (-74.0, -34.0)
ACENTOS = "áàâãäéèêëíìîïóòôõöúùûüçñ"
SEM_ACENTOS = "aaaaaeeeeiiiiooooouuuucn"


# --- Utilidades --------------------------------------------------------------

def _data_hora(coluna: str):
    return F.to_timestamp(F.col(coluna), FORMATO_DATA)


def _texto(coluna: str):
    """Texto sem espaços nas pontas; vazio ou só espaços vira nulo. Quebras de linha internas ficam."""
    aparado = F.trim(F.col(coluna))
    return F.when(aparado != "", aparado)


def _cep(coluna: str):
    """CEP é texto de 5 dígitos (completa o zero à esquerda se ele se perdeu)."""
    return F.lpad(F.trim(F.col(coluna)), 5, "0")


def normalizar_texto(coluna):
    """Minúsculas, sem acento e sem espaços nas pontas: para comparar grafias diferentes da mesma cidade."""
    return F.trim(F.translate(F.lower(coluna), ACENTOS, SEM_ACENTOS))


# --- Dimensões -----------------------------------------------------------------

def montar_clientes(clientes: DataFrame) -> DataFrame:
    """Um `customer_id` por linha. O cliente de verdade é o `customer_unique_id` (o id muda a cada pedido)."""
    return (clientes.select(
        "customer_id", "customer_unique_id",
        _cep("customer_zip_code_prefix").alias("cep"),
        _texto("customer_city").alias("cidade"),
        normalizar_texto(F.col("customer_city")).alias("cidade_norm"),
        F.upper(F.trim(F.col("customer_state"))).alias("estado"))
        .dropDuplicates(["customer_id"]))


def montar_vendedores(vendedores: DataFrame) -> DataFrame:
    return (vendedores.select(
        "seller_id",
        _cep("seller_zip_code_prefix").alias("cep"),
        _texto("seller_city").alias("cidade"),
        normalizar_texto(F.col("seller_city")).alias("cidade_norm"),
        F.upper(F.trim(F.col("seller_state"))).alias("estado"))
        .dropDuplicates(["seller_id"]))


def montar_produtos(produtos: DataFrame, categorias: DataFrame) -> DataFrame:
    """Corrige os nomes com erro de digitação (`lenght`), tipa as medidas e traduz a categoria.

    Produto sem categoria recebe `sem_categoria`. Categoria sem tradução mantém o nome em português.
    """
    traducao = categorias.select(F.col("product_category_name").alias("_pt"),
                                 F.col("product_category_name_english").alias("_en"))
    inteiro = lambda c: F.col(c).cast("int")
    return (produtos
            .join(traducao, produtos["product_category_name"] == traducao["_pt"], "left")
            .select(
                "product_id",
                F.coalesce(_texto("product_category_name"), F.lit(SEM_CATEGORIA)).alias("categoria"),
                F.coalesce(F.col("_en"), _texto("product_category_name"), F.lit(SEM_CATEGORIA)).alias("categoria_en"),
                inteiro("product_name_lenght").alias("nome_tamanho"),
                inteiro("product_description_lenght").alias("descricao_tamanho"),
                inteiro("product_photos_qty").alias("fotos_qtd"),
                inteiro("product_weight_g").alias("peso_g"),
                inteiro("product_length_cm").alias("comprimento_cm"),
                inteiro("product_height_cm").alias("altura_cm"),
                inteiro("product_width_cm").alias("largura_cm"))
            .dropDuplicates(["product_id"]))


def consolidar_geolocalizacao(geo: DataFrame) -> DataFrame:
    """Um CEP por linha.

    - coordenadas fora do Brasil são descartadas; `lat` e `lng` são a mediana do que sobra
      (a mediana resiste a pontos fora do lugar); CEP sem nenhuma coordenada válida fica sem lat/lng;
    - cidade e estado são a grafia mais frequente do CEP, comparando sem acento nem caixa.
    """
    g = geo.select(
        _cep("geolocation_zip_code_prefix").alias("cep"),
        F.col("geolocation_lat").cast("double").alias("lat"),
        F.col("geolocation_lng").cast("double").alias("lng"),
        _texto("geolocation_city").alias("cidade"),
        F.upper(F.trim(F.col("geolocation_state"))).alias("estado"))
    g = g.withColumn("cidade_norm", normalizar_texto(F.col("cidade")))
    valida = F.col("lat").between(*LATITUDE) & F.col("lng").between(*LONGITUDE)
    g = (g.withColumn("lat_ok", F.when(valida, F.col("lat")))
          .withColumn("lng_ok", F.when(valida, F.col("lng"))))

    medidas = g.groupBy("cep").agg(
        F.expr("percentile(lat_ok, 0.5)").alias("lat"),
        F.expr("percentile(lng_ok, 0.5)").alias("lng"),
        F.count("*").alias("qtd_registros"))

    # Cidade: primeiro o nome (normalizado) mais frequente; dentro dele, a grafia mais frequente.
    por_grafia = g.groupBy("cep", "cidade_norm", "cidade").count()
    por_nome = por_grafia.groupBy("cep", "cidade_norm").agg(F.sum("count").alias("n_nome"))
    ordem_cidade = Window.partitionBy("cep").orderBy(F.col("n_nome").desc(), F.col("count").desc(), F.col("cidade").asc())
    cidade = (por_grafia.join(por_nome, ["cep", "cidade_norm"])
              .withColumn("_r", F.row_number().over(ordem_cidade)).filter("_r = 1")
              .select("cep", "cidade", "cidade_norm"))

    ordem_estado = Window.partitionBy("cep").orderBy(F.col("count").desc(), F.col("estado").asc())
    estado = (g.groupBy("cep", "estado").count()
              .withColumn("_r", F.row_number().over(ordem_estado)).filter("_r = 1")
              .select("cep", "estado"))

    return medidas.join(cidade, "cep", "left").join(estado, "cep", "left").select(
        "cep", "lat", "lng", "cidade", "cidade_norm", "estado", "qtd_registros")


# --- Itens, pagamentos e avaliações -------------------------------------------------

def montar_itens(itens: DataFrame, produtos: DataFrame, vendedores: DataFrame) -> DataFrame:
    """Um item por linha, com a categoria (já traduzida) e o estado do vendedor.

    `produtos` e `vendedores` são as saídas de montar_produtos e montar_vendedores.
    """
    return (itens
            .join(produtos.select("product_id", "categoria", "categoria_en"), "product_id", "left")
            .join(vendedores.select("seller_id", F.col("estado").alias("vendedor_estado"),
                                    F.col("cidade").alias("vendedor_cidade")), "seller_id", "left")
            .select(
                "order_id",
                F.col("order_item_id").cast("int").alias("item"),
                "product_id", "seller_id",
                _data_hora("shipping_limit_date").alias("data_limite_postagem"),
                F.col("price").cast(DINHEIRO).alias("preco"),
                F.col("freight_value").cast(DINHEIRO).alias("frete"),
                F.coalesce(F.col("categoria"), F.lit(SEM_CATEGORIA)).alias("categoria"),
                F.coalesce(F.col("categoria_en"), F.lit(SEM_CATEGORIA)).alias("categoria_en"),
                "vendedor_estado", "vendedor_cidade"))


def montar_pagamentos(pagamentos: DataFrame) -> DataFrame:
    return pagamentos.select(
        "order_id",
        F.col("payment_sequential").cast("int").alias("sequencia"),
        F.col("payment_type").alias("forma"),
        F.col("payment_installments").cast("int").alias("parcelas"),
        F.col("payment_value").cast(DINHEIRO).alias("valor"))


def montar_avaliacoes(avaliacoes: DataFrame, pedidos: DataFrame) -> DataFrame:
    """Todas as avaliações, com duas marcas para ninguém contar a mesma nota duas vezes:

    - `eh_ultima_do_pedido`: um pedido com várias avaliações vale pela mais recente;
    - `conta_na_media`: o mesmo `review_id` aparece em vários pedidos; ele só conta uma vez (no pedido de
      compra mais antigo) e só se for a avaliação válida desse pedido.

    `pedidos` precisa ter `order_id` e `data_compra`.
    """
    a = avaliacoes.select(
        "review_id", "order_id",
        F.col("review_score").cast("int").alias("nota"),
        _texto("review_comment_title").alias("comentario_titulo"),
        _texto("review_comment_message").alias("comentario_mensagem"),
        _data_hora("review_creation_date").alias("data_criacao"),
        _data_hora("review_answer_timestamp").alias("data_resposta"))
    mais_recente = Window.partitionBy("order_id").orderBy(
        F.col("data_resposta").desc_nulls_last(), F.col("data_criacao").desc_nulls_last(), F.col("review_id").desc())
    a = (a.withColumn("eh_ultima_do_pedido", F.row_number().over(mais_recente) == 1)
          .join(pedidos.select("order_id", "data_compra"), "order_id", "left"))
    primeiro_pedido = Window.partitionBy("review_id", "eh_ultima_do_pedido").orderBy(
        F.col("data_compra").asc_nulls_last(), F.col("order_id").asc())
    return (a.withColumn("conta_na_media", F.col("eh_ultima_do_pedido") & (F.row_number().over(primeiro_pedido) == 1))
             .drop("data_compra"))


# --- Pedidos -------------------------------------------------------------------------

def tipar_pedidos(pedidos: DataFrame) -> DataFrame:
    return pedidos.select(
        "order_id", "customer_id",
        F.col("order_status").alias("status"),
        _data_hora("order_purchase_timestamp").alias("data_compra"),
        _data_hora("order_approved_at").alias("data_aprovacao"),
        _data_hora("order_delivered_carrier_date").alias("data_postagem"),
        _data_hora("order_delivered_customer_date").alias("data_entrega"),
        _data_hora("order_estimated_delivery_date").alias("data_entrega_estimada"))


def marcar_datas(pedidos: DataFrame) -> DataFrame:
    """Marca os pedidos com datas que não fazem sentido, sem descartar nenhum.

    Cria `motivo_data` (os motivos separados por "; ", ou nulo) e `data_incoerente` (sim/não).
    """
    c = F.col
    motivos = [
        F.when(c("data_aprovacao") < c("data_compra"), F.lit("aprovado antes da compra")),
        F.when(c("data_postagem") < c("data_aprovacao"), F.lit("postado antes da aprovação")),
        F.when(c("data_entrega") < c("data_postagem"), F.lit("entregue antes de postado")),
        F.when(c("data_entrega") < c("data_compra"), F.lit("entregue antes da compra")),
        F.when(c("data_entrega_estimada") < c("data_compra"), F.lit("entrega estimada antes da compra")),
        F.when((c("status") == "delivered") & c("data_entrega").isNull(), F.lit("delivered sem data de entrega")),
        F.when((c("status") != "delivered") & c("data_entrega").isNotNull(), F.lit("data de entrega em pedido não entregue")),
    ]
    todos = F.concat_ws("; ", *motivos)
    return (pedidos.withColumn("_motivos", todos)
            .withColumn("motivo_data", F.when(c("_motivos") != "", c("_motivos")))
            .withColumn("data_incoerente", c("motivo_data").isNotNull())
            .drop("_motivos"))


def calcular_entrega(pedidos: DataFrame) -> DataFrame:
    """`dias_entrega`, `dias_atraso` (positivo = depois do prazo) e `atrasado`, em dias de calendário.

    Pedido sem data de entrega fica com os três campos nulos.
    """
    dias = lambda fim, inicio: F.datediff(F.to_date(F.col(fim)), F.to_date(F.col(inicio)))
    return (pedidos
            .withColumn("dias_entrega", dias("data_entrega", "data_compra"))
            .withColumn("dias_atraso", dias("data_entrega", "data_entrega_estimada"))
            .withColumn("atrasado", F.when(F.col("dias_atraso").isNotNull(), F.col("dias_atraso") > 0)))


def totais_dos_itens(itens: DataFrame) -> DataFrame:
    """Por pedido: quantos itens, vendedores e categorias, e os valores de itens e frete."""
    return itens.groupBy("order_id").agg(
        F.count("*").alias("qtd_itens"),
        F.countDistinct("seller_id").alias("qtd_vendedores"),
        F.countDistinct("categoria").alias("qtd_categorias"),
        F.sum("preco").alias("valor_itens"),
        F.sum("frete").alias("frete_total"))


def totais_dos_pagamentos(pagamentos: DataFrame) -> DataFrame:
    """Por pedido: o valor pago e a forma de pagamento principal (a de maior valor; no empate, a primeira)."""
    ordem = Window.partitionBy("order_id").orderBy(F.col("valor").desc(), F.col("sequencia").asc())
    principal = (pagamentos.withColumn("_r", F.row_number().over(ordem)).filter("_r = 1")
                 .select("order_id", F.col("forma").alias("forma_pagamento_principal")))
    total = pagamentos.groupBy("order_id").agg(F.sum("valor").alias("valor_pago"))
    return total.join(principal, "order_id")


def montar_pedidos(pedidos_bronze: DataFrame, clientes: DataFrame, itens: DataFrame,
                   pagamentos: DataFrame, avaliacoes: DataFrame) -> DataFrame:
    """Um pedido por linha. `clientes`, `itens`, `pagamentos` e `avaliacoes` são as saídas já montadas.

    `valor_total` é itens + frete; pedido sem itens (indisponível ou cancelado) usa o valor pago, e
    `origem_valor` diz de onde o valor veio ("itens", "pagamento" ou "sem_valor").
    """
    p = calcular_entrega(marcar_datas(tipar_pedidos(pedidos_bronze)))
    nota = (avaliacoes.filter("eh_ultima_do_pedido")
            .select("order_id", F.col("nota").alias("nota_avaliacao"),
                    F.col("conta_na_media").alias("avaliacao_conta_na_media")))
    p = (p.join(clientes.select("customer_id", "customer_unique_id", F.col("estado").alias("cliente_estado"),
                                F.col("cidade").alias("cliente_cidade")), "customer_id", "left")
          .join(totais_dos_itens(itens), "order_id", "left")
          .join(totais_dos_pagamentos(pagamentos), "order_id", "left")
          .join(nota, "order_id", "left"))
    for contagem in ("qtd_itens", "qtd_vendedores", "qtd_categorias"):  # pedido sem itens: zero, e não nulo
        p = p.withColumn(contagem, F.coalesce(F.col(contagem), F.lit(0)))
    tem_itens = F.col("qtd_itens") > 0
    return (p
            .withColumn("origem_valor", F.when(tem_itens, "itens").when(F.col("valor_pago").isNotNull(), "pagamento").otherwise("sem_valor"))
            .withColumn("valor_total", F.when(tem_itens, F.col("valor_itens") + F.col("frete_total")).otherwise(F.col("valor_pago")))
            .withColumn("ano", F.year("data_compra"))
            .withColumn("mes", F.month("data_compra"))
            .select(
                "order_id", "customer_id", "customer_unique_id", "cliente_estado", "cliente_cidade", "status",
                "data_compra", "data_aprovacao", "data_postagem", "data_entrega", "data_entrega_estimada",
                "qtd_itens", "qtd_vendedores", "qtd_categorias",
                "valor_itens", "frete_total", "valor_pago", "valor_total", "origem_valor",
                "forma_pagamento_principal", "nota_avaliacao", "avaliacao_conta_na_media",
                "dias_entrega", "dias_atraso", "atrasado", "data_incoerente", "motivo_data", "ano", "mes"))


# --- Job ---------------------------------------------------------------------------------

def main() -> int:
    spark = config.criar_sessao("olist-silver")
    cfg = config.ler_config(spark)
    bucket = cfg["destino"]["bucket"]
    bronze = lambda t: spark.read.parquet(f"s3a://{bucket}/bronze/{t}")
    silver = lambda t: f"s3a://{bucket}/silver/{t}"
    print(f"Silver: s3a://{bucket}/bronze/ -> s3a://{bucket}/silver/", flush=True)

    clientes = montar_clientes(bronze("clientes"))
    vendedores = montar_vendedores(bronze("vendedores"))
    produtos = montar_produtos(bronze("produtos"), bronze("categorias"))
    itens = montar_itens(bronze("itens"), produtos, vendedores)
    pagamentos = montar_pagamentos(bronze("pagamentos"))
    pedidos_tipados = tipar_pedidos(bronze("pedidos"))
    avaliacoes = montar_avaliacoes(bronze("avaliacoes"), pedidos_tipados)
    pedidos = montar_pedidos(bronze("pedidos"), clientes, itens, pagamentos, avaliacoes)
    geolocalizacao = consolidar_geolocalizacao(bronze("geolocalizacao"))

    saidas = {"clientes": clientes, "vendedores": vendedores, "produtos": produtos, "itens": itens,
              "pagamentos": pagamentos, "avaliacoes": avaliacoes, "geolocalizacao": geolocalizacao}
    escritas = {}
    for nome, df in saidas.items():
        t0 = time.time()
        df.write.mode("overwrite").parquet(silver(nome))
        escritas[nome] = spark.read.parquet(silver(nome)).count()
        print(f"{nome:15} {escritas[nome]:>9,} linhas ({time.time() - t0:.0f}s)", flush=True)
    t0 = time.time()
    pedidos.write.mode("overwrite").partitionBy("ano", "mes").parquet(silver("pedidos"))
    pedidos_lidos = spark.read.parquet(silver("pedidos"))
    escritas["pedidos"] = pedidos_lidos.count()
    print(f"{'pedidos':15} {escritas['pedidos']:>9,} linhas, particionado por ano e mês ({time.time() - t0:.0f}s)", flush=True)

    # Conferências básicas (as completas ficam na fase de qualidade)
    erros = []
    esperado = {t: bronze(t).count() for t in ("pedidos", "itens", "pagamentos", "avaliacoes", "clientes", "vendedores", "produtos")}
    for t, n in esperado.items():
        if escritas[t] != n:
            erros.append(f"{t}: Bronze {n:,} linhas, Silver {escritas[t]:,}")
    if pedidos_lidos.select("order_id").distinct().count() != escritas["pedidos"]:
        erros.append("pedidos: há order_id repetido")
    ceps = bronze("geolocalizacao").select(F.lpad("geolocation_zip_code_prefix", 5, "0")).distinct().count()
    if escritas["geolocalizacao"] != ceps:
        erros.append(f"geolocalizacao: {ceps:,} CEPs na Bronze, {escritas['geolocalizacao']:,} na Silver")
    soma_itens = spark.read.parquet(silver("itens")).agg(F.sum("preco")).first()[0]
    soma_pedidos = pedidos_lidos.agg(F.sum("valor_itens")).first()[0]
    if soma_itens != soma_pedidos:
        erros.append(f"valor dos itens: soma nos itens {soma_itens} x soma nos pedidos {soma_pedidos}")
    print(f"valor dos itens: R$ {soma_itens:,.2f} (itens) = R$ {soma_pedidos:,.2f} (pedidos)", flush=True)
    print(f"pedidos com data incoerente: {pedidos_lidos.filter('data_incoerente').count():,} | "
          f"itens sem categoria: {spark.read.parquet(silver('itens')).filter(F.col('categoria') == SEM_CATEGORIA).count():,}", flush=True)

    spark.stop()
    if erros:
        for e in erros:
            print(f"ERRO: {e}", file=sys.stderr, flush=True)
        return 1
    print("Silver concluída.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
