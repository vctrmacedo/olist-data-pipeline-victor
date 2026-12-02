"""Testes das regras de qualidade (spark/qualidade.py): cada regra tem um caso que passa e um que falha.

Precisam do PySpark e do Java, que existem na imagem olist-spark.
Rode com:  .\\scripts\\spark.ps1 -Acao testar      (no computador, sem PySpark, este arquivo é pulado)
"""
from datetime import datetime
from decimal import Decimal as D

import pytest

pytest.importorskip("pyspark")

import gold  # noqa: E402
import qualidade  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("testes-qualidade")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def por_nome(resultados):
    return {r.nome: r for r in resultados}


def df(spark, linhas, schema):
    return spark.createDataFrame(linhas, schema)


# --- Pedidos -------------------------------------------------------------------------

def test_pedidos_validos_passam(spark):
    r = qualidade.verificar_pedidos(df(spark, [("a",), ("b",)], "order_id string"))
    assert all(x.ok for x in r) and len(r) == 2


def test_pedido_sem_id_ou_repetido_reprova(spark):
    r = por_nome(qualidade.verificar_pedidos(df(spark, [("a",), ("a",), (None,), ("  ",)], "order_id string")))
    assert not r["pedidos: order_id preenchido"].ok and r["pedidos: order_id preenchido"].detalhe.startswith("2 ")
    assert not r["pedidos: order_id único"].ok and r["pedidos: order_id único"].detalhe.startswith("1 ")


# --- Notas ---------------------------------------------------------------------------

@pytest.mark.parametrize("notas, ok", [([1, 3, 5], True), ([0, 3], False), ([3, 6], False), ([3, None], False)])
def test_notas_entre_os_limites_do_yaml(spark, notas, ok):
    r = qualidade.verificar_notas(df(spark, [(n,) for n in notas], "nota int"), 1, 5)
    assert r[0].ok is ok


def test_limites_de_nota_vem_dos_parametros(spark):
    d = df(spark, [(7,), (9,)], "nota int")
    assert qualidade.verificar_notas(d, 1, 10)[0].ok and not qualidade.verificar_notas(d, 1, 5)[0].ok


# --- Valores -------------------------------------------------------------------------

def test_valores_nao_negativos(spark):
    itens = df(spark, [(D("10.00"), D("0.00")), (D("0.00"), D("5.00"))], "preco decimal(12,2), frete decimal(12,2)")
    pag = df(spark, [(D("0.00"),), (D("20.00"),)], "valor decimal(12,2)")
    assert all(x.ok for x in qualidade.verificar_valores(itens, pag))


def test_preco_frete_ou_pagamento_negativo_ou_nulo_reprova(spark):
    itens = df(spark, [(D("-1.00"), D("0.00")), (D("5.00"), None), (D("5.00"), D("1.00"))], "preco decimal(12,2), frete decimal(12,2)")
    pag = df(spark, [(D("-0.01"),)], "valor decimal(12,2)")
    r = qualidade.verificar_valores(itens, pag)
    assert not r[0].ok and r[0].detalhe.startswith("2 ") and not r[1].ok


# --- Integridade -----------------------------------------------------------------------

def test_integridade_detecta_filhos_sem_pedido(spark):
    pedidos = df(spark, [("a",), ("b",)], "order_id string")
    itens = df(spark, [("a",), ("a",), ("x",)], "order_id string")      # x não existe
    pag = df(spark, [("b",)], "order_id string")
    aval = df(spark, [("a",), ("y",), ("z",)], "order_id string")      # y e z não existem
    r = qualidade.verificar_integridade(pedidos, itens, pag, aval)
    assert [x.ok for x in r] == [False, True, False]
    assert r[0].detalhe.startswith("1 ") and r[2].detalhe.startswith("2 ")


def test_avisos_nunca_sao_graves_nem_param_o_pipeline(spark):
    pedidos = df(spark, [("a", True, "itens"), ("b", False, "sem_valor"), ("c", False, "itens")],
                 "order_id string, data_incoerente boolean, origem_valor string")
    itens = df(spark, [("sem_categoria",), ("cat",)], "categoria string")
    r = qualidade.reportar(pedidos, itens)
    assert all(not x.grave and x.ok for x in r)
    assert "1 de 3" in r[0].detalhe and r[1].detalhe == "1" and r[2].detalhe == "1"
    assert qualidade.imprimir(r) == 0


# --- Gold fecha com a Silver ---------------------------------------------------------------------

PEDIDOS = ("order_id string, status string, data_compra timestamp, customer_unique_id string, cliente_estado string, "
           "cliente_cidade string, qtd_itens int, valor_total decimal(12,2), forma_pagamento_principal string, "
           "dias_atraso int, atrasado boolean, data_incoerente boolean, data_postagem timestamp, data_entrega timestamp, "
           "data_entrega_estimada timestamp, dias_entrega int, valor_itens decimal(12,2), frete_total decimal(12,2)")
ITENS = ("order_id string, item int, data_limite_postagem timestamp, product_id string, seller_id string, preco decimal(12,2), frete decimal(12,2), "
         "categoria string, categoria_en string, vendedor_estado string, vendedor_cidade string")


@pytest.fixture
def silver(spark):
    base = dict(cliente_estado="SP", cliente_cidade="x", qtd_itens=1, forma_pagamento_principal="credit_card",
                data_incoerente=False, customer_unique_id="c")
    p = spark.createDataFrame([
        {**base, "order_id": "o1", "status": "delivered", "data_compra": datetime(2017, 3, 1), "valor_total": D("110.00")},
        {**base, "order_id": "o2", "status": "canceled", "data_compra": datetime(2017, 3, 2), "valor_total": D("30.00")},
        {**base, "order_id": "o3", "status": "delivered", "data_compra": datetime(2016, 12, 1), "valor_total": D("999.00")},  # fora do período
    ], PEDIDOS)
    i = spark.createDataFrame([
        {"order_id": "o1", "item": 1, "product_id": "p", "seller_id": "s", "preco": D("100.00"), "frete": D("10.00"), "categoria": "c",
         "categoria_en": "c", "vendedor_estado": "SP", "vendedor_cidade": "x"},
        {"order_id": "o2", "item": 1, "product_id": "p", "seller_id": "s", "preco": D("25.00"), "frete": D("5.00"), "categoria": "c",
         "categoria_en": "c", "vendedor_estado": "SP", "vendedor_cidade": "x"},
        {"order_id": "o3", "item": 1, "product_id": "p", "seller_id": "s", "preco": D("999.00"), "frete": D("0.00"), "categoria": "c",
         "categoria_en": "c", "vendedor_estado": "SP", "vendedor_cidade": "x"},
    ], ITENS)
    return p, i


def gold_de(spark, silver_):
    p, i = silver_
    noper = gold.filtrar_periodo(p, "data_compra", "2017-01-01", "2018-08-31")
    pg = spark.createDataFrame([], "order_id string, sequencia int, forma string, parcelas int, valor decimal(12,2)")
    av = spark.createDataFrame([("o1", 5, True)], "order_id string, nota int, conta_na_media boolean")
    return gold.montar_gold(noper, i, pg, av)


def test_gold_correta_fecha_com_a_silver(spark, silver):
    p, i = silver
    r = qualidade.verificar_gold(p, i, gold_de(spark, silver), "2017-01-01", "2018-08-31", 1, 5)
    assert all(x.ok for x in r), [x for x in r if not x.ok]
    assert len(r) == 8


def test_gold_com_faturamento_adulterado_reprova(spark, silver):
    from pyspark.sql import functions as F
    p, i = silver
    tabelas = gold_de(spark, silver)
    tabelas["vendas_mensal"] = tabelas["vendas_mensal"].withColumn("faturamento_sem_frete", F.col("faturamento_sem_frete") + 1)
    r = por_nome(qualidade.verificar_gold(p, i, tabelas, "2017-01-01", "2018-08-31", 1, 5))
    assert not r["vendas_mensal = receita dos itens da Silver"].ok
    assert r["vendas_diaria = receita dos itens da Silver"].ok
    assert qualidade.imprimir(list(r.values())) == 1


def test_gold_que_esqueceu_o_filtro_de_periodo_reprova(spark, silver):
    p, i = silver
    sem_filtro = gold.montar_gold(p, i, spark.createDataFrame([], "order_id string, sequencia int, forma string, parcelas int, valor decimal(12,2)"),
                                  spark.createDataFrame([], "order_id string, nota int, conta_na_media boolean"))
    r = qualidade.verificar_gold(p, i, sem_filtro, "2017-01-01", "2018-08-31", 1, 5)
    assert not all(x.ok for x in r)
    assert not por_nome(r)["fato_itens: só pedidos do período"].ok
