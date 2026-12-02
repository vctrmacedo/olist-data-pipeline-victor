"""Testes das tabelas da Gold (spark/gold.py), com amostras pequenas montadas à mão.

Precisam do PySpark e do Java, que existem na imagem olist-spark.
Rode com:  .\\scripts\\spark.ps1 -Acao testar      (no computador, sem PySpark, este arquivo é pulado)
"""
from datetime import date, datetime
from decimal import Decimal as D

import pytest

pytest.importorskip("pyspark")

import gold  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("testes-gold")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


PEDIDOS = ("order_id string, status string, data_compra timestamp, data_postagem timestamp, data_entrega timestamp, "
           "data_entrega_estimada timestamp, customer_unique_id string, cliente_estado string, cliente_cidade string, "
           "qtd_itens int, valor_itens decimal(12,2), frete_total decimal(12,2), valor_total decimal(12,2), "
           "forma_pagamento_principal string, dias_entrega int, dias_atraso int, atrasado boolean, data_incoerente boolean")
ITENS = ("order_id string, item int, product_id string, seller_id string, data_limite_postagem timestamp, "
         "preco decimal(12,2), frete decimal(12,2), categoria string, categoria_en string, "
         "vendedor_estado string, vendedor_cidade string")
PAGAMENTOS = "order_id string, sequencia int, forma string, parcelas int, valor decimal(12,2)"
AVALIACOES = "order_id string, nota int, conta_na_media boolean"


def pedidos(spark, *linhas):
    base = {"status": "delivered", "data_compra": datetime(2017, 3, 10, 12), "cliente_estado": "SP", "cliente_cidade": "x",
            "qtd_itens": 1, "data_incoerente": False, "forma_pagamento_principal": "credit_card"}
    return spark.createDataFrame([{**base, **l} for l in linhas], PEDIDOS)


def itens(spark, *linhas):
    base = {"item": 1, "product_id": "p", "seller_id": "s1", "categoria": "cat_a", "categoria_en": "cat_a",
            "vendedor_estado": "SP", "vendedor_cidade": "x", "frete": D("0.00")}
    return spark.createDataFrame([{**base, **l} for l in linhas], ITENS)


def ler(df, *colunas):
    """Linhas como dicionários, ordenadas, para comparar com o esperado."""
    linhas = [r.asDict() for r in df.collect()]
    return sorted(linhas, key=lambda r: tuple(str(r.get(c)) for c in colunas))


# --- Período -------------------------------------------------------------------------

def test_filtrar_periodo_inclui_os_dois_extremos_mesmo_com_hora(spark):
    df = spark.createDataFrame([
        ("antes", datetime(2016, 12, 31, 23, 59)), ("primeiro", datetime(2017, 1, 1, 0, 0)),
        ("ultimo", datetime(2018, 8, 31, 23, 59, 59)), ("depois", datetime(2018, 9, 1, 0, 0))], "id string, t timestamp")
    ficou = {r["id"] for r in gold.filtrar_periodo(df, "t", date(2017, 1, 1), date(2018, 8, 31)).collect()}
    assert ficou == {"primeiro", "ultimo"}


def test_filtrar_periodo_aceita_texto(spark):
    df = spark.createDataFrame([("a", datetime(2017, 5, 5))], "id string, t timestamp")
    assert gold.filtrar_periodo(df, "t", "2017-01-01", "2017-12-31").count() == 1


# --- Fato e vendas ----------------------------------------------------------------------

@pytest.fixture
def cenario(spark):
    """Março/2017 em SP e RJ, mais um pedido cancelado, um indisponível sem itens e dois pedidos em abril."""
    p = pedidos(
        spark,
        {"order_id": "o1", "valor_itens": D("100.00"), "frete_total": D("10.00"), "valor_total": D("110.00"), "customer_unique_id": "c1"},
        {"order_id": "o2", "qtd_itens": 2, "cliente_estado": "RJ", "valor_itens": D("50.00"), "frete_total": D("20.00"),
         "valor_total": D("70.00"), "customer_unique_id": "c2"},
        {"order_id": "o3", "status": "canceled", "valor_itens": D("30.00"), "frete_total": D("5.00"),
         "valor_total": D("35.00"), "customer_unique_id": "c3"},
        {"order_id": "o4", "status": "unavailable", "qtd_itens": 0, "valor_total": D("80.00"), "customer_unique_id": "c4"},
        {"order_id": "o5", "data_compra": datetime(2017, 4, 2), "valor_itens": D("200.00"), "frete_total": D("0.00"),
         "valor_total": D("200.00"), "customer_unique_id": "c1"})
    i = itens(
        spark,
        {"order_id": "o1", "preco": D("100.00"), "frete": D("10.00")},
        {"order_id": "o2", "item": 1, "seller_id": "s2", "categoria": "cat_a", "preco": D("20.00"), "frete": D("8.00"), "vendedor_estado": "RJ"},
        {"order_id": "o2", "item": 2, "seller_id": "s3", "categoria": "cat_b", "preco": D("30.00"), "frete": D("12.00"), "vendedor_estado": "MG"},
        {"order_id": "o3", "preco": D("30.00"), "frete": D("5.00")},
        {"order_id": "o5", "preco": D("200.00")},
        {"order_id": "fora", "preco": D("999.00")})  # item de pedido fora do período (não está em `p`)
    return p, i


def test_fato_itens_so_tem_itens_dos_pedidos_do_periodo_e_marca_a_receita(spark, cenario):
    p, i = cenario
    fato = gold.montar_fato_itens(i, p)
    assert fato.count() == 5  # o item de "fora" não entra
    por_pedido = {r["order_id"]: r["conta_receita"] for r in fato.select("order_id", "conta_receita").distinct().collect()}
    assert por_pedido == {"o1": True, "o2": True, "o3": False, "o5": True}
    assert str(ler(fato.filter("order_id = 'o1'"), "item")[0]["preco_com_frete"]) == "110.00"
    assert ler(fato.filter("order_id = 'o1'"), "item")[0]["mes"] == date(2017, 3, 1)


def test_vendas_diaria_so_conta_receita_e_nao_repete_pedido(spark, cenario):
    p, i = cenario
    dia = ler(gold.montar_vendas_diaria(gold.montar_fato_itens(i, p)), "data")
    marco = next(r for r in dia if r["data"] == date(2017, 3, 10))
    assert marco["pedidos"] == 2 and marco["itens"] == 3        # o1 (1 item) e o2 (2 itens); o3 cancelado fica de fora
    assert marco["faturamento_sem_frete"] == D("150.00") and marco["frete_total"] == D("30.00")
    assert marco["faturamento_com_frete"] == D("180.00")
    assert marco["ticket_medio"] == D("90.00") and marco["ticket_medio_sem_frete"] == D("75.00")


def test_perdas_por_motivo_e_pedido_sem_itens_usa_o_valor_pago(spark, cenario):
    p, _ = cenario
    perdas = {r["motivo"]: r for r in gold.montar_perdas(p).collect()}
    assert perdas["cancelamento"]["valor_perdido"] == D("35.00") and perdas["cancelamento"]["pedidos_sem_itens"] == 0
    assert perdas["indisponibilidade"]["valor_perdido"] == D("80.00") and perdas["indisponibilidade"]["pedidos_sem_itens"] == 1


def test_vendas_mensal_junta_vendas_e_perdas_por_mes_e_estado(spark, cenario):
    p, i = cenario
    fato = gold.montar_fato_itens(i, p)
    mensal = ler(gold.montar_vendas_mensal(fato, gold.montar_perdas(p)), "mes", "estado")
    por = {(r["mes"], r["estado"]): r for r in mensal}
    sp = por[(date(2017, 3, 1), "SP")]
    assert sp["pedidos"] == 1 and sp["faturamento_sem_frete"] == D("100.00") and sp["faturamento_com_frete"] == D("110.00")
    assert sp["perda_cancelamento"] == D("35.00") and sp["perda_indisponibilidade"] == D("80.00") and sp["pedidos_perdidos"] == 2
    rj = por[(date(2017, 3, 1), "RJ")]
    assert rj["faturamento_sem_frete"] == D("50.00") and rj["frete_total"] == D("20.00") and rj["perda_cancelamento"] == D("0.00")
    assert por[(date(2017, 4, 1), "SP")]["faturamento_sem_frete"] == D("200.00")
    # nada se perde: a soma mensal fecha com a receita da fato
    assert sum(r["faturamento_sem_frete"] for r in mensal) == D("350.00")


def test_vendas_mensal_mantem_mes_que_so_tem_perda(spark):
    p = pedidos(spark, {"order_id": "o9", "status": "canceled", "valor_total": D("42.00"), "qtd_itens": 0})
    fato = gold.montar_fato_itens(itens(spark, {"order_id": "nenhum", "preco": D("1.00")}), p)
    linha = gold.montar_vendas_mensal(fato, gold.montar_perdas(p)).collect()
    assert len(linha) == 1 and linha[0]["pedidos"] == 0 and linha[0]["faturamento_sem_frete"] == D("0.00")
    assert linha[0]["perda_cancelamento"] == D("42.00") and linha[0]["ticket_medio"] is None


def test_vendas_categoria_conta_o_pedido_uma_vez_em_cada_categoria(spark, cenario):
    p, i = cenario
    cat = {r["categoria"]: r for r in gold.montar_vendas_categoria(gold.montar_fato_itens(i, p)).filter("mes = '2017-03-01'").collect()}
    assert cat["cat_a"]["pedidos"] == 2 and cat["cat_a"]["faturamento_sem_frete"] == D("120.00")   # o1 e o2
    assert cat["cat_b"]["pedidos"] == 1 and cat["cat_b"]["faturamento_sem_frete"] == D("30.00")    # só o2


# --- Logística -----------------------------------------------------------------------------

def entrega(order_id, dias_entrega, dias_atraso, **extra):
    compra = datetime(2017, 3, 10)
    return {"order_id": order_id, "data_compra": compra, "dias_entrega": dias_entrega, "dias_atraso": dias_atraso,
            "atrasado": dias_atraso > 0, "data_entrega": datetime(2017, 3, 10 + dias_entrega),
            "data_entrega_estimada": datetime(2017, 3, 10 + dias_entrega - dias_atraso),
            "data_postagem": datetime(2017, 3, 12), "valor_itens": D("100.00"), "frete_total": D("20.00"), **extra}


def test_logistica_estado_exclui_nao_entregues_e_datas_incoerentes(spark):
    p = pedidos(
        spark,
        entrega("a", 10, -5),                                   # 10 dias, prometido 15, adiantado
        entrega("b", 20, 4),                                    # 20 dias, prometido 16, atrasado
        entrega("c", 8, 0, data_incoerente=True),               # incoerente: fora
        {"order_id": "d", "status": "shipped"},                 # não entregue: fora
        entrega("e", 12, 0, status="canceled"))                 # status diferente de delivered: fora
    r = gold.montar_logistica_estado(p).collect()[0]
    assert r["pedidos_entregues"] == 2 and r["pedidos_atrasados"] == 1 and r["pct_atraso"] == 50.0
    assert r["dias_entrega_medio"] == 15.0 and r["dias_prometidos_medio"] == 15.5 and r["dias_atraso_medio"] == -0.5
    assert r["frete_total"] == D("40.00") and r["frete_pct_do_valor"] == 20.0


def test_logistica_vendedor_atribui_o_pedido_a_cada_vendedor_e_confere_o_prazo_de_postagem(spark):
    p = pedidos(spark, entrega("a", 10, 0), entrega("b", 10, 3))
    i = itens(spark,
              {"order_id": "a", "seller_id": "s1", "preco": D("1"), "data_limite_postagem": datetime(2017, 3, 13)},   # postou dia 12: no prazo
              {"order_id": "b", "seller_id": "s1", "preco": D("1"), "data_limite_postagem": datetime(2017, 3, 11)},   # atrasou a postagem
              {"order_id": "b", "seller_id": "s2", "preco": D("1"), "data_limite_postagem": datetime(2017, 3, 12)})
    por = {r["seller_id"]: r for r in gold.montar_logistica_vendedor(gold.entregas_por_vendedor(p, i)).collect()}
    assert por["s1"]["pedidos_entregues"] == 2 and por["s1"]["pedidos_atrasados"] == 1 and por["s1"]["pct_atraso"] == 50.0
    assert por["s1"]["pct_postagem_no_prazo"] == 50.0 and por["s1"]["dias_postagem_medio"] == 2.0
    assert por["s2"]["pedidos_entregues"] == 1 and por["s2"]["pct_atraso"] == 100.0 and por["s2"]["pct_postagem_no_prazo"] == 100.0


# --- Satisfação ------------------------------------------------------------------------------

def test_notas_validas_so_usam_conta_na_media_e_pedidos_do_periodo(spark):
    p = pedidos(spark, {"order_id": "a"}, {"order_id": "b"})
    a = spark.createDataFrame([("a", 5, True), ("a", 1, False), ("b", 3, False), ("fora", 4, True)], AVALIACOES)
    assert {(r["order_id"], r["nota"]) for r in gold.notas_validas(a, p).collect()} == {("a", 5)}


def test_satisfacao_conta_a_nota_uma_vez_por_categoria_vendedor_e_faixa(spark):
    p = pedidos(spark,
                {"order_id": "a", "dias_atraso": -2},
                {"order_id": "b", "dias_atraso": 5},
                {"order_id": "c", "dias_atraso": None})           # sem entrega: não entra em faixa_atraso
    i = itens(spark,
              {"order_id": "a", "item": 1, "seller_id": "s1", "categoria": "cat_a", "preco": D("1")},
              {"order_id": "a", "item": 2, "seller_id": "s1", "categoria": "cat_a", "preco": D("1")},   # mesmo vendedor e categoria: 1 nota
              {"order_id": "b", "item": 1, "seller_id": "s1", "categoria": "cat_a", "preco": D("1")},
              {"order_id": "b", "item": 2, "seller_id": "s2", "categoria": "cat_b", "preco": D("1")},   # 2 vendedores e 2 categorias
              {"order_id": "c", "seller_id": "s2", "categoria": "cat_b", "preco": D("1")})
    a = spark.createDataFrame([("a", 5, True), ("b", 1, True), ("c", 4, True)], AVALIACOES)
    s = gold.montar_satisfacao(gold.notas_validas(a, p), i)
    por = {(r["dimensao"], r["valor"]): r for r in s.collect()}
    assert por[("categoria", "cat_a")]["qtd_avaliacoes"] == 2 and por[("categoria", "cat_a")]["nota_media"] == 3.0   # a (5) e b (1)
    assert por[("categoria", "cat_b")]["qtd_avaliacoes"] == 2 and por[("categoria", "cat_b")]["soma_notas"] == 5     # b (1) e c (4)
    assert por[("vendedor", "s1")]["qtd_avaliacoes"] == 2                                                              # a e b, não 3
    assert por[("vendedor", "s2")]["soma_notas"] == 5
    assert por[("faixa_atraso", "1 - sem atraso")]["nota_media"] == 5.0
    assert por[("faixa_atraso", "3 - 4 a 7 dias")]["nota_media"] == 1.0 and por[("faixa_atraso", "3 - 4 a 7 dias")]["qtd_notas_baixas"] == 1
    assert not any(k[0] == "faixa_atraso" and k[1] is None for k in por) and len([k for k in por if k[0] == "faixa_atraso"]) == 2


@pytest.mark.parametrize("dias, faixa", [(None, None), (-10, "1 - sem atraso"), (0, "1 - sem atraso"), (1, "2 - 1 a 3 dias"),
                                         (3, "2 - 1 a 3 dias"), (4, "3 - 4 a 7 dias"), (7, "3 - 4 a 7 dias"), (8, "4 - mais de 7 dias")])
def test_faixa_atraso(spark, dias, faixa):
    df = spark.createDataFrame([(dias,)], "d int")
    assert df.select(gold.faixa_atraso(df["d"]).alias("f")).first()["f"] == faixa


@pytest.mark.parametrize("valor, faixa", [("0.01", "1 - até R$ 50"), ("50.00", "1 - até R$ 50"), ("50.01", "2 - R$ 50 a 100"),
                                          ("200.00", "3 - R$ 100 a 200"), ("500.00", "4 - R$ 200 a 500"), ("500.01", "5 - acima de R$ 500")])
def test_faixa_valor(spark, valor, faixa):
    df = spark.createDataFrame([(D(valor),)], "v decimal(12,2)")
    assert df.select(gold.faixa_valor(df["v"]).alias("f")).first()["f"] == faixa


# --- Pagamentos --------------------------------------------------------------------------------

def test_pagamentos_por_forma_e_faixa_sem_pedidos_cancelados(spark):
    p = pedidos(spark, {"order_id": "a"}, {"order_id": "b"}, {"order_id": "c", "status": "canceled"})
    pg = spark.createDataFrame([
        ("a", 1, "credit_card", 10, D("300.00")), ("a", 2, "voucher", 1, D("40.00")),
        ("b", 1, "credit_card", 2, D("350.00")), ("c", 1, "boleto", 1, D("999.00"))], PAGAMENTOS)
    por = {(r["forma"], r["faixa_valor"]): r for r in gold.montar_formas_pagamento(pg, p).collect()}
    assert set(por) == {("credit_card", "4 - R$ 200 a 500"), ("voucher", "1 - até R$ 50")}
    cartao = por[("credit_card", "4 - R$ 200 a 500")]
    assert cartao["qtd_pagamentos"] == 2 and cartao["valor_total"] == D("650.00")
    assert cartao["soma_parcelas"] == 12 and cartao["parcelas_media"] == 6.0


# --- Ranking e curva ABC -----------------------------------------------------------------------

def test_ranking_e_curva_abc(spark):
    # faturamento: s1 70, s2 20, s3 5, s4 5  ->  acumulado antes: 0, 70, 90, 95  ->  A, A, B, C
    linhas_p = [{"order_id": f"o{n}", "data_compra": datetime(2017, 3, 10)} for n in range(1, 5)]
    p = pedidos(spark, *linhas_p)
    i = itens(spark,
              {"order_id": "o1", "seller_id": "s1", "preco": D("70.00")},
              {"order_id": "o2", "seller_id": "s2", "preco": D("20.00")},
              {"order_id": "o3", "seller_id": "s3", "preco": D("5.00")},
              {"order_id": "o4", "seller_id": "s4", "preco": D("5.00")})
    fato = gold.montar_fato_itens(i, p)
    a = spark.createDataFrame([("o1", 4, True), ("o2", 2, True)], AVALIACOES)
    r = gold.montar_ranking_vendedores(fato, gold.entregas_por_vendedor(p, i), gold.notas_validas(a, p), i).collect()
    assert [(x["posicao"], x["seller_id"], x["curva_abc"]) for x in r] == [(1, "s1", "A"), (2, "s2", "A"), (3, "s3", "B"), (4, "s4", "C")]
    assert [x["pct_acumulado"] for x in r] == [70.0, 90.0, 95.0, 100.0]
    assert [x["pct_faturamento"] for x in r] == [70.0, 20.0, 5.0, 5.0]
    assert r[0]["nota_media"] == 4.0 and r[2]["nota_media"] is None   # s3 não tem avaliação


def test_ranking_nao_conta_pedido_cancelado_no_faturamento(spark):
    p = pedidos(spark, {"order_id": "o1"}, {"order_id": "o2", "status": "canceled"})
    i = itens(spark, {"order_id": "o1", "seller_id": "s1", "preco": D("10.00")}, {"order_id": "o2", "seller_id": "s1", "preco": D("90.00")})
    r = gold.montar_ranking_vendedores(gold.montar_fato_itens(i, p), gold.entregas_por_vendedor(p, i),
                                       gold.notas_validas(spark.createDataFrame([], AVALIACOES), p), i).collect()
    assert len(r) == 1 and r[0]["faturamento_sem_frete"] == D("10.00") and r[0]["pedidos"] == 1


# --- Montagem completa --------------------------------------------------------------------------

def test_montar_gold_devolve_todas_as_tabelas_previstas(spark, cenario):
    p, i = cenario
    pg = spark.createDataFrame([("o1", 1, "credit_card", 1, D("110.00"))], PAGAMENTOS)
    a = spark.createDataFrame([("o1", 5, True)], AVALIACOES)
    tabelas = gold.montar_gold(p, i, pg, a)
    assert list(tabelas) == gold.TABELAS
    assert all(df.count() >= 0 for df in tabelas.values())
