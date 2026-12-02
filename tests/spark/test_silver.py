"""Testes das transformações da Silver (spark/silver.py), com amostras pequenas escritas à mão.

Rode com:  .\\scripts\\spark.ps1 -Acao testar      (precisam do PySpark, que está na imagem olist-spark)
"""
from datetime import datetime
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

import silver  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("testes-silver")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def tabela(spark, colunas, linhas):
    """DataFrame só de texto, como a Bronze entrega."""
    return spark.createDataFrame(linhas, ", ".join(f"{c} string" for c in colunas.split()))


def por(df, chave):
    return {r[chave]: r.asDict() for r in df.collect()}


def dt(texto):
    return datetime.strptime(texto, "%Y-%m-%d %H:%M:%S")


# --- Texto e dimensões ------------------------------------------------------------

def test_normalizar_texto_tira_acento_caixa_e_espacos(spark):
    df = spark.createDataFrame([(" São Paulo ",), ("ÁGUA BRANCA",), ("Ribeirão",)], "c string")
    out = [r[0] for r in df.select(silver.normalizar_texto(silver.F.col("c"))).collect()]
    assert out == ["sao paulo", "agua branca", "ribeirao"]


def test_clientes_completa_o_zero_do_cep_arruma_estado_e_tira_duplicata(spark):
    df = tabela(spark, "customer_id customer_unique_id customer_zip_code_prefix customer_city customer_state", [
        ("c1", "u1", "123", " São Paulo ", " sp"), ("c1", "u1", "123", " São Paulo ", " sp"), ("c2", "u1", "01310", "rio", "RJ")])
    out = por(silver.montar_clientes(df), "customer_id")
    assert len(out) == 2
    assert out["c1"]["cep"] == "00123" and out["c1"]["estado"] == "SP"
    assert out["c1"]["cidade"] == "São Paulo" and out["c1"]["cidade_norm"] == "sao paulo"
    assert out["c1"]["customer_unique_id"] == out["c2"]["customer_unique_id"] == "u1"  # mesma pessoa, dois pedidos


def test_produtos_renomeia_tipa_traduz_e_marca_sem_categoria(spark):
    produtos = tabela(spark, "product_id product_category_name product_name_lenght product_description_lenght product_photos_qty product_weight_g product_length_cm product_height_cm product_width_cm", [
        ("p1", "beleza_saude", "40", "300", "2", "500", "20", "15", "12"),
        ("p2", None, None, None, None, "100", "10", "10", "10"),
        ("p3", "pc_gamer", "10", "10", "1", None, None, None, None)])
    categorias = tabela(spark, "product_category_name product_category_name_english", [("beleza_saude", "health_beauty")])
    saida = silver.montar_produtos(produtos, categorias)
    assert "nome_tamanho" in saida.columns and "product_name_lenght" not in saida.columns
    out = por(saida, "product_id")
    assert (out["p1"]["categoria"], out["p1"]["categoria_en"], out["p1"]["nome_tamanho"], out["p1"]["peso_g"]) == ("beleza_saude", "health_beauty", 40, 500)
    assert (out["p2"]["categoria"], out["p2"]["categoria_en"]) == ("sem_categoria", "sem_categoria")
    assert (out["p3"]["categoria"], out["p3"]["categoria_en"]) == ("pc_gamer", "pc_gamer")  # sem tradução: mantém o nome
    assert out["p3"]["peso_g"] is None  # vazio continua nulo, não vira zero


# --- Geolocalização ---------------------------------------------------------------

def geo(spark, linhas):
    return tabela(spark, "geolocation_zip_code_prefix geolocation_lat geolocation_lng geolocation_city geolocation_state", linhas)


def test_geolocalizacao_um_cep_por_linha_com_a_mediana_das_coordenadas(spark):
    out = por(silver.consolidar_geolocalizacao(geo(spark, [
        ("01037", "-23.5", "-46.6", "sao paulo", "SP"), ("1037", "-23.6", "-46.7", "sao paulo", "SP"),
        ("01037", "-23.9", "-46.9", "sao paulo", "SP")])), "cep")
    assert list(out) == ["01037"]
    assert out["01037"]["lat"] == pytest.approx(-23.6) and out["01037"]["lng"] == pytest.approx(-46.7)
    assert out["01037"]["qtd_registros"] == 3


def test_geolocalizacao_ignora_coordenada_fora_do_brasil(spark):
    out = por(silver.consolidar_geolocalizacao(geo(spark, [
        ("01001", "-23.55", "-46.63", "x", "SP"), ("01001", "40.0", "10.0", "x", "SP"), ("01001", "-23.57", "-46.65", "x", "SP")])), "cep")
    assert out["01001"]["lat"] == pytest.approx(-23.56)  # mediana só das duas válidas


def test_geolocalizacao_cep_sem_coordenada_valida_continua_na_tabela_sem_lat_lng(spark):
    out = por(silver.consolidar_geolocalizacao(geo(spark, [("00500", "50.0", "10.0", "x", "SP"), ("00500", "60.0", "11.0", "x", "SP")])), "cep")
    assert out["00500"]["lat"] is None and out["00500"]["lng"] is None and out["00500"]["qtd_registros"] == 2


def test_geolocalizacao_escolhe_a_grafia_mais_frequente_ignorando_acento_e_caixa(spark):
    out = por(silver.consolidar_geolocalizacao(geo(spark, [
        ("01037", "-23.5", "-46.6", "sao paulo", "SP"), ("01037", "-23.5", "-46.6", "sao paulo", "SP"),
        ("01037", "-23.5", "-46.6", "são paulo", "SP"), ("01037", "-23.5", "-46.6", "Campinas", "SP")])), "cep")
    assert out["01037"]["cidade"] == "sao paulo"      # 3 registros do mesmo nome (2 com a grafia sem acento)
    assert out["01037"]["cidade_norm"] == "sao paulo"


def test_geolocalizacao_estado_e_o_mais_frequente(spark):
    out = por(silver.consolidar_geolocalizacao(geo(spark, [
        ("01037", "-23.5", "-46.6", "x", "sp"), ("01037", "-23.5", "-46.6", "x", "SP"), ("01037", "-23.5", "-46.6", "x", "RJ")])), "cep")
    assert out["01037"]["estado"] == "SP"


# --- Itens e pagamentos ---------------------------------------------------------------

def test_itens_trazem_categoria_traduzida_vendedor_e_valores_com_centavos(spark):
    itens = tabela(spark, "order_id order_item_id product_id seller_id shipping_limit_date price freight_value", [
        ("o1", "2", "p1", "s1", "2017-01-05 10:00:00", "10.50", "2.00"), ("o1", "10", "p2", "s2", "2017-01-05 10:00:00", "20.00", "0.00")])
    produtos = spark.createDataFrame([("p1", "beleza", "beauty")], "product_id string, categoria string, categoria_en string")
    vendedores = spark.createDataFrame([("s1", "SP", "sao paulo")], "seller_id string, estado string, cidade string")
    out = por(silver.montar_itens(itens, produtos, vendedores), "item")
    assert out[2]["preco"] == Decimal("10.50") and out[2]["frete"] == Decimal("2.00")
    assert (out[2]["categoria"], out[2]["categoria_en"], out[2]["vendedor_estado"]) == ("beleza", "beauty", "SP")
    assert (out[10]["categoria"], out[10]["vendedor_estado"]) == ("sem_categoria", None)  # produto e vendedor desconhecidos
    assert out[2]["data_limite_postagem"] == dt("2017-01-05 10:00:00")


def test_pagamentos_tipados(spark):
    pag = tabela(spark, "order_id payment_sequential payment_type payment_installments payment_value", [("o1", "2", "voucher", "1", "4.00")])
    r = silver.montar_pagamentos(pag).first()
    assert (r["sequencia"], r["forma"], r["parcelas"], r["valor"]) == (2, "voucher", 1, Decimal("4.00"))


def test_forma_de_pagamento_principal_e_a_de_maior_valor_e_no_empate_a_primeira(spark):
    pag = silver.montar_pagamentos(tabela(spark, "order_id payment_sequential payment_type payment_installments payment_value", [
        ("a", "1", "voucher", "1", "4.00"), ("a", "2", "credit_card", "3", "30.00"),
        ("b", "2", "boleto", "1", "10.00"), ("b", "1", "credit_card", "1", "10.00")]))
    out = por(silver.totais_dos_pagamentos(pag), "order_id")
    assert out["a"]["forma_pagamento_principal"] == "credit_card" and out["a"]["valor_pago"] == Decimal("34.00")
    assert out["b"]["forma_pagamento_principal"] == "credit_card"  # empate: vence a sequência 1


# --- Avaliações -----------------------------------------------------------------------

def avaliacoes_amostra(spark):
    av = tabela(spark, "review_id order_id review_score review_comment_title review_comment_message review_creation_date review_answer_timestamp", [
        ("r1", "o1", "1", None, "ruim", "2017-01-09 00:00:00", "2017-01-10 00:00:00"),
        ("r2", "o1", "5", "  ", "Ótimo\r\nvolto sempre", "2017-01-11 00:00:00", "2017-01-12 00:00:00"),
        ("rX", "o2", "4", None, None, "2017-01-08 00:00:00", "2017-01-09 00:00:00"),
        ("rX", "o3", "4", None, None, "2017-01-08 00:00:00", "2017-01-09 00:00:00")])
    ped = spark.createDataFrame([("o1", dt("2017-01-02 00:00:00")), ("o2", dt("2017-01-01 00:00:00")), ("o3", dt("2017-01-05 00:00:00"))],
                                "order_id string, data_compra timestamp")
    return silver.montar_avaliacoes(av, ped)


def test_pedido_com_varias_avaliacoes_vale_pela_mais_recente(spark):
    out = {(r["review_id"], r["order_id"]): r for r in avaliacoes_amostra(spark).collect()}
    assert out[("r2", "o1")]["eh_ultima_do_pedido"] and not out[("r1", "o1")]["eh_ultima_do_pedido"]
    assert out[("r2", "o1")]["conta_na_media"] and not out[("r1", "o1")]["conta_na_media"]


def test_mesmo_review_id_em_varios_pedidos_conta_uma_vez_no_pedido_mais_antigo(spark):
    out = {(r["review_id"], r["order_id"]): r for r in avaliacoes_amostra(spark).collect()}
    assert out[("rX", "o2")]["conta_na_media"] is True    # compra de 01/01
    assert out[("rX", "o3")]["conta_na_media"] is False   # compra de 05/01: mesma avaliação, não conta de novo
    assert sum(1 for r in avaliacoes_amostra(spark).collect() if r["conta_na_media"]) == 2


def test_nenhuma_avaliacao_e_perdida_e_o_comentario_e_limpo_sem_perder_a_quebra_de_linha(spark):
    linhas = avaliacoes_amostra(spark).collect()
    assert len(linhas) == 4
    r2 = next(r for r in linhas if r["review_id"] == "r2")
    assert r2["comentario_titulo"] is None                       # só espaços vira nulo
    assert r2["comentario_mensagem"] == "Ótimo\r\nvolto sempre"  # o \r\n interno é preservado
    assert r2["nota"] == 5


# --- Datas e entrega ------------------------------------------------------------------

COLS_PEDIDO = "order_id customer_id order_status order_purchase_timestamp order_approved_at order_delivered_carrier_date order_delivered_customer_date order_estimated_delivery_date"


def marcados(spark, linhas):
    return por(silver.marcar_datas(silver.tipar_pedidos(tabela(spark, COLS_PEDIDO, linhas))), "order_id")


def test_pedido_normal_nao_e_marcado(spark):
    out = marcados(spark, [("ok", "c", "delivered", "2017-01-01 10:00:00", "2017-01-01 11:00:00", "2017-01-02 00:00:00", "2017-01-05 00:00:00", "2017-01-20 00:00:00")])
    assert out["ok"]["data_incoerente"] is False and out["ok"]["motivo_data"] is None


def test_datas_incoerentes_sao_marcadas_com_o_motivo_e_nao_descartadas(spark):
    out = marcados(spark, [
        ("a", "c", "delivered", "2017-01-01 10:00:00", "2017-01-03 00:00:00", "2017-01-02 00:00:00", "2017-01-05 00:00:00", "2017-01-20 00:00:00"),
        ("b", "c", "delivered", "2017-01-01 10:00:00", "2017-01-01 11:00:00", "2017-01-06 00:00:00", "2017-01-05 00:00:00", "2016-12-01 00:00:00"),
        ("c", "c", "delivered", "2017-01-01 10:00:00", "2017-01-01 11:00:00", "2017-01-02 00:00:00", None, "2017-01-20 00:00:00"),
        ("d", "c", "shipped", "2017-01-01 10:00:00", "2017-01-01 11:00:00", "2017-01-02 00:00:00", "2017-01-05 00:00:00", "2017-01-20 00:00:00"),
        ("e", "c", "canceled", "2017-01-01 10:00:00", None, None, None, "2017-01-20 00:00:00")])
    assert out["a"]["motivo_data"] == "postado antes da aprovação"
    assert out["b"]["motivo_data"] == "entregue antes de postado; entrega estimada antes da compra"  # vários motivos, em ordem
    assert out["c"]["motivo_data"] == "delivered sem data de entrega"
    assert out["d"]["motivo_data"] == "data de entrega em pedido não entregue"
    assert out["e"]["data_incoerente"] is False  # cancelado sem datas é normal
    assert len(out) == 5


def test_aprovado_antes_da_compra_e_entregue_antes_da_compra(spark):
    out = marcados(spark, [("a", "c", "delivered", "2017-01-05 10:00:00", "2017-01-01 00:00:00", None, "2017-01-02 00:00:00", "2017-01-20 00:00:00")])
    assert "aprovado antes da compra" in out["a"]["motivo_data"] and "entregue antes da compra" in out["a"]["motivo_data"]


def entregas(spark, linhas):
    return por(silver.calcular_entrega(silver.tipar_pedidos(tabela(spark, COLS_PEDIDO, linhas))), "order_id")


def test_dias_de_entrega_e_atraso_em_dias_de_calendario(spark):
    out = entregas(spark, [
        ("tarde", "c", "delivered", "2017-01-01 23:00:00", None, None, "2017-01-11 01:00:00", "2017-01-10 23:59:59"),   # 1 dia depois do prazo
        ("no_dia", "c", "delivered", "2017-01-01 10:00:00", None, None, "2017-01-10 23:00:00", "2017-01-10 00:00:00"),   # mesmo dia: não é atraso
        ("cedo", "c", "delivered", "2017-01-01 10:00:00", None, None, "2017-01-05 10:00:00", "2017-01-10 00:00:00"),
        ("andando", "c", "shipped", "2017-01-01 10:00:00", None, None, None, "2017-01-10 00:00:00")])
    assert (out["tarde"]["dias_entrega"], out["tarde"]["dias_atraso"], out["tarde"]["atrasado"]) == (10, 1, True)
    assert (out["no_dia"]["dias_atraso"], out["no_dia"]["atrasado"]) == (0, False)
    assert (out["cedo"]["dias_atraso"], out["cedo"]["atrasado"]) == (-5, False)
    assert (out["andando"]["dias_entrega"], out["andando"]["dias_atraso"], out["andando"]["atrasado"]) == (None, None, None)


# --- Pedidos (tudo junto) -------------------------------------------------------------

def silver_de_exemplo(spark):
    bronze_pedidos = tabela(spark, COLS_PEDIDO, [
        ("o1", "c1", "delivered", "2017-03-10 10:00:00", "2017-03-10 11:00:00", "2017-03-11 00:00:00", "2017-03-20 00:00:00", "2017-03-15 00:00:00"),
        ("o2", "c2", "unavailable", "2017-11-24 09:00:00", "2017-11-24 09:30:00", None, None, "2017-12-20 00:00:00"),
        ("o3", "c2", "canceled", "2018-01-02 09:00:00", None, None, None, "2018-02-01 00:00:00")])
    clientes = silver.montar_clientes(tabela(spark, "customer_id customer_unique_id customer_zip_code_prefix customer_city customer_state", [
        ("c1", "u1", "01310", "sao paulo", "SP"), ("c2", "u2", "20000", "rio", "RJ")]))
    produtos = spark.createDataFrame([("p1", "beleza", "beauty"), ("p2", "sem_categoria", "sem_categoria")], "product_id string, categoria string, categoria_en string")
    vendedores = spark.createDataFrame([("s1", "SP", "x"), ("s2", "MG", "y")], "seller_id string, estado string, cidade string")
    itens = silver.montar_itens(tabela(spark, "order_id order_item_id product_id seller_id shipping_limit_date price freight_value", [
        ("o1", "1", "p1", "s1", "2017-03-12 00:00:00", "100.00", "10.00"), ("o1", "2", "p2", "s2", "2017-03-12 00:00:00", "50.50", "5.25")]), produtos, vendedores)
    pagamentos = silver.montar_pagamentos(tabela(spark, "order_id payment_sequential payment_type payment_installments payment_value", [
        ("o1", "1", "credit_card", "3", "165.75"), ("o2", "1", "boleto", "1", "80.00")]))
    pedidos_t = silver.tipar_pedidos(bronze_pedidos)
    avaliacoes = silver.montar_avaliacoes(tabela(spark, "review_id order_id review_score review_comment_title review_comment_message review_creation_date review_answer_timestamp", [
        ("r1", "o1", "2", None, None, "2017-03-21 00:00:00", "2017-03-22 00:00:00"), ("r2", "o1", "5", None, None, "2017-03-23 00:00:00", "2017-03-24 00:00:00")]), pedidos_t)
    return por(silver.montar_pedidos(bronze_pedidos, clientes, itens, pagamentos, avaliacoes), "order_id")


def test_pedido_com_itens_soma_itens_e_frete_e_traz_nota_pagamento_e_entrega(spark):
    o1 = silver_de_exemplo(spark)["o1"]
    assert o1["valor_itens"] == Decimal("150.50") and o1["frete_total"] == Decimal("15.25")
    assert o1["valor_total"] == Decimal("165.75") and o1["origem_valor"] == "itens"
    assert (o1["qtd_itens"], o1["qtd_vendedores"], o1["qtd_categorias"]) == (2, 2, 2)  # fica marcado como multi-vendedor e multi-categoria
    assert o1["valor_pago"] == Decimal("165.75") and o1["forma_pagamento_principal"] == "credit_card"
    assert (o1["nota_avaliacao"], o1["avaliacao_conta_na_media"]) == (5, True)  # a mais recente
    assert (o1["cliente_estado"], o1["customer_unique_id"]) == ("SP", "u1")
    assert (o1["dias_entrega"], o1["dias_atraso"], o1["atrasado"]) == (10, 5, True)
    assert (o1["ano"], o1["mes"]) == (2017, 3)


def test_pedido_indisponivel_sem_itens_usa_o_valor_pago_e_diz_de_onde_veio(spark):
    o2 = silver_de_exemplo(spark)["o2"]
    assert (o2["qtd_itens"], o2["qtd_vendedores"], o2["qtd_categorias"]) == (0, 0, 0)
    assert o2["valor_itens"] is None and o2["frete_total"] is None
    assert o2["valor_total"] == Decimal("80.00") and o2["origem_valor"] == "pagamento"
    assert o2["nota_avaliacao"] is None and o2["avaliacao_conta_na_media"] is None


def test_pedido_sem_itens_e_sem_pagamento_fica_sem_valor_mas_nao_some(spark):
    o3 = silver_de_exemplo(spark)["o3"]
    assert o3["origem_valor"] == "sem_valor" and o3["valor_total"] is None
    assert (o3["ano"], o3["mes"]) == (2018, 1)


def test_nenhum_pedido_e_perdido_nem_duplicado_pelos_joins(spark):
    assert sorted(silver_de_exemplo(spark)) == ["o1", "o2", "o3"]
