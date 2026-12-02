"""Testes da API Olist, com uma amostra pequena de CSVs criada na hora (não usa os dados reais)."""
import pytest
from fastapi.testclient import TestClient

COLUNAS = {
    "olist_orders_dataset.csv": "order_id,customer_id,order_status,order_purchase_timestamp,order_approved_at,order_delivered_carrier_date,order_delivered_customer_date,order_estimated_delivery_date",
    "olist_order_items_dataset.csv": "order_id,order_item_id,product_id,seller_id,shipping_limit_date,price,freight_value",
    "olist_order_payments_dataset.csv": "order_id,payment_sequential,payment_type,payment_installments,payment_value",
    "olist_order_reviews_dataset.csv": "review_id,order_id,review_score,review_comment_title,review_comment_message,review_creation_date,review_answer_timestamp",
    "olist_customers_dataset.csv": "customer_id,customer_unique_id,customer_zip_code_prefix,customer_city,customer_state",
    "olist_sellers_dataset.csv": "seller_id,seller_zip_code_prefix,seller_city,seller_state",
    "olist_products_dataset.csv": "product_id,product_category_name,product_name_lenght,product_description_lenght,product_photos_qty,product_weight_g,product_length_cm,product_height_cm,product_width_cm",
    "product_category_name_translation.csv": "product_category_name,product_category_name_english",
    "olist_geolocation_dataset.csv": "geolocation_zip_code_prefix,geolocation_lat,geolocation_lng,geolocation_city,geolocation_state",
}

LINHAS = {
    # c é o pedido mais antigo; b nasce no dia 02 e a no dia 03 (a ordem do arquivo difere da ordem por order_id)
    "olist_orders_dataset.csv": [
        "b,cli2,delivered,2017-01-02 10:00:00,2017-01-02 11:00:00,,,2017-02-01 00:00:00",
        "a,cli1,shipped,2017-01-03 23:59:59,,,,2017-02-10 00:00:00",
        "c,cli1,delivered,2016-12-31 08:00:00,2016-12-31 09:00:00,2017-01-02 00:00:00,2017-01-05 00:00:00,2017-01-20 00:00:00",
    ],
    "olist_order_items_dataset.csv": [
        "a,10,p1,s1,2017-01-05 00:00:00,10.00,2.00",
        "a,2,p2,s1,2017-01-05 00:00:00,20.00,3.00",
        "b,1,p1,s2,2017-01-04 00:00:00,30.00,4.00",
        "c,1,p2,s2,2017-01-01 00:00:00,40.00,5.00",
    ],
    "olist_order_payments_dataset.csv": [
        "a,1,credit_card,3,12.00",
        "b,2,voucher,1,4.00",
        "b,1,credit_card,1,30.00",
        "c,1,boleto,1,45.00",
    ],
    "olist_order_reviews_dataset.csv": [
        "r2,b,4,,,2017-01-10 00:00:00,2017-01-11 00:00:00",
        "r1,a,5,Ótimo,Chegou rápido,2017-01-12 00:00:00,2017-01-13 00:00:00",
        "r1,c,5,Ótimo,Chegou rápido,2017-01-12 00:00:00,2017-01-13 00:00:00",
    ],
    "olist_customers_dataset.csv": [
        "cli2,u2,01310,São Paulo,SP",
        "cli1,u1,00123,Rio de Janeiro,RJ",
    ],
    "olist_sellers_dataset.csv": ["s2,13023,campinas,SP", "s1,01001,sao paulo,SP"],
    "olist_products_dataset.csv": ["p2,,,,,100,10,10,10", "p1,beleza_saude,40,300,2,500,20,15,12"],
    "product_category_name_translation.csv": ["beleza_saude,health_beauty", "agro_industria_e_comercio,agro_industry_and_commerce"],
    "olist_geolocation_dataset.csv": [
        "01037,-23.5,-46.6,sao paulo,SP",
        "01037,-23.6,-46.7,são paulo,SP",
        "00500,-1.0,-2.0,x,SP",
    ],
}


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    pasta = tmp_path_factory.mktemp("dados")
    for arquivo, cabecalho in COLUNAS.items():
        (pasta / arquivo).write_text("\n".join([cabecalho] + LINHAS[arquivo]) + "\n", encoding="utf-8")
    import os
    os.environ["DADOS_DIR"] = str(pasta)
    import main
    with TestClient(main.app) as c:
        yield c


def ids(resposta, chave="order_id"):
    return [linha[chave] for linha in resposta.json()["dados"]]


def test_saude_informa_as_linhas_de_cada_tabela(client):
    r = client.get("/saude")
    assert r.status_code == 200
    assert r.json()["linhas"]["pedidos"] == 3
    assert r.json()["linhas"]["geolocalizacao"] == 3


def test_formato_da_resposta(client):
    corpo = client.get("/pedidos").json()
    assert set(corpo) == {"pagina", "tamanho", "total", "dados"}
    assert (corpo["pagina"], corpo["tamanho"], corpo["total"]) == (1, 1000, 3)


def test_pedidos_ordenados_pela_chave_e_nao_pela_ordem_do_arquivo(client):
    assert ids(client.get("/pedidos")) == ["a", "b", "c"]


def test_paginacao_estavel_sem_repetir_nem_perder_linhas(client):
    paginas = [ids(client.get("/pedidos", params={"pagina": p, "tamanho": 2})) for p in (1, 2, 3)]
    assert paginas == [["a", "b"], ["c"], []]


def test_pagina_alem_do_fim_vem_vazia_mas_com_o_total(client):
    corpo = client.get("/pedidos", params={"pagina": 99}).json()
    assert corpo["dados"] == [] and corpo["total"] == 3


def test_vazio_vira_null_e_ausente_nao_vira_nan(client):
    a = client.get("/pedidos").json()["dados"][0]
    assert a["order_approved_at"] is None
    assert a["order_delivered_customer_date"] is None


def test_cep_preserva_o_zero_a_esquerda(client):
    assert [c["customer_zip_code_prefix"] for c in client.get("/clientes").json()["dados"]] == ["00123", "01310"]
    assert client.get("/geolocalizacao").json()["dados"][0]["geolocation_zip_code_prefix"] == "00500"


def test_acentos_chegam_corretos(client):
    assert client.get("/avaliacoes").json()["dados"][0]["review_comment_title"] == "Ótimo"
    assert client.get("/clientes").json()["dados"][1]["customer_city"] == "São Paulo"


def test_itens_ordenam_o_numero_do_item_como_numero(client):
    itens = client.get("/itens").json()["dados"]
    assert [(i["order_id"], i["order_item_id"]) for i in itens[:2]] == [("a", "2"), ("a", "10")]


def test_pagamentos_ordenam_a_sequencia_como_numero(client):
    pag = client.get("/pagamentos").json()["dados"]
    assert [(p["order_id"], p["payment_sequential"]) for p in pag] == [("a", "1"), ("b", "1"), ("b", "2"), ("c", "1")]


def test_geolocalizacao_sem_chave_mantem_a_ordem_do_arquivo_no_empate(client):
    cidades = [g["geolocation_city"] for g in client.get("/geolocalizacao").json()["dados"]]
    assert cidades == ["x", "sao paulo", "são paulo"]


def test_filtro_de_data_nos_pedidos_inclui_as_duas_pontas(client):
    r = client.get("/pedidos", params={"data_inicio": "2017-01-02", "data_fim": "2017-01-03"})
    assert ids(r) == ["a", "b"] and r.json()["total"] == 2


def test_filtro_de_um_unico_dia_pega_ate_23h59(client):
    assert ids(client.get("/pedidos", params={"data_inicio": "2017-01-03", "data_fim": "2017-01-03"})) == ["a"]


def test_filtro_so_com_data_inicio_ou_so_com_data_fim(client):
    assert ids(client.get("/pedidos", params={"data_inicio": "2017-01-02"})) == ["a", "b"]
    assert ids(client.get("/pedidos", params={"data_fim": "2016-12-31"})) == ["c"]


def test_itens_pagamentos_e_avaliacoes_filtram_pela_data_de_compra_do_pedido(client):
    params = {"data_inicio": "2017-01-02", "data_fim": "2017-01-02"}  # só o pedido b
    assert {i["order_id"] for i in client.get("/itens", params=params).json()["dados"]} == {"b"}
    assert {p["order_id"] for p in client.get("/pagamentos", params=params).json()["dados"]} == {"b"}
    assert {a["order_id"] for a in client.get("/avaliacoes", params=params).json()["dados"]} == {"b"}


def test_total_reflete_o_filtro_e_nao_a_pagina(client):
    corpo = client.get("/itens", params={"data_inicio": "2017-01-02", "tamanho": 1}).json()
    assert corpo["total"] == 3 and len(corpo["dados"]) == 1  # itens de a (2) e b (1)


def test_filtro_sem_resultado_devolve_lista_vazia(client):
    corpo = client.get("/pedidos", params={"data_inicio": "2030-01-01"}).json()
    assert corpo["total"] == 0 and corpo["dados"] == []


def test_data_invalida_ou_invertida_e_rejeitada(client):
    assert client.get("/pedidos", params={"data_inicio": "ontem"}).status_code == 422
    assert client.get("/pedidos", params={"data_inicio": "2017-02-01", "data_fim": "2017-01-01"}).status_code == 422


def test_pagina_e_tamanho_invalidos_sao_rejeitados(client):
    assert client.get("/pedidos", params={"pagina": 0}).status_code == 422
    assert client.get("/pedidos", params={"tamanho": 0}).status_code == 422
    assert client.get("/pedidos", params={"tamanho": 5001}).status_code == 422


def test_categorias_vem_inteira_sem_paginacao(client):
    corpo = client.get("/categorias").json()
    assert corpo["total"] == 2 and len(corpo["dados"]) == 2


def test_tabelas_sem_filtro_de_data_ignoram_o_parametro(client):
    assert client.get("/clientes", params={"data_inicio": "2030-01-01"}).json()["total"] == 2


def test_documentacao_swagger_disponivel(client):
    assert client.get("/docs").status_code == 200
    assert "/pedidos" in client.get("/openapi.json").json()["paths"]


def test_mapa_dos_estados_tem_os_27_estados_com_sigla(client):
    r = client.get("/mapas/brasil-estados.geojson")
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/geo+json")
    siglas = sorted(f["properties"]["sigla"] for f in r.json()["features"])
    assert len(siglas) == 27 and siglas[0] == "AC" and "SP" in siglas and "DF" in siglas
