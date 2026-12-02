"""Testes da coleta (coleta/coletar.py).

Os testes de banco usam o Postgres do cluster num schema temporário (raw_teste), sem tocar nos dados
reais. Rodam quando há conexão e a variável PGPASSWORD; senão são pulados.
  PowerShell:  $env:PGPASSWORD = (senha do postgres); python -m pytest
"""
import os

import psycopg
import pytest
import requests

import coletar


# --- Sem banco ---------------------------------------------------------------

class RespostaFalsa:
    def __init__(self, status=200, corpo=None):
        self.status_code, self._corpo = status, corpo or {}

    @property
    def ok(self):
        return self.status_code < 400

    def json(self):
        return self._corpo

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class SessaoFalsa:
    """Devolve as respostas na ordem; guarda as chamadas feitas."""

    def __init__(self, respostas):
        self.respostas, self.chamadas = list(respostas), []

    def get(self, url, params=None, timeout=None):
        self.chamadas.append((url, dict(params or {})))
        r = self.respostas.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


@pytest.fixture(autouse=True)
def sem_espera(monkeypatch):
    monkeypatch.setattr(coletar.time, "sleep", lambda s: None)


def test_row_hash_igual_para_linhas_iguais_e_diferente_quando_algo_muda():
    assert coletar.row_hash(["a", "b"]) == coletar.row_hash(["a", "b"])
    assert coletar.row_hash(["a", "b"]) != coletar.row_hash(["a", "c"])
    assert coletar.row_hash(["a", "b"]) != coletar.row_hash(["b", "a"])


def test_row_hash_distingue_vazio_de_texto_vazio():
    assert coletar.row_hash(["a", None]) != coletar.row_hash(["a", ""])


def test_obter_repete_em_erro_5xx_e_de_rede_e_depois_devolve_o_corpo():
    s = SessaoFalsa([RespostaFalsa(503), requests.ConnectionError("caiu"), RespostaFalsa(200, {"ok": 1})])
    assert coletar.obter(s, "http://x/pedidos", {}) == {"ok": 1}
    assert len(s.chamadas) == 3


def test_obter_desiste_depois_de_todas_as_tentativas():
    s = SessaoFalsa([RespostaFalsa(500)] * coletar.TENTATIVAS)
    with pytest.raises(RuntimeError, match="falhou após"):
        coletar.obter(s, "http://x/pedidos", {})
    assert len(s.chamadas) == coletar.TENTATIVAS


def test_obter_nao_repete_erro_4xx():
    s = SessaoFalsa([RespostaFalsa(422)])
    with pytest.raises(requests.HTTPError):
        coletar.obter(s, "http://x/pedidos", {})
    assert len(s.chamadas) == 1


def _pagina(total, linhas):
    return RespostaFalsa(200, {"total": total, "dados": linhas})


def test_paginas_percorre_ate_o_total_sem_pedir_pagina_extra():
    s = SessaoFalsa([_pagina(5, [{"i": 1}, {"i": 2}]), _pagina(5, [{"i": 3}, {"i": 4}]), _pagina(5, [{"i": 5}])])
    lotes = list(coletar.paginas(s, "http://x", "pedidos", 2, {"data_inicio": "2017-01-01"}))
    assert [len(l) for l in lotes] == [2, 2, 1]
    assert [c[1]["pagina"] for c in s.chamadas] == [1, 2, 3]
    assert all(c[1]["tamanho"] == 2 and c[1]["data_inicio"] == "2017-01-01" for c in s.chamadas)


def test_paginas_de_tabela_vazia_nao_devolve_nada():
    assert list(coletar.paginas(SessaoFalsa([_pagina(0, [])]), "http://x", "pedidos", 100, {})) == []


# --- Com banco (schema temporário) -------------------------------------------

@pytest.fixture
def db(monkeypatch):
    if not os.environ.get("PGPASSWORD"):
        pytest.skip("PGPASSWORD não definida: testes de banco pulados")
    for var, padrao in [("PGHOST", "127.0.0.1"), ("PGPORT", "5432"), ("PGDATABASE", "olist"), ("PGUSER", "postgres")]:
        monkeypatch.setenv(var, os.environ.get(var, padrao))
    monkeypatch.setenv("PGCONNECT_TIMEOUT", "3")
    try:
        conn = coletar.abrir_conexao()  # a mesma conexão que a coleta usa de verdade
    except psycopg.OperationalError as e:
        pytest.skip(f"Postgres inacessível: {e}")
    conn.execute("DROP SCHEMA IF EXISTS raw_teste CASCADE")
    conn.execute("CREATE SCHEMA raw_teste")
    for t in coletar.TABELAS:
        conn.execute(f"CREATE TABLE raw_teste.{t} (LIKE raw.{t} INCLUDING ALL)")
    conn.execute("CREATE TABLE raw_teste.controle_coleta (LIKE public.controle_coleta INCLUDING ALL)")
    conn.execute("SET search_path TO raw_teste, public")  # o controle_coleta usado é o do schema de teste
    yield conn
    conn.execute("DROP SCHEMA raw_teste CASCADE")
    conn.close()


def vendedor(i, cidade="sao paulo"):
    return {"seller_id": f"s{i}", "seller_zip_code_prefix": "01001", "seller_city": cidade, "seller_state": "SP"}


def n(db, tabela):
    return db.execute(f"SELECT count(*) FROM raw_teste.{tabela}").fetchone()[0]


def test_dados_ficam_gravados_de_verdade_e_visiveis_para_outra_conexao(db):
    """Regressão: uma transação que não dá COMMIT parece funcionar, mas some quando a conexão fecha."""
    coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], [[vendedor(1), vendedor(2)]])
    with coletar.abrir_conexao() as outra:
        assert outra.execute("SELECT count(*) FROM raw_teste.vendedores").fetchone()[0] == 2


def test_tabela_temporaria_nao_sobra_entre_cargas_na_mesma_conexao(db):
    for _ in range(2):  # a coleta real carrega várias tabelas seguidas na mesma conexão
        coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], [[vendedor(1)]])
        coletar.carregar(db, "raw_teste", "clientes", ["customer_id"], [[{
            "customer_id": "c1", "customer_unique_id": "u1", "customer_zip_code_prefix": "00123",
            "customer_city": "x", "customer_state": "SP"}]])


def test_primeira_carga_grava_tudo(db):
    r = coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], [[vendedor(1), vendedor(2)], [vendedor(3)]])
    assert r == {"lidas": 3, "novas": 3, "atualizadas": 0, "iguais": 0}
    assert n(db, "vendedores") == 3


def test_rodar_duas_vezes_nao_duplica_nem_mexe_nas_linhas(db):
    lotes = lambda: [[vendedor(1), vendedor(2)], [vendedor(3)]]
    coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], lotes())
    antes = db.execute("SELECT raw_id, coletado_em FROM raw_teste.vendedores ORDER BY seller_id").fetchall()
    r = coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], lotes())
    depois = db.execute("SELECT raw_id, coletado_em FROM raw_teste.vendedores ORDER BY seller_id").fetchall()
    assert r == {"lidas": 3, "novas": 0, "atualizadas": 0, "iguais": 3}
    assert n(db, "vendedores") == 3
    assert antes == depois  # nem o raw_id nem o coletado_em mudaram


def test_linha_que_mudou_e_atualizada_e_as_outras_ficam_como_estao(db):
    coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], [[vendedor(1), vendedor(2)]])
    antes = db.execute("SELECT coletado_em FROM raw_teste.vendedores WHERE seller_id = 's2'").fetchone()[0]
    r = coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], [[vendedor(1, "campinas"), vendedor(2), vendedor(4)]])
    assert (r["novas"], r["atualizadas"], r["iguais"]) == (1, 1, 1)
    assert db.execute("SELECT seller_city FROM raw_teste.vendedores WHERE seller_id = 's1'").fetchone()[0] == "campinas"
    assert db.execute("SELECT coletado_em FROM raw_teste.vendedores WHERE seller_id = 's2'").fetchone()[0] == antes
    assert n(db, "vendedores") == 3


def test_chave_composta_nao_duplica(db):
    item = lambda o, i, preco="10.00": {"order_id": o, "order_item_id": i, "product_id": "p", "seller_id": "s",
                                        "shipping_limit_date": "2017-01-01 00:00:00", "price": preco, "freight_value": "1.00"}
    lote = [item("a", "1"), item("a", "2"), item("b", "1")]
    coletar.carregar(db, "raw_teste", "itens", ["order_id", "order_item_id"], [lote])
    r = coletar.carregar(db, "raw_teste", "itens", ["order_id", "order_item_id"], [lote + [item("c", "1")]])
    assert (r["novas"], r["iguais"]) == (1, 3) and n(db, "itens") == 4


def test_vazio_continua_vazio_no_banco(db):
    linha = {"customer_id": "c1", "customer_unique_id": "u1", "customer_zip_code_prefix": "00123",
             "customer_city": None, "customer_state": "SP"}
    coletar.carregar(db, "raw_teste", "clientes", ["customer_id"], [[linha]])
    cep, cidade = db.execute("SELECT customer_zip_code_prefix, customer_city FROM raw_teste.clientes").fetchone()
    assert cep == "00123" and cidade is None


def test_geolocalizacao_sem_chave_apaga_e_recarrega(db):
    geo = lambda cep, i: {"geolocation_zip_code_prefix": cep, "geolocation_lat": str(i), "geolocation_lng": "-46.6",
                          "geolocation_city": "x", "geolocation_state": "SP"}
    coletar.carregar(db, "raw_teste", "geolocalizacao", None, [[geo("01037", 1), geo("01037", 2), geo("00500", 3)]])
    r = coletar.carregar(db, "raw_teste", "geolocalizacao", None, [[geo("01037", 1), geo("00500", 3)]])
    assert r["novas"] == 2 and n(db, "geolocalizacao") == 2


def test_coluna_diferente_da_api_falha_e_desfaz_tudo(db):
    errada = {"seller_id": "s1", "outra_coisa": "x"}
    with pytest.raises(RuntimeError, match="Colunas da API diferem"):
        coletar.carregar(db, "raw_teste", "vendedores", ["seller_id"], [[vendedor(1)], [errada]])
    assert n(db, "vendedores") == 0  # nem a primeira página ficou gravada


def test_controle_registra_sucesso_e_erro(db):
    lotes = [_pagina(2, [vendedor(1), vendedor(2)])]
    sessao = SessaoFalsa(lotes)
    coletar.coletar_tabela(db, db, sessao, "http://x", "raw_teste", "vendedores", 100, None, None)
    status, linhas, msg = db.execute("SELECT status, linhas, mensagem FROM raw_teste.controle_coleta").fetchone()
    assert (status, linhas) == ("ok", 2) and "novas=2" in msg

    ruim = SessaoFalsa([_pagina(1, [{"seller_id": "s9", "errada": "x"}])])
    with pytest.raises(RuntimeError):
        coletar.coletar_tabela(db, db, ruim, "http://x", "raw_teste", "vendedores", 100, None, None)
    status, = db.execute("SELECT status FROM raw_teste.controle_coleta ORDER BY id DESC LIMIT 1").fetchone()
    assert status == "erro"
