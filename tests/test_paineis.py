"""Testes dos painéis do Metabase (bi/paineis.py): estrutura, coerência com o Helm e SQL contra a Gold.

Os testes "com Postgres" rodam o SQL de cada pergunta no schema gold do cluster e são pulados sem PGPASSWORD
(e sem o port-forward do kind: o Postgres do cluster fica em 127.0.0.1:5432).
"""
import json
import os
import re
from pathlib import Path

import pytest
import yaml

import paineis

RAIZ = Path(__file__).resolve().parent.parent
GRADE = 24


def itens_das_abas():
    return [(aba["nome"], *item) for aba in paineis.ABAS for item in aba["itens"]]


def test_nomes_das_perguntas_sao_unicos_porque_o_script_atualiza_pelo_nome():
    nomes = [c["nome"] for c in paineis.CARTOES.values()]
    assert len(nomes) == len(set(nomes))


def test_todo_cartao_aparece_em_exatamente_uma_aba():
    usados = [item[1] for item in itens_das_abas()]
    assert sorted(usados) == sorted(paineis.CARTOES)


def test_as_5_abas_do_planejamento():
    assert [a["nome"] for a in paineis.ABAS] == ["Vendas", "Logística", "Clientes", "Pagamentos", "Vendedores"]


def test_posicoes_cabem_na_grade_e_nao_se_sobrepoem():
    for aba in paineis.ABAS:
        ocupado = set()
        for chave, col, linha, largura, altura in aba["itens"]:
            assert col >= 0 and col + largura <= GRADE, f"{aba['nome']}/{chave}: passa da grade de {GRADE} colunas"
            celulas = {(c, r) for c in range(col, col + largura) for r in range(linha, linha + altura)}
            assert not (celulas & ocupado), f"{aba['nome']}/{chave}: sobrepõe outro gráfico"
            ocupado |= celulas


def test_perguntas_so_leem_o_schema_gold_e_so_fazem_select():
    for chave, c in paineis.CARTOES.items():
        sql = c["sql"].lstrip().upper()
        assert sql.startswith("SELECT"), chave
        assert not re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|TRUNCATE|CREATE|GRANT)\b", sql), chave
        tabelas = re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", c["sql"], flags=re.I)
        assert tabelas and all(t.startswith(f"{paineis.SCHEMA}.") for t in tabelas), f"{chave}: {tabelas}"


def test_colunas_dos_graficos_existem_no_sql():
    """Toda coluna citada em graph.dimensions / graph.metrics / map.* tem de ser um apelido ou coluna do SELECT."""
    for chave, c in paineis.CARTOES.items():
        s = c["settings"]
        citadas = list(s.get("graph.dimensions", [])) + list(s.get("graph.metrics", []))
        citadas += [s[k] for k in ("map.dimension", "map.metric") if k in s]
        for coluna in citadas:
            assert coluna in c["sql"], f"{chave}: a coluna '{coluna}' não aparece no SQL"


def test_cartoes_de_mapa_apontam_para_o_mapa_cadastrado():
    mapas = [c for c in paineis.CARTOES.values() if c["display"] == "map"]
    assert mapas and all(c["settings"]["map.region"] == paineis.MAPA["chave"] for c in mapas)


def test_mapa_do_helm_e_o_mesmo_de_paineis_py():
    """O mapa é cadastrado no Helm (a API do Metabase recusa URLs internas): os dois lugares têm de concordar."""
    values = yaml.safe_load((RAIZ / "helm/metabase-values.yaml").read_text(encoding="utf-8"))
    env = {e["name"]: e["value"] for e in values["extraEnv"]}
    cadastrado = json.loads(env["MB_CUSTOM_GEOJSON"])[paineis.MAPA["chave"]]
    m = paineis.MAPA
    assert cadastrado == {"name": m["nome"], "url": m["url"], "region_key": m["region_key"], "region_name": m["region_name"]}


def test_arquivo_do_mapa_tem_os_27_estados_com_sigla_e_nome():
    dados = json.loads((RAIZ / "api/mapas/brasil-estados.geojson").read_text(encoding="utf-8"))
    siglas = [f["properties"][paineis.MAPA["region_key"]] for f in dados["features"]]
    assert len(siglas) == len(set(siglas)) == 27
    assert all(f["properties"][paineis.MAPA["region_name"]] for f in dados["features"])


def test_senha_de_leitura_nao_e_a_do_postgres_e_so_le_o_gold():
    sql = (RAIZ / "k8s/base/metabase/db.yaml").read_text(encoding="utf-8")
    assert "GRANT SELECT ON ALL TABLES IN SCHEMA gold TO bi_leitor" in sql
    assert not re.search(r"GRANT\s+(ALL|INSERT|UPDATE|DELETE|TRUNCATE)[^;]*bi_leitor", sql, flags=re.I)


# --- Com Postgres ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def conexao():
    if not os.environ.get("PGPASSWORD"):
        pytest.skip("com Postgres: PGPASSWORD não definida")
    import psycopg
    try:
        con = psycopg.connect(host=os.environ.get("PGHOST", "127.0.0.1"), port=os.environ.get("PGPORT", "5432"),
                              dbname="olist", user="postgres", password=os.environ["PGPASSWORD"], connect_timeout=5)
    except psycopg.OperationalError as e:
        pytest.skip(f"com Postgres: sem conexão ({e})")
    yield con
    con.close()


@pytest.mark.parametrize("chave", sorted(paineis.CARTOES))
def test_com_postgres_o_sql_de_cada_pergunta_roda_e_devolve_as_colunas_do_grafico(conexao, chave):
    c = paineis.CARTOES[chave]
    with conexao.cursor() as cur:
        cur.execute(f"SELECT * FROM ({c['sql'].rstrip(';')}) t")
        colunas = [d.name for d in cur.description]
        linhas = cur.fetchall()
    conexao.rollback()
    assert linhas, f"{chave}: a pergunta não devolveu nenhuma linha (a Gold foi carregada?)"
    s = c["settings"]
    citadas = list(s.get("graph.dimensions", [])) + list(s.get("graph.metrics", [])) + [s[k] for k in ("map.dimension", "map.metric") if k in s]
    assert set(citadas) <= set(colunas), f"{chave}: colunas {colunas}, gráfico usa {citadas}"


def test_com_postgres_siglas_do_faturamento_por_estado_existem_no_mapa(conexao):
    dados = json.loads((RAIZ / "api/mapas/brasil-estados.geojson").read_text(encoding="utf-8"))
    no_mapa = {f["properties"]["sigla"] for f in dados["features"]}
    with conexao.cursor() as cur:
        cur.execute(f"SELECT estado FROM ({paineis.CARTOES['faturamento_estado']['sql']}) t")
        estados = {r[0] for r in cur.fetchall()}
    conexao.rollback()
    assert estados <= no_mapa, f"estados sem contorno no mapa: {estados - no_mapa}"
