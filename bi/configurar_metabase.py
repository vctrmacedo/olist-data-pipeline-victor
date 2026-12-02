"""Configura o Metabase pela API: administrador, conexão com a Gold, mapa dos estados, perguntas e painel.

Pode ser repetido: tudo é procurado pelo nome e atualizado (nada é duplicado). Usa só a biblioteca padrão.

Variáveis de ambiente:
  METABASE_URL        endereço do Metabase                       (padrão http://metabase:3000)
  ADMIN_EMAIL         e-mail do administrador                    (padrão admin@olist.local)
  ADMIN_SENHA         senha do administrador                     (obrigatória)
  BI_SENHA            senha do usuário bi_leitor do Postgres     (obrigatória)
  PGHOST, PGPORT, PGDATABASE   onde está a Gold                  (padrão postgres, 5432, olist)
"""
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

import paineis

URL = os.environ.get("METABASE_URL", "http://metabase:3000").rstrip("/")
EMAIL = os.environ.get("ADMIN_EMAIL", "admin@olist.local")
USUARIO_BI = "bi_leitor"


class Metabase:
    """Cliente mínimo da API do Metabase."""

    def __init__(self, url):
        self.url, self.sessao = url, None

    def chamar(self, metodo, caminho, corpo=None, tentativas=1):
        dados = json.dumps(corpo).encode() if corpo is not None else None
        cabecalhos = {"Content-Type": "application/json"}
        if self.sessao:
            cabecalhos["X-Metabase-Session"] = self.sessao
        for n in range(1, tentativas + 1):
            req = urllib.request.Request(f"{self.url}{caminho}", data=dados, headers=cabecalhos, method=metodo)
            try:
                with urllib.request.urlopen(req, timeout=120) as r:
                    texto = r.read().decode()
                    return json.loads(texto) if texto else None
            except urllib.error.HTTPError as e:
                detalhe = e.read().decode(errors="replace")[:600]
                if n == tentativas or e.code < 500:
                    raise RuntimeError(f"{metodo} {caminho} -> HTTP {e.code}: {detalhe}") from None
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                if n == tentativas:
                    raise
            time.sleep(3)

    get = lambda self, c, **kw: self.chamar("GET", c, **kw)
    post = lambda self, c, corpo=None, **kw: self.chamar("POST", c, corpo, **kw)
    put = lambda self, c, corpo=None, **kw: self.chamar("PUT", c, corpo, **kw)


def passo(texto):
    print(f"==> {texto}", flush=True)


def esperar_no_ar(mb, limite=600):
    passo(f"Aguardando o Metabase em {URL}")
    inicio = time.time()
    while time.time() - inicio < limite:
        try:
            if mb.get("/api/health").get("status") == "ok":
                return
        except Exception:
            pass
        time.sleep(5)
    raise RuntimeError("O Metabase não ficou pronto a tempo.")


def entrar(mb, senha):
    """Primeira vez: cria o administrador (setup). Depois: só faz login."""
    props = mb.get("/api/session/properties")
    token = props.get("setup-token")
    if token:
        passo("Primeiro acesso: criando o administrador")
        mb.post("/api/setup", {
            "token": token,
            "user": {"first_name": "Admin", "last_name": "Olist", "email": EMAIL, "password": senha},
            "prefs": {"site_name": "Olist", "site_locale": "pt_BR", "allow_tracking": False},
        })
    passo("Login")
    mb.sessao = mb.post("/api/session", {"username": EMAIL, "password": senha})["id"]


def garantir_banco(mb, senha_bi):
    """Cria (ou atualiza) a conexão com a Gold, usando o usuário de leitura, e espera a sincronização."""
    detalhes = {
        "host": os.environ.get("PGHOST", "postgres"), "port": int(os.environ.get("PGPORT", "5432")),
        "dbname": os.environ.get("PGDATABASE", "olist"), "user": USUARIO_BI, "password": senha_bi, "ssl": False,
        "schema-filters-type": "inclusion", "schema-filters-patterns": paineis.SCHEMA, "tunnel-enabled": False,
    }
    corpo = {"name": paineis.NOME_BANCO, "engine": "postgres", "details": detalhes, "is_full_sync": True,
             "auto_run_queries": True}
    existente = next((d for d in mb.get("/api/database")["data"] if d["name"] == paineis.NOME_BANCO), None)
    if existente:
        passo(f"Atualizando a conexão '{paineis.NOME_BANCO}'")
        mb.put(f"/api/database/{existente['id']}", corpo)
        banco_id = existente["id"]
    else:
        passo(f"Criando a conexão '{paineis.NOME_BANCO}' (Postgres, schema {paineis.SCHEMA}, somente leitura)")
        banco_id = mb.post("/api/database", corpo)["id"]
    mb.post(f"/api/database/{banco_id}/sync_schema")
    usadas = {t for c in paineis.CARTOES.values() for t in re.findall(rf"{paineis.SCHEMA}\.(\w+)", c["sql"])}
    for _ in range(60):
        tabelas = mb.get(f"/api/database/{banco_id}/metadata")["tables"]
        if usadas <= {t["name"] for t in tabelas}:
            break
        time.sleep(3)
    else:
        raise RuntimeError("O Metabase não terminou de sincronizar as tabelas da Gold.")
    print(f"    {len(tabelas)} tabelas visíveis: {', '.join(sorted(t['name'] for t in tabelas))}", flush=True)
    return banco_id


def conferir_mapa(mb):
    """O mapa é configurado no Helm (MB_CUSTOM_GEOJSON). Aqui só se confere que o Metabase consegue baixá-lo."""
    m = paineis.MAPA
    passo(f"Conferindo o mapa '{m['nome']}'")
    geojson = mb.get(f"/api/geojson/{m['chave']}", tentativas=5)
    siglas = {f["properties"][m["region_key"]] for f in geojson["features"]}
    if len(siglas) != 27:
        raise RuntimeError(f"O mapa deveria ter 27 estados, mas tem {len(siglas)}.")
    print(f"    {len(siglas)} estados, com a propriedade '{m['region_key']}'", flush=True)


def garantir_colecao(mb):
    for c in mb.get("/api/collection"):
        if c.get("name") == paineis.NOME_COLECAO and not c.get("archived") and c.get("personal_owner_id") is None:
            return c["id"]
    return mb.post("/api/collection", {"name": paineis.NOME_COLECAO})["id"]


def garantir_cartoes(mb, banco_id, colecao_id):
    """Cria ou atualiza cada pergunta (pelo nome). Devolve {chave: id}."""
    passo(f"Perguntas ({len(paineis.CARTOES)})")
    existentes = {c["name"]: c["id"] for c in mb.get(f"/api/collection/{colecao_id}/items?models=card")["data"]}
    ids = {}
    for chave, c in paineis.CARTOES.items():
        corpo = {"name": c["nome"], "type": "question", "display": c["display"], "collection_id": colecao_id,
                 "dataset_query": {"type": "native", "database": banco_id, "native": {"query": c["sql"]}},
                 "visualization_settings": c["settings"]}
        if c["nome"] in existentes:
            ids[chave] = mb.put(f"/api/card/{existentes[c['nome']]}", corpo)["id"]
        else:
            ids[chave] = mb.post("/api/card", corpo)["id"]
    return ids


def garantir_painel(mb, colecao_id, ids):
    """Cria ou atualiza o painel, com as abas e a posição de cada gráfico."""
    passo(f"Painel '{paineis.NOME_PAINEL}' ({len(paineis.ABAS)} abas)")
    itens = mb.get(f"/api/collection/{colecao_id}/items?models=dashboard")["data"]
    painel_id = next((d["id"] for d in itens if d["name"] == paineis.NOME_PAINEL), None)
    if painel_id is None:
        painel_id = mb.post("/api/dashboard", {"name": paineis.NOME_PAINEL, "collection_id": colecao_id,
                                               "description": "Gold do pipeline Olist (Spark, MinIO e Postgres)."})["id"]
    abas, cartoes = [], []
    for i, aba in enumerate(paineis.ABAS, start=1):
        abas.append({"id": -i, "name": aba["nome"]})
        for chave, col, linha, largura, altura in aba["itens"]:
            cartoes.append({"id": -(len(cartoes) + 1), "card_id": ids[chave], "dashboard_tab_id": -i,
                            "col": col, "row": linha, "size_x": largura, "size_y": altura,
                            "visualization_settings": {}, "parameter_mappings": []})
    mb.put(f"/api/dashboard/{painel_id}", {"tabs": abas, "dashcards": cartoes})
    return painel_id


def main() -> int:
    senha, senha_bi = os.environ["ADMIN_SENHA"], os.environ["BI_SENHA"]
    mb = Metabase(URL)
    esperar_no_ar(mb)
    entrar(mb, senha)
    banco_id = garantir_banco(mb, senha_bi)
    conferir_mapa(mb)
    colecao_id = garantir_colecao(mb)
    ids = garantir_cartoes(mb, banco_id, colecao_id)
    painel_id = garantir_painel(mb, colecao_id, ids)
    print(f"\nMetabase pronto: painel em {URL}/dashboard/{painel_id}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
