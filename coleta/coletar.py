"""Coleta: lê a API Olist, página por página, e grava no schema `raw` do Postgres.

A carga é idempotente (rodar de novo não duplica):
  1. as linhas de cada tabela vão por COPY para uma tabela temporária;
  2. um INSERT ... ON CONFLICT DO UPDATE grava pela chave natural, e só atualiza
     a linha se o `row_hash` mudou;
  3. a geolocalização não tem chave: a tabela é apagada e recarregada;
  4. cada execução é registrada em `controle_coleta` (tabela, dia, linhas e status).

Configuração por variáveis de ambiente (as de conexão são as padrão do libpq):
  PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD   conexão com o Postgres
  API_URL                                          endereço da API (padrão http://api:8000)
  COLETA_TABELAS, COLETA_DATA_INICIO, COLETA_DATA_FIM, COLETA_TAMANHO   equivalem às opções
"""
import argparse
import hashlib
import json
import logging
import os
import sys
import time
from datetime import date

import psycopg
import requests
from psycopg import sql

log = logging.getLogger("coleta")

# tabela raw -> (endpoint da API, chave natural, aceita filtro de data).
# A ordem é a da coleta; a geolocalização, por ser a maior, fica por último.
TABELAS = {
    "categorias": ("categorias", ["product_category_name"], False),
    "clientes": ("clientes", ["customer_id"], False),
    "vendedores": ("vendedores", ["seller_id"], False),
    "produtos": ("produtos", ["product_id"], False),
    "pedidos": ("pedidos", ["order_id"], True),
    "itens": ("itens", ["order_id", "order_item_id"], True),
    "pagamentos": ("pagamentos", ["order_id", "payment_sequential"], True),
    "avaliacoes": ("avaliacoes", ["review_id", "order_id"], True),
    "geolocalizacao": ("geolocalizacao", None, False),  # sem chave: apaga e recarrega
}
COLUNAS_DE_CONTROLE = {"raw_id", "row_hash", "coletado_em"}
TENTATIVAS = 5


def row_hash(valores: list) -> str:
    """Impressão digital da linha. Distingue vazio (None) de texto vazio ('')."""
    return hashlib.sha256(json.dumps(valores, ensure_ascii=False).encode("utf-8")).hexdigest()


def obter(sessao, url: str, params: dict) -> dict:
    """GET com repetição (espera 1, 2, 4, 8 s) para erros de rede e respostas 5xx."""
    for tentativa in range(1, TENTATIVAS + 1):
        try:
            r = sessao.get(url, params=params, timeout=60)
            if r.status_code < 500:
                r.raise_for_status()
                return r.json()
            erro = f"HTTP {r.status_code}"
        except requests.HTTPError:
            raise  # 4xx não adianta repetir
        except requests.RequestException as e:
            erro = str(e)
        if tentativa == TENTATIVAS:
            raise RuntimeError(f"{url} falhou após {TENTATIVAS} tentativas: {erro}")
        espera = 2 ** (tentativa - 1)
        log.warning("%s (%s). Nova tentativa em %ss (%s/%s)", url, erro, espera, tentativa, TENTATIVAS)
        time.sleep(espera)


def aguardar_api(sessao, base: str, limite_s: int = 180) -> None:
    fim = time.time() + limite_s
    while True:
        try:
            if sessao.get(f"{base}/saude", timeout=5).ok:
                return
        except requests.RequestException:
            pass
        if time.time() > fim:
            raise RuntimeError(f"A API não respondeu em {limite_s}s: {base}")
        time.sleep(3)


def paginas(sessao, base: str, endpoint: str, tamanho: int, params: dict):
    """Percorre todas as páginas de um endpoint e devolve a lista de linhas de cada uma."""
    pagina = 1
    while True:
        corpo = obter(sessao, f"{base}/{endpoint}", {**params, "pagina": pagina, "tamanho": tamanho})
        if corpo["dados"]:
            yield corpo["dados"]
        if pagina * tamanho >= corpo["total"]:
            return
        pagina += 1


def abrir_conexao() -> psycopg.Connection:
    """Conexão com o Postgres (variáveis PG*). Usa autocommit: cada `with conn.transaction()` vira uma
    transação de verdade, com COMMIT ao sair. Sem isso, uma consulta anterior abre uma transação
    implícita e o `transaction()` vira só um ponto de salvamento: nada é gravado até o fim da conexão."""
    return psycopg.connect(autocommit=True)


def colunas_da_tabela(conn, schema: str, tabela: str) -> list[str]:
    linhas = conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = %s AND table_name = %s "
        "ORDER BY ordinal_position", (schema, tabela)).fetchall()
    colunas = [c for (c,) in linhas if c not in COLUNAS_DE_CONTROLE]
    if not colunas:
        raise RuntimeError(f"Tabela {schema}.{tabela} não encontrada (os scripts de sql/ já rodaram?)")
    return colunas


def _consulta_upsert(schema, tabela, colunas, chave):
    ident = sql.Identifier
    cols = sql.SQL(", ").join(map(ident, colunas))
    pk = sql.SQL(", ").join(map(ident, chave))
    nao_chave = [c for c in colunas if c not in chave]
    sets = sql.SQL("").join(sql.SQL("{c} = EXCLUDED.{c}, ").format(c=ident(c)) for c in nao_chave)
    return sql.SQL(
        "WITH up AS ("
        " INSERT INTO {t} AS t ({cols}, row_hash)"
        " SELECT DISTINCT ON ({pk}) {cols}, row_hash FROM _stg ORDER BY {pk}"
        " ON CONFLICT ({pk}) DO UPDATE SET {sets}row_hash = EXCLUDED.row_hash, coletado_em = NOW()"
        " WHERE t.row_hash IS DISTINCT FROM EXCLUDED.row_hash"
        " RETURNING (xmax = 0) AS inserida)"
        " SELECT count(*) FILTER (WHERE inserida), count(*) FILTER (WHERE NOT inserida) FROM up"
    ).format(t=sql.Identifier(schema, tabela), cols=cols, pk=pk, sets=sets)


def carregar(conn, schema: str, tabela: str, chave, lotes) -> dict:
    """Grava todas as linhas (uma transação por tabela). Devolve as contagens."""
    colunas = colunas_da_tabela(conn, schema, tabela)
    lidas = npaginas = 0
    with conn.transaction():
        conn.execute(sql.SQL("CREATE TEMP TABLE _stg ({}, row_hash TEXT) ON COMMIT DROP").format(
            sql.SQL(", ").join(sql.SQL("{} TEXT").format(sql.Identifier(c)) for c in colunas)))
        destino = sql.SQL("COPY _stg ({}, row_hash) FROM STDIN").format(
            sql.SQL(", ").join(map(sql.Identifier, colunas)))
        with conn.cursor() as cur, cur.copy(destino) as copia:
            for lote in lotes:
                for linha in lote:
                    if set(linha) != set(colunas):
                        raise RuntimeError(f"Colunas da API diferem de {schema}.{tabela}: "
                                           f"API={sorted(linha)} banco={sorted(colunas)}")
                    valores = [linha[c] for c in colunas]
                    copia.write_row(valores + [row_hash(valores)])
                lidas += len(lote)
                npaginas += 1
                if npaginas % 100 == 0:
                    log.info("  %s: %s linhas lidas...", tabela, f"{lidas:,}")
        if chave is None:
            conn.execute(sql.SQL("TRUNCATE {} RESTART IDENTITY").format(sql.Identifier(schema, tabela)))
            cols = sql.SQL(", ").join(map(sql.Identifier, colunas))
            cur = conn.execute(sql.SQL("INSERT INTO {t} ({c}, row_hash) SELECT {c}, row_hash FROM _stg").format(
                t=sql.Identifier(schema, tabela), c=cols))
            novas, atualizadas = cur.rowcount, 0
        else:
            novas, atualizadas = conn.execute(_consulta_upsert(schema, tabela, colunas, chave)).fetchone()
    return {"lidas": lidas, "novas": novas, "atualizadas": atualizadas, "iguais": lidas - novas - atualizadas}


def coletar_tabela(ctl, conn, sessao, base, schema, tabela, tamanho, inicio, fim):
    endpoint, chave, filtra_data = TABELAS[tabela]
    params = {}
    if filtra_data:
        if inicio:
            params["data_inicio"] = inicio.isoformat()
        if fim:
            params["data_fim"] = fim.isoformat()
    dia = inicio if (inicio and inicio == fim and filtra_data) else None
    id_exec = ctl.execute(
        "INSERT INTO controle_coleta (tabela, data_coletada, status) VALUES (%s, %s, 'em_andamento') RETURNING id",
        (tabela, dia)).fetchone()[0]
    t0 = time.time()
    try:
        r = carregar(conn, schema, tabela, chave, paginas(sessao, base, endpoint, tamanho, params))
    except Exception as e:
        ctl.execute("UPDATE controle_coleta SET status = 'erro', mensagem = %s, finalizado_em = NOW() WHERE id = %s",
                    (str(e)[:1000], id_exec))
        raise
    msg = f"novas={r['novas']} atualizadas={r['atualizadas']} iguais={r['iguais']}"
    if params:
        msg += f" periodo={params.get('data_inicio', '')}..{params.get('data_fim', '')}"
    ctl.execute("UPDATE controle_coleta SET status = 'ok', linhas = %s, mensagem = %s, finalizado_em = NOW() WHERE id = %s",
                (r["lidas"], msg, id_exec))
    log.info("%-15s %s linhas | %s | %.1fs", tabela, f"{r['lidas']:,}", msg, time.time() - t0)
    return r


def _data(texto: str) -> date | None:
    return date.fromisoformat(texto) if texto else None


def main(argv=None) -> int:
    env = os.environ.get
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--tabelas", default=env("COLETA_TABELAS", ""), help="lista separada por vírgula (padrão: todas)")
    p.add_argument("--data-inicio", default=env("COLETA_DATA_INICIO", ""), help="AAAA-MM-DD (pedidos, itens, pagamentos, avaliações)")
    p.add_argument("--data-fim", default=env("COLETA_DATA_FIM", ""), help="AAAA-MM-DD")
    p.add_argument("--tamanho", type=int, default=int(env("COLETA_TAMANHO") or 1000), help="linhas por página (máx. 5000)")
    p.add_argument("--api-url", default=env("API_URL", "http://api:8000"))
    p.add_argument("--schema", default="raw")
    args = p.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")
    nomes = [t.strip() for t in args.tabelas.split(",") if t.strip()] or list(TABELAS)
    desconhecidas = [t for t in nomes if t not in TABELAS]
    if desconhecidas:
        p.error(f"tabelas desconhecidas: {desconhecidas}. Opções: {list(TABELAS)}")
    inicio, fim = _data(args.data_inicio), _data(args.data_fim)
    if inicio and fim and inicio > fim:
        p.error("data-inicio não pode ser maior que data-fim")

    sessao = requests.Session()
    base = args.api_url.rstrip("/")
    log.info("Coletando %s da API %s", ", ".join(nomes), base)
    aguardar_api(sessao, base)
    # Duas conexões: uma para os dados (transação por tabela) e outra para o controle (grava na hora,
    # para o erro ficar registrado mesmo que a transação dos dados seja desfeita).
    with abrir_conexao() as ctl, abrir_conexao() as conn:
        for tabela in nomes:
            coletar_tabela(ctl, conn, sessao, base, args.schema, tabela, args.tamanho, inicio, fim)
    log.info("Coleta concluída.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        log.error("Coleta falhou: %s", e)
        sys.exit(1)
