"""API Olist: entrega os CSVs da Olist como um sistema de vendas entregaria.

- Os CSVs são lidos uma única vez, quando a API sobe, e ficam na memória.
- Todas as colunas são texto (`dtype=str`), para não perder o zero à esquerda do CEP.
  Vazios viram `null` no JSON.
- Os dados são ordenados pela chave natural, para a paginação ser estável.
- `data_inicio` e `data_fim` filtram pela data de compra do pedido (inclusive nas duas pontas).
  Em itens, pagamentos e avaliações, usa-se a data de compra do pedido a que pertencem.
"""
import os
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path

import pandas as pd
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse

TAMANHO_PADRAO = 1000
TAMANHO_MAXIMO = 5000

ARQUIVOS = {
    "pedidos": "olist_orders_dataset.csv",
    "itens": "olist_order_items_dataset.csv",
    "pagamentos": "olist_order_payments_dataset.csv",
    "avaliacoes": "olist_order_reviews_dataset.csv",
    "clientes": "olist_customers_dataset.csv",
    "vendedores": "olist_sellers_dataset.csv",
    "produtos": "olist_products_dataset.csv",
    "categorias": "product_category_name_translation.csv",
    "geolocalizacao": "olist_geolocation_dataset.csv",
}

# Colunas de ordenação (chave natural). A geolocalização não tem chave: ordena pelo CEP e,
# no empate, mantém a ordem do arquivo (ordenação estável).
ORDEM = {
    "pedidos": ["order_id"],
    "itens": ["order_id", "order_item_id"],
    "pagamentos": ["order_id", "payment_sequential"],
    "avaliacoes": ["review_id", "order_id"],
    "clientes": ["customer_id"],
    "vendedores": ["seller_id"],
    "produtos": ["product_id"],
    "categorias": ["product_category_name"],
    "geolocalizacao": ["geolocation_zip_code_prefix"],
}
# Estas colunas são texto, mas ordenam como número ("2" antes de "10").
ORDEM_NUMERICA = {"order_item_id", "payment_sequential"}

# Tabelas que aceitam filtro de data (pela data de compra do pedido).
COM_DATA = {"pedidos", "itens", "pagamentos", "avaliacoes"}


class Tabela:
    """Uma tabela em memória, já ordenada, com a data de compra de cada linha (se houver)."""

    def __init__(self, df: pd.DataFrame, datas: pd.Series | None):
        self.df = df
        self.datas = datas  # "AAAA-MM-DD" por linha, alinhada a df; None se a tabela não filtra por data


def _chave_ordenacao(coluna: pd.Series) -> pd.Series:
    return pd.to_numeric(coluna) if coluna.name in ORDEM_NUMERICA else coluna


def carregar_tabelas(pasta: Path) -> dict[str, Tabela]:
    if not pasta.is_dir():
        raise RuntimeError(f"Pasta de dados não encontrada: {pasta}")
    brutas = {}
    for nome, arquivo in ARQUIVOS.items():
        caminho = pasta / arquivo
        if not caminho.is_file():
            raise RuntimeError(f"Arquivo não encontrado: {caminho}")
        brutas[nome] = pd.read_csv(caminho, dtype=str, encoding="utf-8")

    tabelas = {}
    compra_por_pedido = brutas["pedidos"].set_index("order_id")["order_purchase_timestamp"].str[:10]
    for nome, df in brutas.items():
        df = df.sort_values(ORDEM[nome], key=_chave_ordenacao, kind="stable").reset_index(drop=True)
        datas = None
        if nome in COM_DATA:
            datas = df["order_id"].map(compra_por_pedido)
        tabelas[nome] = Tabela(df, datas)
    return tabelas


def _registros(df: pd.DataFrame) -> list[dict]:
    """Converte para lista de dicionários, com vazio como None (null no JSON)."""
    return df.astype(object).where(df.notna(), None).to_dict(orient="records")


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.tabelas = carregar_tabelas(Path(os.environ.get("DADOS_DIR", "/dados")))
    yield


app = FastAPI(
    title="API Olist",
    description="Simula o sistema de vendas de um e-commerce, entregando os dados da Olist em páginas.",
    version="1.0.0",
    lifespan=lifespan,
)


class Paginacao:
    def __init__(
        self,
        pagina: int = Query(1, ge=1, description="Número da página (começa em 1)"),
        tamanho: int = Query(TAMANHO_PADRAO, ge=1, le=TAMANHO_MAXIMO, description="Linhas por página"),
    ):
        self.pagina = pagina
        self.tamanho = tamanho


class Periodo:
    def __init__(
        self,
        data_inicio: date | None = Query(None, description="Data de compra inicial, inclusive (AAAA-MM-DD)"),
        data_fim: date | None = Query(None, description="Data de compra final, inclusive (AAAA-MM-DD)"),
    ):
        if data_inicio and data_fim and data_inicio > data_fim:
            raise HTTPException(status_code=422, detail="data_inicio não pode ser maior que data_fim")
        self.data_inicio = data_inicio
        self.data_fim = data_fim


def _responder(request: Request, nome: str, pag: Paginacao, periodo: Periodo | None = None) -> dict:
    tabela: Tabela = request.app.state.tabelas[nome]
    df = tabela.df
    if periodo and (periodo.data_inicio or periodo.data_fim):
        datas = tabela.datas
        mascara = datas.notna()
        if periodo.data_inicio:
            mascara &= datas >= periodo.data_inicio.isoformat()
        if periodo.data_fim:
            mascara &= datas <= periodo.data_fim.isoformat()
        df = df[mascara]
    inicio = (pag.pagina - 1) * pag.tamanho
    return {
        "pagina": pag.pagina,
        "tamanho": pag.tamanho,
        "total": len(df),
        "dados": _registros(df.iloc[inicio:inicio + pag.tamanho]),
    }


MAPA_ESTADOS = Path(__file__).parent / "mapas" / "brasil-estados.geojson"


@app.get("/mapas/brasil-estados.geojson", summary="Contorno dos estados do Brasil (GeoJSON, com a sigla de cada UF)",
         include_in_schema=False)
def mapa_estados():
    """O Metabase busca este mapa para desenhar o faturamento por estado (propriedade `sigla`)."""
    return FileResponse(MAPA_ESTADOS, media_type="application/geo+json")


@app.get("/saude", summary="Verifica se a API está pronta")
def saude(request: Request):
    tabelas = request.app.state.tabelas
    return {"status": "ok", "linhas": {nome: len(t.df) for nome, t in tabelas.items()}}


@app.get("/pedidos", summary="Pedidos")
def pedidos(request: Request, pag: Paginacao = Depends(), periodo: Periodo = Depends()):
    return _responder(request, "pedidos", pag, periodo)


@app.get("/itens", summary="Itens de pedido")
def itens(request: Request, pag: Paginacao = Depends(), periodo: Periodo = Depends()):
    return _responder(request, "itens", pag, periodo)


@app.get("/pagamentos", summary="Pagamentos")
def pagamentos(request: Request, pag: Paginacao = Depends(), periodo: Periodo = Depends()):
    return _responder(request, "pagamentos", pag, periodo)


@app.get("/avaliacoes", summary="Avaliações")
def avaliacoes(request: Request, pag: Paginacao = Depends(), periodo: Periodo = Depends()):
    return _responder(request, "avaliacoes", pag, periodo)


@app.get("/clientes", summary="Clientes")
def clientes(request: Request, pag: Paginacao = Depends()):
    return _responder(request, "clientes", pag)


@app.get("/vendedores", summary="Vendedores")
def vendedores(request: Request, pag: Paginacao = Depends()):
    return _responder(request, "vendedores", pag)


@app.get("/produtos", summary="Produtos")
def produtos(request: Request, pag: Paginacao = Depends()):
    return _responder(request, "produtos", pag)


@app.get("/geolocalizacao", summary="CEPs e coordenadas")
def geolocalizacao(request: Request, pag: Paginacao = Depends()):
    return _responder(request, "geolocalizacao", pag)


@app.get("/categorias", summary="Tradução das categorias (sem paginação: são poucas linhas)")
def categorias(request: Request):
    df = request.app.state.tabelas["categorias"].df
    return {"pagina": 1, "tamanho": len(df), "total": len(df), "dados": _registros(df)}
