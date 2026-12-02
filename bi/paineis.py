"""Definição dos painéis do Metabase: perguntas (SQL sobre o schema gold), abas e posição de cada gráfico.

É só dados: `configurar_metabase.py` lê este arquivo e cria tudo pela API do Metabase. Para mudar um gráfico,
edite aqui e rode de novo (as perguntas e o painel são atualizados pelo nome, sem duplicar).

Regras que os gráficos respeitam (PLANEJAMENTO.md, seções 4.7 e 4.8):
  - faturamento = só pedidos que não foram cancelados nem ficaram indisponíveis;
  - contagem de pedidos não soma entre categorias, vendedores nem formas de pagamento;
  - médias de prazo e de nota são ponderadas (soma ponderada / soma dos pesos), nunca média de médias.
"""

NOME_COLECAO = "Olist"
NOME_PAINEL = "Olist: visão geral"
NOME_BANCO = "Olist Gold"
SCHEMA = "gold"

# O cadastro do mapa está em helm/metabase-values.yaml (MB_CUSTOM_GEOJSON): a API do Metabase recusa URLs internas.
MAPA = {
    "chave": "brasil_estados",
    "nome": "Estados do Brasil",
    "url": "http://api:8000/mapas/brasil-estados.geojson",   # a API do projeto serve o arquivo
    "region_key": "sigla",
    "region_name": "nome",
}

REAIS = {"number_style": "currency", "currency": "BRL", "currency_style": "symbol"}
PERCENTUAL = {"suffix": " %", "decimals": 2}


def _moeda(*colunas):
    return {f'["name","{c}"]': REAIS for c in colunas}


def _cartao(nome, sql, display, settings=None, colunas_moeda=()):
    s = dict(settings or {})
    if colunas_moeda:
        s["column_settings"] = {**s.get("column_settings", {}), **_moeda(*colunas_moeda)}
    return {"nome": nome, "sql": sql.strip(), "display": display, "settings": s}


def _eixos(x, *y, **extra):
    return {"graph.dimensions": [x], "graph.metrics": list(y), **extra}


CARTOES = {
    # --- Vendas -------------------------------------------------------------------------------
    "faturamento_total": _cartao(
        "Faturamento total (com frete)",
        "SELECT SUM(faturamento_com_frete) AS faturamento FROM gold.vendas_mensal",
        "scalar", colunas_moeda=["faturamento"]),
    "pedidos_total": _cartao(
        "Pedidos",
        "SELECT SUM(pedidos) AS pedidos FROM gold.vendas_mensal",
        "scalar"),
    "ticket_medio": _cartao(
        "Ticket médio (com frete)",
        "SELECT ROUND(SUM(faturamento_com_frete) / NULLIF(SUM(pedidos), 0), 2) AS ticket_medio FROM gold.vendas_mensal",
        "scalar", colunas_moeda=["ticket_medio"]),
    "frete_total": _cartao(
        "Frete total",
        "SELECT SUM(frete_total) AS frete FROM gold.vendas_mensal",
        "scalar", colunas_moeda=["frete"]),
    "faturamento_mensal": _cartao(
        "Faturamento por mês",
        """SELECT mes, SUM(faturamento_sem_frete) AS "sem frete", SUM(faturamento_com_frete) AS "com frete"
           FROM gold.vendas_mensal GROUP BY mes ORDER BY mes""",
        "line", _eixos("mes", "sem frete", "com frete"), colunas_moeda=["sem frete", "com frete"]),
    "black_friday": _cartao(
        "Faturamento por dia na Black Friday (24/11/2017)",
        """SELECT data, faturamento_com_frete AS faturamento, pedidos
           FROM gold.vendas_diaria WHERE data BETWEEN '2017-11-10' AND '2017-12-08' ORDER BY data""",
        "line", _eixos("data", "faturamento"), colunas_moeda=["faturamento"]),
    "top_categorias": _cartao(
        "Top 10 categorias (faturamento sem frete)",
        """SELECT categoria_en AS categoria, SUM(faturamento_sem_frete) AS faturamento
           FROM gold.vendas_categoria WHERE categoria <> 'sem_categoria'
           GROUP BY categoria_en ORDER BY faturamento DESC LIMIT 10""",
        "bar", _eixos("categoria", "faturamento"), colunas_moeda=["faturamento"]),
    "faturamento_estado": _cartao(
        "Faturamento por estado do cliente",
        """SELECT estado, SUM(faturamento_com_frete) AS faturamento
           FROM gold.vendas_mensal GROUP BY estado ORDER BY faturamento DESC""",
        "map", {"map.type": "region", "map.region": MAPA["chave"], "map.dimension": "estado", "map.metric": "faturamento"},
        colunas_moeda=["faturamento"]),
    "perdas_motivo": _cartao(
        "Receita perdida por motivo",
        """SELECT motivo, SUM(valor_perdido) AS valor, SUM(pedidos) AS pedidos
           FROM gold.perdas GROUP BY motivo ORDER BY valor DESC""",
        "bar", _eixos("motivo", "valor"), colunas_moeda=["valor"]),
    # --- Logística ----------------------------------------------------------------------------
    "prazo_estado": _cartao(
        "Prazo real x prometido por estado (dias)",
        """SELECT estado,
                  ROUND((SUM(dias_entrega_medio * pedidos_entregues) / SUM(pedidos_entregues))::numeric, 1) AS "prazo real",
                  ROUND((SUM(dias_prometidos_medio * pedidos_entregues) / SUM(pedidos_entregues))::numeric, 1) AS "prazo prometido"
           FROM gold.logistica_estado GROUP BY estado ORDER BY "prazo real" DESC""",
        "bar", _eixos("estado", "prazo real", "prazo prometido")),
    "atraso_mensal": _cartao(
        "% de pedidos entregues com atraso, por mês",
        """SELECT mes, ROUND(SUM(pedidos_atrasados) * 100.0 / SUM(pedidos_entregues), 2) AS "% de atraso"
           FROM gold.logistica_estado GROUP BY mes ORDER BY mes""",
        "line", _eixos("mes", "% de atraso")),
    "vendedores_atraso": _cartao(
        "Vendedores com mais atraso (mínimo de 30 pedidos entregues)",
        """SELECT LEFT(seller_id, 8) AS vendedor, SUM(pedidos_entregues) AS pedidos,
                  ROUND(SUM(pedidos_atrasados) * 100.0 / SUM(pedidos_entregues), 1) AS "% de atraso"
           FROM gold.logistica_vendedor GROUP BY seller_id
           HAVING SUM(pedidos_entregues) >= 30 ORDER BY "% de atraso" DESC LIMIT 10""",
        "bar", _eixos("vendedor", "% de atraso")),
    # --- Clientes (satisfação) ----------------------------------------------------------------
    "nota_atraso": _cartao(
        "Nota média por faixa de atraso na entrega",
        """SELECT valor AS faixa, ROUND(SUM(soma_notas)::numeric / SUM(qtd_avaliacoes), 2) AS "nota média",
                  SUM(qtd_avaliacoes) AS avaliacoes
           FROM gold.satisfacao WHERE dimensao = 'faixa_atraso' GROUP BY valor ORDER BY valor""",
        "bar", _eixos("faixa", "nota média")),
    "nota_categoria": _cartao(
        "Nota média por categoria (mínimo de 200 avaliações)",
        """SELECT valor AS categoria, ROUND(SUM(soma_notas)::numeric / SUM(qtd_avaliacoes), 2) AS "nota média",
                  SUM(qtd_avaliacoes) AS avaliacoes
           FROM gold.satisfacao WHERE dimensao = 'categoria' AND valor <> 'sem_categoria'
           GROUP BY valor HAVING SUM(qtd_avaliacoes) >= 200 ORDER BY "nota média" DESC LIMIT 15""",
        "bar", _eixos("categoria", "nota média")),
    # --- Pagamentos -----------------------------------------------------------------------------
    "pagamento_forma": _cartao(
        "Participação por forma de pagamento (valor)",
        """SELECT forma, SUM(valor_total) AS valor,
                  ROUND(SUM(valor_total) * 100.0 / SUM(SUM(valor_total)) OVER (), 1) AS "% do valor"
           FROM gold.pagamentos GROUP BY forma ORDER BY valor DESC""",
        "bar", _eixos("forma", "% do valor")),
    "parcelas_faixa": _cartao(
        "Parcelas médias no cartão de crédito, por faixa de valor",
        """SELECT faixa_valor AS faixa, ROUND(SUM(soma_parcelas)::numeric / SUM(qtd_pagamentos), 1) AS "parcelas médias"
           FROM gold.pagamentos WHERE forma = 'credit_card' GROUP BY faixa_valor ORDER BY faixa_valor""",
        "bar", _eixos("faixa", "parcelas médias")),
    # --- Vendedores -----------------------------------------------------------------------------
    "ranking": _cartao(
        "Ranking de vendedores (top 20 por faturamento)",
        """SELECT posicao AS "#", LEFT(seller_id, 8) AS vendedor, vendedor_estado AS estado, pedidos,
                  faturamento_sem_frete AS faturamento, curva_abc AS curva, nota_media AS nota, pct_atraso AS "% atraso"
           FROM gold.ranking_vendedores ORDER BY posicao LIMIT 20""",
        "table", colunas_moeda=["faturamento"]),
    "curva_abc": _cartao(
        "Curva ABC: faturamento dos 100 maiores vendedores e % acumulado",
        """SELECT posicao, faturamento_sem_frete AS faturamento, pct_acumulado AS "% acumulado"
           FROM gold.ranking_vendedores WHERE posicao <= 100 ORDER BY posicao""",
        "combo", {**_eixos("posicao", "faturamento", "% acumulado"),
                  "series_settings": {"faturamento": {"display": "bar"}, "% acumulado": {"display": "line"}}},
        colunas_moeda=["faturamento"]),
    "curva_abc_classes": _cartao(
        "Vendedores por classe da curva ABC",
        """SELECT curva_abc AS curva, COUNT(*) AS vendedores, ROUND(SUM(pct_faturamento)::numeric, 1) AS "% do faturamento"
           FROM gold.ranking_vendedores GROUP BY curva_abc ORDER BY curva_abc""",
        "bar", _eixos("curva", "vendedores")),
}

# Cada item: (chave do cartão, coluna, linha, largura, altura). A grade tem 24 colunas.
ABAS = [
    {"nome": "Vendas", "itens": [
        ("faturamento_total", 0, 0, 6, 3), ("pedidos_total", 6, 0, 6, 3), ("ticket_medio", 12, 0, 6, 3), ("frete_total", 18, 0, 6, 3),
        ("faturamento_mensal", 0, 3, 12, 7), ("black_friday", 12, 3, 12, 7),
        ("top_categorias", 0, 10, 12, 8), ("faturamento_estado", 12, 10, 12, 8),
        ("perdas_motivo", 0, 18, 12, 6)]},
    {"nome": "Logística", "itens": [
        ("prazo_estado", 0, 0, 24, 8),
        ("atraso_mensal", 0, 8, 12, 7), ("vendedores_atraso", 12, 8, 12, 7)]},
    {"nome": "Clientes", "itens": [
        ("nota_atraso", 0, 0, 12, 8), ("nota_categoria", 12, 0, 12, 8)]},
    {"nome": "Pagamentos", "itens": [
        ("pagamento_forma", 0, 0, 12, 8), ("parcelas_faixa", 12, 0, 12, 8)]},
    {"nome": "Vendedores", "itens": [
        ("ranking", 0, 0, 24, 9),
        ("curva_abc", 0, 9, 16, 8), ("curva_abc_classes", 16, 9, 8, 8)]},
]
