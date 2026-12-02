"""Gera api/mapas/brasil-estados.geojson a partir do GeoJSON dos estados do Brasil (malha do IBGE).

Uso:  python bi/simplificar_mapa.py <arquivo_de_entrada.geojson> api/mapas/brasil-estados.geojson [tolerancia_em_graus]

Mantém só `sigla` e `nome` de cada estado, simplifica os contornos (Douglas-Peucker) e arredonda as
coordenadas. O mapa do painel não precisa de precisão de cartório: de 3,4 MB cai para algumas centenas de KB.
Fonte usada: https://github.com/codeforamerica/click_that_hood (public/data/brazil-states.geojson).
"""
import json
import math
import sys


def distancia(p, a, b):
    """Distância do ponto p ao segmento a-b (em graus, plano: suficiente para simplificar)."""
    (x, y), (x1, y1), (x2, y2) = p, a, b
    dx, dy = x2 - x1, y2 - y1
    if dx == dy == 0:
        return math.hypot(x - x1, y - y1)
    t = max(0, min(1, ((x - x1) * dx + (y - y1) * dy) / (dx * dx + dy * dy)))
    return math.hypot(x - (x1 + t * dx), y - (y1 + t * dy))


def douglas_peucker(pontos, tolerancia):
    if len(pontos) < 3:
        return pontos
    mantem = [False] * len(pontos)
    mantem[0] = mantem[-1] = True
    pilha = [(0, len(pontos) - 1)]
    while pilha:
        i, j = pilha.pop()
        maior, indice = 0.0, None
        for k in range(i + 1, j):
            d = distancia(pontos[k], pontos[i], pontos[j])
            if d > maior:
                maior, indice = d, k
        if indice is not None and maior > tolerancia:
            mantem[indice] = True
            pilha += [(i, indice), (indice, j)]
    return [p for p, m in zip(pontos, mantem) if m]


def anel(pontos, tolerancia):
    """Simplifica um anel fechado; devolve None se sobrar menos de 4 pontos (ilha minúscula)."""
    simples = douglas_peucker([tuple(p[:2]) for p in pontos], tolerancia)
    simples = [[round(x, 3), round(y, 3)] for x, y in simples]
    return simples if len(simples) >= 4 else None


def main(entrada, saida, tolerancia):
    dados = json.load(open(entrada, encoding="utf-8"))
    features = []
    for f in dados["features"]:
        g = f["geometry"]
        poligonos = g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
        novos = []
        for poligono in poligonos:
            aneis = [anel(a, tolerancia) for a in poligono]
            if aneis[0] is not None:   # sem o contorno externo, o polígono some
                novos.append([a for a in aneis if a is not None])
        features.append({
            "type": "Feature",
            "properties": {"sigla": f["properties"]["sigla"], "nome": f["properties"]["name"]},
            "geometry": {"type": "MultiPolygon", "coordinates": novos}})
    features.sort(key=lambda f: f["properties"]["sigla"])
    json.dump({"type": "FeatureCollection", "features": features}, open(saida, "w", encoding="utf-8"),
              ensure_ascii=False, separators=(",", ":"))
    print(f"{len(features)} estados, {sum(len(a) for f in features for p in f['geometry']['coordinates'] for a in p):,} pontos")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], float(sys.argv[3]) if len(sys.argv) > 3 else 0.02)
