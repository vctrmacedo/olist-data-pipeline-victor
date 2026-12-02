"""Baixa JARs do Maven Central para uma pasta e confere o SHA-1 publicado junto de cada um.

Uso: python3 baixar_jar.py <pasta de destino> <caminho/no/maven/arquivo.jar> [...]
"""
import hashlib
import sys
import urllib.request

MAVEN = "https://repo1.maven.org/maven2/"


def baixar(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as r:
        return r.read()


def main(destino: str, caminhos: list[str]) -> None:
    for caminho in caminhos:
        nome = caminho.rsplit("/", 1)[1]
        dados = baixar(MAVEN + caminho)
        esperado = baixar(MAVEN + caminho + ".sha1").decode().split()[0]
        obtido = hashlib.sha1(dados).hexdigest()
        if obtido != esperado:
            raise SystemExit(f"SHA-1 diferente em {nome}: esperado {esperado}, obtido {obtido}")
        with open(f"{destino}/{nome}", "wb") as f:
            f.write(dados)
        print(f"ok {nome} ({len(dados) / 1e6:.1f} MB, sha1 {obtido})")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2:])
