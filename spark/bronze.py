"""Bronze: copia cada tabela do schema `raw` (Postgres) para Parquet no MinIO.

Cópia fiel, sem transformar nada, apenas com a coluna `_ingestao_ts` (quando entrou na Bronze).
A lista de tabelas e o nome do bucket vêm da configuração (`config_pipeline`).
Ao final de cada tabela, confere se o Parquet tem tantas linhas quanto o Postgres.
"""
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import config

LINHAS_POR_PARTICAO = 250_000
MAXIMO_DE_PARTICOES = 8


def numero_de_particoes(linhas: int) -> int:
    """Quantas leituras paralelas fazer no Postgres: uma por ~250 mil linhas, de 1 a 8."""
    return max(1, min(MAXIMO_DE_PARTICOES, -(-linhas // LINHAS_POR_PARTICAO)))


def adicionar_ingestao(df: DataFrame, momento: datetime) -> DataFrame:
    """Acrescenta `_ingestao_ts` (o mesmo instante em todas as linhas da carga)."""
    return df.withColumn("_ingestao_ts", F.lit(momento.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp"))


def ler_tabela_raw(spark: SparkSession, schema: str, tabela: str) -> tuple[DataFrame, int]:
    """Lê a tabela do Postgres, em paralelo pelo `raw_id`. Devolve o DataFrame e o total de linhas."""
    url, props = config.url_postgres(), config.propriedades_postgres()
    alvo = f"{schema}.{tabela}"
    minimo, maximo, total = (spark.read.jdbc(
        url, f"(SELECT min(raw_id) AS minimo, max(raw_id) AS maximo, count(*) AS total FROM {alvo}) AS e",
        properties=props).collect()[0])
    if not total:
        return spark.read.jdbc(url, alvo, properties=props), 0
    particoes = numero_de_particoes(total)
    return (spark.read.jdbc(url, alvo, column="raw_id", lowerBound=minimo, upperBound=maximo + 1,
                            numPartitions=particoes, properties={**props, "fetchsize": "10000"}), total)


def main() -> int:
    spark = config.criar_sessao("olist-bronze")
    cfg = config.ler_config(spark)
    schema, tabelas = cfg["origem"]["schema"], cfg["origem"]["tabelas"]
    bucket = cfg["destino"]["bucket"]
    momento = datetime.now(timezone.utc)
    print(f"Bronze: {len(tabelas)} tabelas de {schema} -> s3a://{bucket}/bronze/", flush=True)

    divergencias = []
    for tabela in tabelas:
        t0 = time.time()
        destino = f"s3a://{bucket}/bronze/{tabela}"
        df, esperado = ler_tabela_raw(spark, schema, tabela)
        adicionar_ingestao(df, momento).write.mode("overwrite").parquet(destino)
        gravado = spark.read.parquet(destino).count()
        ok = gravado == esperado
        print(f"{tabela:15} postgres={esperado:>9,} parquet={gravado:>9,} {'OK' if ok else 'DIVERGE'} ({time.time() - t0:.0f}s)", flush=True)
        if not ok:
            divergencias.append(tabela)

    spark.stop()
    if divergencias:
        print(f"ERRO: contagem diferente do Postgres em: {divergencias}", file=sys.stderr, flush=True)
        return 1
    print("Bronze concluída.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
