"""Configuração compartilhada dos jobs PySpark.

- Credenciais vêm de variáveis de ambiente (preenchidas pelos Secrets do Kubernetes), nunca do código:
    PGPASSWORD, MINIO_USER, MINIO_PASSWORD
- Endereços e nomes têm padrão para rodar dentro do cluster:
    PGHOST (postgres), PGPORT (5432), PGDATABASE (olist), PGUSER (postgres), MINIO_ENDPOINT (http://minio:9000)
- Os parâmetros do pipeline ficam na tabela `config_pipeline` do Postgres (texto YAML).
"""
import os

import yaml
from pyspark.sql import SparkSession

SECOES_OBRIGATORIAS = {
    "origem": ["schema", "tabelas"],
    "periodo": ["data_inicio", "data_fim"],
    "destino": ["bucket", "schema_gold_postgres"],
    "qualidade": ["nota_minima", "nota_maxima"],
}


def url_postgres() -> str:
    env = os.environ.get
    return f"jdbc:postgresql://{env('PGHOST', 'postgres')}:{env('PGPORT', '5432')}/{env('PGDATABASE', 'olist')}"


def propriedades_postgres() -> dict:
    return {
        "user": os.environ.get("PGUSER", "postgres"),
        "password": os.environ["PGPASSWORD"],
        "driver": "org.postgresql.Driver",
    }


def criar_sessao(nome: str) -> SparkSession:
    """Sessão Spark já configurada para ler o Postgres e gravar no MinIO (S3A)."""
    construtor = (
        SparkSession.builder.appName(nome)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))  # dados pequenos: 8 em vez de 200
        .config("spark.hadoop.fs.s3a.endpoint", os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Sem isto, sobrescrever uma saída que já existe falha no MinIO ("No such file ... _temporary/0/task_...").
        # O algoritmo 2 do committer move os arquivos de cada tarefa direto para o destino, sem renomear o
        # diretório inteiro no fim. Medido com 3 sobrescritas seguidas: padrão falha na 2ª, versão 2 passa.
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )
    if "MINIO_USER" in os.environ:
        construtor = (construtor
                      .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_USER"])
                      .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_PASSWORD"]))
    spark = construtor.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def interpretar_config(texto: str) -> dict:
    """Transforma o texto YAML em dicionário e confere se as seções e chaves obrigatórias existem."""
    config = yaml.safe_load(texto)
    if not isinstance(config, dict):
        raise ValueError("A configuração do pipeline está vazia ou não é um YAML de chaves")
    for secao, chaves in SECOES_OBRIGATORIAS.items():
        if not isinstance(config.get(secao), dict):
            raise ValueError(f"Falta a seção '{secao}' na configuração do pipeline")
        faltam = [c for c in chaves if c not in config[secao]]
        if faltam:
            raise ValueError(f"Faltam chaves em '{secao}': {faltam}")
    return config


def ler_config(spark: SparkSession, pipeline: str = "olist") -> dict:
    """Lê o YAML da tabela config_pipeline (uma linha por pipeline)."""
    linhas = (spark.read.jdbc(
        url_postgres(),
        f"(SELECT config_yaml FROM config_pipeline WHERE pipeline = '{pipeline}') AS c",
        properties=propriedades_postgres())
        .collect())
    if not linhas:
        raise RuntimeError(f"Não há configuração para o pipeline '{pipeline}' em config_pipeline")
    return interpretar_config(linhas[0]["config_yaml"])
