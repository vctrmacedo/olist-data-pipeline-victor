"""Testes dos jobs PySpark (spark/config.py e spark/bronze.py).

Precisam do PySpark e do Java, que existem na imagem olist-spark (não no seu Windows).
Rode com:  .\\scripts\\spark.ps1 -Acao testar      (ou ./scripts/spark.sh testar)
No computador, sem PySpark, este arquivo é pulado.

Os testes marcados "com serviços" também usam o Postgres e o MinIO do cluster, e são pulados
se as variáveis PGPASSWORD / MINIO_USER não existirem.
"""
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("pyspark")

import bronze  # noqa: E402
import config  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("testes")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


YAML_VALIDO = """
origem:
  schema: raw
  tabelas: [pedidos, itens]
periodo:
  data_inicio: 2017-01-01
  data_fim: 2018-08-31
destino:
  bucket: datalake
  schema_gold_postgres: gold
qualidade:
  nota_minima: 1
  nota_maxima: 5
"""


# --- Configuração --------------------------------------------------------------

def test_interpretar_config_valida():
    cfg = config.interpretar_config(YAML_VALIDO)
    assert cfg["origem"]["tabelas"] == ["pedidos", "itens"]
    assert cfg["destino"]["bucket"] == "datalake"
    assert str(cfg["periodo"]["data_fim"]) == "2018-08-31"


@pytest.mark.parametrize("texto, trecho", [
    ("", "vazia"),
    ("- so\n- uma lista", "vazia"),
    (YAML_VALIDO.replace("destino:\n  bucket: datalake\n  schema_gold_postgres: gold\n", ""), "seção 'destino'"),
    (YAML_VALIDO.replace("  data_fim: 2018-08-31\n", ""), "data_fim"),
])
def test_interpretar_config_invalida_explica_o_que_falta(texto, trecho):
    with pytest.raises(ValueError, match=trecho):
        config.interpretar_config(texto)


def test_url_do_postgres_usa_as_variaveis(monkeypatch):
    monkeypatch.setenv("PGHOST", "meu-host")
    monkeypatch.setenv("PGPORT", "6543")
    monkeypatch.setenv("PGDATABASE", "meubanco")
    assert config.url_postgres() == "jdbc:postgresql://meu-host:6543/meubanco"


def test_credenciais_do_postgres_vem_do_ambiente_e_faltando_da_erro(monkeypatch):
    monkeypatch.setenv("PGPASSWORD", "segredo")
    assert config.propriedades_postgres()["password"] == "segredo"
    monkeypatch.delenv("PGPASSWORD")
    with pytest.raises(KeyError):
        config.propriedades_postgres()


# --- Bronze --------------------------------------------------------------------

@pytest.mark.parametrize("linhas, esperado", [(0, 1), (1, 1), (250_000, 1), (250_001, 2), (1_000_163, 5), (50_000_000, 8)])
def test_numero_de_particoes(linhas, esperado):
    assert bronze.numero_de_particoes(linhas) == esperado


def test_adicionar_ingestao_poe_o_mesmo_instante_em_todas_as_linhas(spark):
    df = spark.createDataFrame([("a",), ("b",)], ["id"])
    out = bronze.adicionar_ingestao(df, datetime(2026, 12, 2, 13, 30, 0, tzinfo=timezone.utc))
    assert out.columns == ["id", "_ingestao_ts"]
    assert {str(r["_ingestao_ts"]) for r in out.collect()} == {"2026-12-02 13:30:00"}


def test_parquet_guarda_texto_vazio_nulo_e_acentos_sem_mudar(spark, tmp_path):
    df = spark.createDataFrame([("00123", "São Paulo", None), ("01310", "", "x")], "cep string, cidade string, obs string")
    destino = str(tmp_path / "t")
    bronze.adicionar_ingestao(df, datetime.now(timezone.utc)).write.mode("overwrite").parquet(destino)
    lido = {r["cep"]: r for r in spark.read.parquet(destino).collect()}
    assert lido["00123"]["cidade"] == "São Paulo" and lido["00123"]["obs"] is None
    assert lido["01310"]["cidade"] == ""  # vazio continua vazio, e é diferente de nulo


def test_a_imagem_tem_os_jars_de_s3_e_postgres_nas_versoes_que_casam():
    jars = Path("/opt/spark/jars")
    if not jars.exists():
        pytest.skip("fora da imagem olist-spark")
    nomes = {j.name for j in jars.iterdir()}
    assert "hadoop-aws-3.3.4.jar" in nomes and "hadoop-client-api-3.3.4.jar" in nomes
    assert "aws-java-sdk-bundle-1.12.262.jar" in nomes
    assert any(n.startswith("postgresql-") for n in nomes)


# --- Com serviços (Postgres e MinIO do cluster) --------------------------------

@pytest.fixture
def com_postgres():
    if not os.environ.get("PGPASSWORD"):
        pytest.skip("com serviços: PGPASSWORD não definida")


@pytest.fixture
def com_minio():
    if not os.environ.get("MINIO_USER"):
        pytest.skip("com serviços: MINIO_USER não definida")


def test_com_servicos_le_a_config_do_pipeline_no_postgres(spark, com_postgres):
    cfg = config.ler_config(spark)
    assert cfg["origem"]["schema"] == "raw" and "pedidos" in cfg["origem"]["tabelas"]


def test_com_servicos_le_uma_tabela_raw_e_a_contagem_bate(spark, com_postgres):
    df, total = bronze.ler_tabela_raw(spark, "raw", "categorias")
    assert total == 71 and df.count() == 71


def test_com_servicos_grava_e_le_parquet_no_minio(spark, com_minio):
    spark.stop()  # recria a sessão já com as credenciais do S3A
    s = config.criar_sessao("teste-s3a")
    destino = "s3a://datalake/_teste_s3a/t"
    try:
        # Regressão: os jobs sobrescrevem a mesma saída a cada execução. Com o committer padrão do Hadoop,
        # a 2ª sobrescrita falha no MinIO; por isso o teste grava a mesma saída 3 vezes, com tamanhos diferentes.
        for linhas in (2, 5, 3):
            s.range(linhas).repartition(2).write.mode("overwrite").parquet(destino)
            assert s.read.parquet(destino).count() == linhas
    finally:
        fs = s._jvm.org.apache.hadoop.fs.Path(destino).getFileSystem(s._jsc.hadoopConfiguration())
        fs.delete(s._jvm.org.apache.hadoop.fs.Path("s3a://datalake/_teste_s3a"), True)
        s.stop()
