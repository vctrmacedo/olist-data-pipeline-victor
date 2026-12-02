"""Funções do DAG que falam com o Kubernetes: rodam um SparkApplication ou o Job de coleta e esperam o fim.

Não importa o Airflow (e só importa o cliente do Kubernetes dentro das funções), para poder ser testado
(tests/test_airflow.py). Os manifestos são os mesmos de k8s/base/spark e k8s/base/coleta, montados em
/opt/airflow/manifestos; as tags das imagens vêm do ConfigMap "imagens", escrito pelos scripts de subida.
"""
import os
import re
import time
from pathlib import Path

import yaml

NAMESPACE = os.environ.get("OLIST_NAMESPACE", "olist")
MANIFESTOS = Path(os.environ.get("MANIFESTOS_DIR", "/opt/airflow/manifestos"))
SPARK = {"group": "sparkoperator.k8s.io", "version": "v1beta2", "plural": "sparkapplications"}
FINAIS_SPARK = {"COMPLETED", "FAILED", "SUBMISSION_FAILED"}
# Linhas de log do Spark (log4j) que só fazem barulho no log da tarefa; as do próprio job (print) aparecem.
RUIDO_SPARK = re.compile(r"^\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} (INFO|WARN|DEBUG)\b")


class PipelineErro(RuntimeError):
    """Um job do pipeline terminou com falha."""


# --- Manifestos (puros, testados) ----------------------------------------------------------

def preparar_spark(texto: str, imagem: str) -> dict:
    """SparkApplication a partir do arquivo de k8s/base/spark, com a imagem real no lugar de olist-spark:local."""
    if "olist-spark:local" not in texto:
        raise ValueError("O manifesto não tem a imagem olist-spark:local para trocar")
    return yaml.safe_load(texto.replace("olist-spark:local", imagem))


def preparar_coleta(texto: str, imagem: str, tabelas: str = "", data_inicio: str = "", data_fim: str = "", tamanho: str = "") -> dict:
    """Job de coleta a partir de k8s/base/coleta/job.yaml. Vazio = padrão (todas as tabelas, sem filtro de data)."""
    trocas = {"olist-coleta:local": imagem, "__TABELAS__": tabelas, "__DATA_INICIO__": data_inicio,
              "__DATA_FIM__": data_fim, "__TAMANHO__": str(tamanho)}
    for velho, novo in trocas.items():
        if velho not in texto:
            raise ValueError(f"O manifesto da coleta não tem {velho}")
        texto = texto.replace(velho, novo)
    return yaml.safe_load(texto)


def aguardar(consultar, finais, intervalo: float = 10, limite: float = 3600, dormir=time.sleep, relogio=time.monotonic):
    """Chama `consultar()` até devolver um valor em `finais`; estoura o tempo com TimeoutError."""
    inicio = relogio()
    while True:
        valor = consultar()
        if valor in finais:
            return valor
        if relogio() - inicio >= limite:
            raise TimeoutError(f"Passou de {limite:.0f}s sem terminar (último estado: {valor})")
        dormir(intervalo)


def filtrar_log(texto: str, max_linhas: int = 60) -> str:
    """Tira o ruído do log4j do Spark e fica com as últimas linhas."""
    linhas = [l for l in texto.splitlines() if l.strip() and not RUIDO_SPARK.match(l)]
    return "\n".join(linhas[-max_linhas:])


# --- Kubernetes (cliente carregado só aqui) ---------------------------------------------------

def _clientes():
    from kubernetes import client, config
    config.load_incluster_config()
    return client


def _imagem(client, chave: str) -> str:
    try:
        cm = client.CoreV1Api().read_namespaced_config_map("imagens", NAMESPACE)
    except client.ApiException as e:
        raise PipelineErro("Não encontrei o ConfigMap 'imagens'. Rode scripts/airflow.ps1 (ou .sh): ele constrói as imagens e registra as tags.") from e
    tag = (cm.data or {}).get(chave)
    if not tag:
        raise PipelineErro(f"O ConfigMap 'imagens' não tem a chave '{chave}'. Rode scripts/airflow.ps1 (ou .sh).")
    return tag


def _existe(consulta, client) -> bool:
    try:
        consulta()
        return True
    except client.ApiException as e:
        if e.status == 404:
            return False
        raise


def _log_do_pod(client, pod: str) -> str:
    try:
        return client.CoreV1Api().read_namespaced_pod_log(pod, NAMESPACE, tail_lines=400)
    except client.ApiException:
        return "(sem log: o pod não existe mais)"


def rodar_spark(job: str, imprimir=print) -> None:
    """Roda o SparkApplication `job` (bronze, silver, qualidade-silver, gold ou qualidade-gold) e espera o fim."""
    client = _clientes()
    manifesto = preparar_spark((MANIFESTOS / f"{job}.yaml").read_text(encoding="utf-8"), _imagem(client, "spark"))
    nome = manifesto["metadata"]["name"]
    api = client.CustomObjectsApi()
    args = (SPARK["group"], SPARK["version"], NAMESPACE, SPARK["plural"])
    consulta = lambda: api.get_namespaced_custom_object(*args, nome)

    if _existe(consulta, client):   # uma execução anterior (do script ou do Airflow) com o mesmo nome sai de cena
        api.delete_namespaced_custom_object(*args, nome)
        aguardar(lambda: _existe(consulta, client), {False}, intervalo=2, limite=120)
    # O pod driver da execução anterior some DEPOIS do SparkApplication. Criar o novo antes disso falha com
    # "driver pod already exist" (aconteceu na primeira reexecução pelo Airflow).
    driver = lambda: client.CoreV1Api().read_namespaced_pod(f"{nome}-driver", NAMESPACE)
    aguardar(lambda: _existe(driver, client), {False}, intervalo=2, limite=180)
    imprimir(f"Criando o SparkApplication '{nome}' (imagem {manifesto['spec']['image']})")
    api.create_namespaced_custom_object(*args, manifesto)

    def estado():
        try:
            return (consulta().get("status") or {}).get("applicationState", {}).get("state", "")
        except client.ApiException:
            return ""
    final = aguardar(estado, FINAIS_SPARK, intervalo=10, limite=45 * 60)
    imprimir(filtrar_log(_log_do_pod(client, f"{nome}-driver")))
    if final != "COMPLETED":
        raise PipelineErro(f"O job '{nome}' terminou como {final}")
    imprimir(f"Job '{nome}' concluído.")


def rodar_coleta(tabelas: str = "", data_inicio: str = "", data_fim: str = "", tamanho: str = "", imprimir=print) -> None:
    """Roda o Job de coleta (API -> schema raw do Postgres) e espera o fim. Repetir não duplica dados (upsert)."""
    client = _clientes()
    manifesto = preparar_coleta((MANIFESTOS / "coleta-job.yaml").read_text(encoding="utf-8"), _imagem(client, "coleta"),
                                tabelas, data_inicio, data_fim, tamanho)
    nome = manifesto["metadata"]["name"]
    batch = client.BatchV1Api()
    consulta = lambda: batch.read_namespaced_job(nome, NAMESPACE)
    if _existe(consulta, client):
        batch.delete_namespaced_job(nome, NAMESPACE, propagation_policy="Foreground")
        aguardar(lambda: _existe(consulta, client), {False}, intervalo=2, limite=120)
    imprimir(f"Criando o Job '{nome}' (tabelas: {tabelas or 'todas'}, de {data_inicio or 'sempre'} até {data_fim or 'hoje'})")
    batch.create_namespaced_job(NAMESPACE, manifesto)

    def estado():
        s = consulta().status
        return "ok" if s.succeeded else ("falhou" if s.failed else "")
    final = aguardar(estado, {"ok", "falhou"}, intervalo=5, limite=30 * 60)
    pods = client.CoreV1Api().list_namespaced_pod(NAMESPACE, label_selector=f"job-name={nome}").items
    if pods:
        imprimir(filtrar_log(_log_do_pod(client, pods[0].metadata.name)))
    if final != "ok":
        raise PipelineErro(f"O Job '{nome}' falhou")
    imprimir(f"Job '{nome}' concluído.")


def escalar_metabase(replicas: int, imprimir=print) -> None:
    """Liga (1) ou desliga (0) o Metabase. O Spark e o Metabase juntos não cabem na memória do nó do kind.

    Desligar espera o pod sair; ligar não espera (o Metabase demora cerca de 1 minuto para subir sozinho).
    Se o Metabase não estiver instalado, não faz nada.
    """
    client = _clientes()
    apps = client.AppsV1Api()
    try:
        apps.patch_namespaced_deployment_scale("metabase", NAMESPACE, {"spec": {"replicas": replicas}})
    except client.ApiException as e:
        if e.status == 404:
            imprimir("Metabase não está instalado: nada a fazer.")
            return
        raise
    imprimir(f"Metabase: {replicas} réplica(s).")
    if replicas == 0:
        aguardar(lambda: (apps.read_namespaced_deployment("metabase", NAMESPACE).status.replicas or 0), {0}, intervalo=3, limite=180)
        imprimir("Metabase desligado (memória liberada para o Spark).")
