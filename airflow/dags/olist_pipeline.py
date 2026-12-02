"""Pipeline Olist agendado: coleta, Bronze, Silver, qualidade, Gold e qualidade, nesta ordem.

Cada etapa é um job no cluster (o Job de coleta e os SparkApplications de k8s/base/spark). Se uma etapa falha,
as seguintes não rodam: é o mesmo comportamento de `scripts/spark.* rodar todos`, agora com agenda, tentativas
e histórico. Rodar de novo é seguro: a coleta faz upsert e as camadas são reescritas por inteiro.

O Metabase é DESLIGADO enquanto o pipeline roda e religado no fim, mesmo se alguma etapa falhar: Airflow, Spark e
Metabase juntos passam dos ~5,6 GiB de memória do nó do kind. Com mais memória no Docker (8 GiB ou mais), rode com
`pausar_metabase` desmarcado e o painel fica no ar o tempo todo.

O DAG nasce PAUSADO (padrão do Airflow). Ative-o na tela quando quiser o agendamento diário (às 03:00, horário de
São Paulo), ou use "Trigger" para uma execução agora. No "Trigger" dá para restringir a coleta a um recorte
(`tabelas`, `data_inicio`, `data_fim`).
"""
import pendulum
from airflow.sdk import DAG, Param, get_current_context, setup, task

import olist_k8s as k8s

ETAPAS_SPARK = ["bronze", "silver", "qualidade-silver", "gold", "qualidade-gold"]

with DAG(
    dag_id="olist_pipeline",
    description="Coleta, Bronze, Silver, qualidade, Gold e qualidade (PySpark no Kubernetes)",
    doc_md=__doc__,
    schedule="0 3 * * *",
    start_date=pendulum.datetime(2026, 1, 1, tz="America/Sao_Paulo"),
    catchup=False,
    max_active_runs=1,   # nunca dois pipelines ao mesmo tempo (um apagaria o job do outro e a memória não comporta)
    default_args={"retries": 1, "retry_delay": pendulum.duration(minutes=2)},
    params={
        "tabelas": Param("", type="string", description="Só estas tabelas, separadas por vírgula (vazio = todas)"),
        "data_inicio": Param("", type="string", description="AAAA-MM-DD (vazio = sem filtro)"),
        "data_fim": Param("", type="string", description="AAAA-MM-DD (vazio = sem filtro)"),
        "pausar_metabase": Param(True, type="boolean", description="Desliga o Metabase durante o pipeline (libera memória)"),
    },
    tags=["olist"],
) as dag:

    @setup
    @task(task_id="pausar_metabase")
    def pausar_metabase():
        if get_current_context()["params"].get("pausar_metabase", True):
            k8s.escalar_metabase(0)
        else:
            print("pausar_metabase desmarcado: o Metabase continua no ar.")

    @task(task_id="religar_metabase", trigger_rule="all_done")
    def religar_metabase():
        # Roda sempre, mesmo com falha: o painel não pode ficar fora do ar por causa de uma etapa que quebrou.
        k8s.escalar_metabase(1)

    @task(task_id="coletar")
    def coletar():
        p = get_current_context()["params"]
        k8s.rodar_coleta(p.get("tabelas", ""), p.get("data_inicio", ""), p.get("data_fim", ""))

    def etapa(job: str):
        @task(task_id=job)
        def rodar():
            k8s.rodar_spark(job)
        return rodar()

    inicio = pausar_metabase()
    anterior = inicio >> coletar()
    for job in ETAPAS_SPARK:
        atual = etapa(job)
        anterior >> atual
        anterior = atual
    # Teardown: roda depois de tudo, qualquer que seja o resultado, mas não esconde a falha de uma etapa no estado do DAG.
    anterior >> religar_metabase().as_teardown(setups=inicio)
