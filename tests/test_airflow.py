"""Testes do DAG do Airflow (airflow/dags): as funções puras de olist_k8s.py e a estrutura do DAG.

Não precisam do Airflow nem do Kubernetes: o DAG é lido como texto (ast) e o módulo auxiliar só usa o cliente
do Kubernetes dentro das funções que falam com o cluster.
"""
import ast
import subprocess
import types
from pathlib import Path

import pytest
import yaml

import olist_k8s as k8s

RAIZ = Path(__file__).resolve().parent.parent
SPARK_DIR = RAIZ / "k8s/base/spark"
ETAPAS = ["bronze", "silver", "qualidade-silver", "gold", "qualidade-gold"]


# --- Manifestos --------------------------------------------------------------------------------

@pytest.mark.parametrize("job", ETAPAS)
def test_cada_etapa_do_pipeline_tem_manifesto_e_a_imagem_e_trocada(job):
    texto = (SPARK_DIR / f"{job}.yaml").read_text(encoding="utf-8")
    m = k8s.preparar_spark(texto, "olist-spark:abc123")
    assert m["kind"] == "SparkApplication" and m["metadata"]["name"] == job
    assert m["spec"]["image"] == "olist-spark:abc123"
    assert "olist-spark:local" not in yaml.safe_dump(m)


def test_manifesto_do_spark_sem_a_imagem_padrao_e_recusado():
    with pytest.raises(ValueError, match="olist-spark:local"):
        k8s.preparar_spark("kind: SparkApplication\nspec: {image: outra}", "x")


def test_coleta_troca_imagem_e_filtros_e_vazio_vira_padrao():
    texto = (RAIZ / "k8s/base/coleta/job.yaml").read_text(encoding="utf-8")
    padrao = k8s.preparar_coleta(texto, "olist-coleta:t1")
    env = {e["name"]: e.get("value") for e in padrao["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert padrao["spec"]["template"]["spec"]["containers"][0]["image"] == "olist-coleta:t1"
    assert env["COLETA_TABELAS"] == env["COLETA_DATA_INICIO"] == env["COLETA_DATA_FIM"] == env["COLETA_TAMANHO"] == ""
    recorte = k8s.preparar_coleta(texto, "olist-coleta:t1", "pedidos,itens", "2017-11-24", "2017-11-24", "500")
    env = {e["name"]: e.get("value") for e in recorte["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env["COLETA_TABELAS"] == "pedidos,itens" and env["COLETA_DATA_INICIO"] == "2017-11-24" and env["COLETA_TAMANHO"] == "500"


def test_coleta_sem_um_dos_marcadores_e_recusada():
    with pytest.raises(ValueError, match="__DATA_FIM__"):
        k8s.preparar_coleta("image: olist-coleta:local __TABELAS__ __DATA_INICIO__ __TAMANHO__", "x")


# --- Espera ----------------------------------------------------------------------------------------

def test_aguardar_devolve_o_primeiro_estado_final_e_dorme_entre_consultas():
    estados = iter(["", "RUNNING", "COMPLETED"])
    dormidos = []
    assert k8s.aguardar(lambda: next(estados), k8s.FINAIS_SPARK, intervalo=7, dormir=dormidos.append) == "COMPLETED"
    assert dormidos == [7, 7]


def test_aguardar_estoura_o_tempo():
    relogio = iter(range(0, 1000, 10))
    with pytest.raises(TimeoutError, match="último estado: RUNNING"):
        k8s.aguardar(lambda: "RUNNING", k8s.FINAIS_SPARK, intervalo=1, limite=30, dormir=lambda s: None, relogio=lambda: next(relogio))


def test_filtrar_log_tira_o_barulho_do_spark_e_mantem_o_do_job():
    log = "\n".join([
        "26/12/02 16:55:44 INFO ResourceProfile: Limiting resource",
        "26/12/02 16:55:45 WARN NativeCodeLoader: unable",
        "Gold: s3a://datalake/silver/ -> s3a://datalake/gold/",
        "fato_itens            112,279 linhas (45s)",
        "",
        "ERRO: algo falhou"])
    assert k8s.filtrar_log(log).splitlines() == ["Gold: s3a://datalake/silver/ -> s3a://datalake/gold/",
                                                 "fato_itens            112,279 linhas (45s)", "ERRO: algo falhou"]


def test_filtrar_log_fica_com_as_ultimas_linhas():
    assert k8s.filtrar_log("\n".join(f"linha {i}" for i in range(100)), max_linhas=3).splitlines() == ["linha 97", "linha 98", "linha 99"]


# --- rodar_spark com um Kubernetes de mentira ------------------------------------------------------------

class _ApiException(Exception):
    def __init__(self, status):
        super().__init__(status)
        self.status = status


def _kubernetes_falso(eventos, driver_some_apos=2):
    """Cliente do Kubernetes que só anota a ordem das chamadas. O driver antigo some depois de N consultas."""
    consultas_driver = {"n": 0}

    class Core:
        def read_namespaced_config_map(self, nome, ns):
            return types.SimpleNamespace(data={"spark": "olist-spark:t9"})

        def read_namespaced_pod(self, nome, ns):
            eventos.append("consulta-driver")
            consultas_driver["n"] += 1
            if consultas_driver["n"] > driver_some_apos:
                raise _ApiException(404)

        def read_namespaced_pod_log(self, *a, **kw):
            return "silver: 10 linhas"

    class Custom:
        existe = True

        def get_namespaced_custom_object(self, g, v, ns, p, nome):
            if "apagado" in eventos and "criado" not in eventos:
                raise _ApiException(404)
            if "criado" in eventos:
                return {"status": {"applicationState": {"state": "COMPLETED"}}}
            return {}

        def delete_namespaced_custom_object(self, *a):
            eventos.append("apagado")

        def create_namespaced_custom_object(self, g, v, ns, p, corpo):
            eventos.append("criado")

    return types.SimpleNamespace(ApiException=_ApiException, CoreV1Api=Core, CustomObjectsApi=Custom)


def test_rodar_spark_espera_o_driver_antigo_sumir_antes_de_criar_o_novo(monkeypatch):
    eventos = []
    monkeypatch.setattr(k8s, "_clientes", lambda: _kubernetes_falso(eventos))
    monkeypatch.setattr(k8s.time, "sleep", lambda s: None)
    monkeypatch.setattr(k8s, "MANIFESTOS", SPARK_DIR)
    k8s.rodar_spark("silver", imprimir=lambda *a: None)
    assert eventos.index("criado") > max(i for i, e in enumerate(eventos) if e == "consulta-driver")
    assert eventos.count("consulta-driver") == 3   # 2 vezes ainda existia, na 3ª já tinha sumido


def test_rodar_spark_falha_se_o_job_nao_completa(monkeypatch):
    eventos = []
    cliente = _kubernetes_falso(eventos, driver_some_apos=0)
    cliente.CustomObjectsApi.get_namespaced_custom_object = lambda self, g, v, ns, p, nome: (
        (_ for _ in ()).throw(_ApiException(404)) if "criado" not in eventos
        else {"status": {"applicationState": {"state": "FAILED"}}})
    monkeypatch.setattr(k8s, "_clientes", lambda: cliente)
    monkeypatch.setattr(k8s.time, "sleep", lambda s: None)
    monkeypatch.setattr(k8s, "MANIFESTOS", SPARK_DIR)
    with pytest.raises(k8s.PipelineErro, match="terminou como FAILED"):
        k8s.rodar_spark("silver", imprimir=lambda *a: None)


def test_escalar_metabase_desliga_e_espera_o_pod_sair(monkeypatch):
    chamadas = []
    restantes = iter([1, 1, 0])

    class Apps:
        def patch_namespaced_deployment_scale(self, nome, ns, corpo):
            chamadas.append((nome, corpo["spec"]["replicas"]))

        def read_namespaced_deployment(self, nome, ns):
            return types.SimpleNamespace(status=types.SimpleNamespace(replicas=next(restantes)))
    monkeypatch.setattr(k8s, "_clientes", lambda: types.SimpleNamespace(ApiException=_ApiException, AppsV1Api=Apps))
    monkeypatch.setattr(k8s.time, "sleep", lambda s: None)
    k8s.escalar_metabase(0, imprimir=lambda *a: None)
    assert chamadas == [("metabase", 0)] and next(restantes, None) is None   # consumiu as 3 consultas


def test_escalar_metabase_religar_nao_espera(monkeypatch):
    class Apps:
        def patch_namespaced_deployment_scale(self, nome, ns, corpo):
            self.replicas = corpo["spec"]["replicas"]

        def read_namespaced_deployment(self, *a):
            raise AssertionError("religar não deve esperar")
    monkeypatch.setattr(k8s, "_clientes", lambda: types.SimpleNamespace(ApiException=_ApiException, AppsV1Api=Apps))
    k8s.escalar_metabase(1, imprimir=lambda *a: None)


def test_escalar_metabase_sem_metabase_instalado_nao_falha(monkeypatch):
    class Apps:
        def patch_namespaced_deployment_scale(self, *a):
            raise _ApiException(404)
    monkeypatch.setattr(k8s, "_clientes", lambda: types.SimpleNamespace(ApiException=_ApiException, AppsV1Api=Apps))
    k8s.escalar_metabase(0, imprimir=lambda *a: None)


# --- Estrutura do DAG ---------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def dag_fonte():
    return (RAIZ / "airflow/dags/olist_pipeline.py").read_text(encoding="utf-8")


def test_dag_tem_sintaxe_valida_e_a_ordem_das_etapas_e_a_do_pipeline(dag_fonte):
    arvore = ast.parse(dag_fonte)
    lista = next(n.value for n in ast.walk(arvore) if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "ETAPAS_SPARK")
    assert [e.value for e in lista.elts] == ETAPAS


def test_dag_nunca_roda_dois_pipelines_ao_mesmo_tempo_e_nao_recupera_o_passado(dag_fonte):
    assert "max_active_runs=1" in dag_fonte and "catchup=False" in dag_fonte
    assert 'schedule="0 3 * * *"' in dag_fonte


def test_dag_religa_o_metabase_mesmo_com_falha_e_tem_o_parametro_de_pausa(dag_fonte):
    assert 'trigger_rule="all_done"' in dag_fonte and ".as_teardown(setups=inicio)" in dag_fonte
    assert '"pausar_metabase": Param(True' in dag_fonte


def test_dag_so_importa_o_airflow_pelo_sdk_e_o_modulo_auxiliar(dag_fonte):
    imports = [n for n in ast.walk(ast.parse(dag_fonte)) if isinstance(n, (ast.Import, ast.ImportFrom))]
    nomes = {(n.module if isinstance(n, ast.ImportFrom) else n.names[0].name) for n in imports}
    assert nomes == {"pendulum", "airflow.sdk", "olist_k8s"}


# --- Configuração ----------------------------------------------------------------------------------------

def test_rbac_do_airflow_so_permite_o_que_o_pipeline_precisa():
    docs = list(yaml.safe_load_all((RAIZ / "k8s/base/airflow/rbac.yaml").read_text(encoding="utf-8")))
    papel = next(d for d in docs if d["kind"] == "Role")
    recursos = {(g, r) for regra in papel["rules"] for g in regra["apiGroups"] for r in regra["resources"]}
    assert recursos == {("sparkoperator.k8s.io", "sparkapplications"), ("batch", "jobs"), ("", "pods"), ("", "pods/log"), ("", "configmaps"),
                        ("apps", "deployments"), ("apps", "deployments/scale")}
    metabase = next(r for r in papel["rules"] if "apps" in r["apiGroups"])
    assert metabase["resourceNames"] == ["metabase"] and set(metabase["verbs"]) == {"get", "patch"}   # só o Metabase, sem criar nem apagar
    cm = next(r for r in papel["rules"] if "configmaps" in r["resources"])
    assert cm["resourceNames"] == ["imagens"] and cm["verbs"] == ["get"]
    assert not any("secrets" in r["resources"] for r in papel["rules"])


@pytest.mark.parametrize("script", ["airflow.ps1", "airflow.sh"])
def test_instalacao_do_airflow_nao_usa_wait_do_helm_e_espera_os_pods_depois(script):
    """Regressão: a migração do banco é um hook post-install; com `helm --wait` uma instalação nova nunca termina."""
    linhas = (RAIZ / "scripts" / script).read_text(encoding="utf-8-sig").splitlines()
    codigo = "\n".join(l for l in linhas if not l.lstrip().startswith("#"))
    inicio = codigo.index("apache-airflow/airflow")
    assert "--wait" not in codigo[inicio:]
    assert "rollout" in codigo[inicio:] and "airflow-scheduler" in codigo[inicio:]


def test_scripts_sh_estao_no_git_com_permissao_de_execucao():
    """Regressão: criados no Windows, entravam como 100644 e davam "Permission denied" no Linux e no macOS."""
    try:
        saida = subprocess.run(["git", "ls-files", "-s", "scripts/*.sh"], cwd=RAIZ, capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("sem git ou fora de um repositório")
    modos = {l.split("\t")[1]: l.split()[0] for l in saida.splitlines()}
    assert modos and all(m == "100755" for m in modos.values()), modos


def test_helm_do_airflow_e_enxuto_e_nao_guarda_senha():
    v = yaml.safe_load((RAIZ / "helm/airflow-values.yaml").read_text(encoding="utf-8"))
    assert v["executor"] == "LocalExecutor"
    assert all(v[c]["enabled"] is False for c in ("postgresql", "redis", "statsd", "triggerer", "flower", "pgbouncer"))
    assert "pass" not in v["data"]["metadataConnection"]
    assert "password" not in v["createUserJob"]["defaultUser"]
