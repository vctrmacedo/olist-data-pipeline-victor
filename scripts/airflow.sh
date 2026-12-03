#!/usr/bin/env bash
# Instala (ou atualiza) o Airflow no cluster e publica o DAG do pipeline. Pode ser repetido: nada é duplicado.
#   1. Gera os Secrets do Airflow (só na primeira vez).
#   2. Cria o banco e o usuário "airflow" no Postgres.
#   3. Constrói as imagens do Spark e da coleta e registra as tags (o DAG lê de lá qual imagem usar).
#   4. Publica o DAG e os manifestos dos jobs (ConfigMaps) e as permissões (RBAC).
#   5. Instala o Airflow com o Helm. Se o DAG mudou, os pods reiniciam sozinhos (hash do DAG em anotação).
# Precisa do cluster no ar (./scripts/subir.sh) e da API instalada.
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CTX=kind-olist
NS=olist
AIRFLOW_VER='1.22.0'
k() { kubectl --context "$CTX" -n "$NS" "$@"; }
passo() { printf '\n==> %s\n' "$1"; }
erro()  { printf 'ERRO: %s\n' "$1" >&2; exit 1; }
novo_segredo() { LC_ALL=C tr -dc 'a-km-zA-HJ-NP-Z2-9' </dev/urandom | head -c 24 || true; }
ler_segredo() { k get secret "$1" -o "jsonpath={.data.$2}" | base64 -d; }

k get deployment api >/dev/null 2>&1 || erro 'O cluster ou a API não estão no ar. Rode ./scripts/subir.sh primeiro.'

# --- 1. Secrets ---
passo 'Secrets do Airflow'
if k get secret airflow-credentials >/dev/null 2>&1; then
  echo 'Secret airflow-credentials já existe (mantido).'
else
  fernet="$(head -c 32 /dev/urandom | base64 | tr '+/' '-_' | tr -d '\n')"   # chave Fernet: base64 "url-safe" de 32 bytes
  k create secret generic airflow-credentials \
    --from-literal=db-password="$(novo_segredo)" --from-literal=fernet-key="$fernet" \
    --from-literal=api-secret-key="$(novo_segredo)" --from-literal=jwt-secret="$(novo_segredo)" \
    --from-literal=admin-password="$(novo_segredo)A1a" >/dev/null
  echo 'Secret airflow-credentials criado.'
fi

# --- 2. Banco do Airflow no Postgres ---
passo 'Banco e usuário do Airflow (Postgres)'
k delete job airflow-db --ignore-not-found
k apply -f "$RAIZ/k8s/base/airflow/db.yaml"
if ! k wait --for=condition=complete job/airflow-db --timeout=300s; then
  k logs job/airflow-db || true
  erro 'O Job airflow-db não terminou com sucesso (veja o log acima).'
fi

# --- 3. Imagens (o DAG lê as tags do ConfigMap "imagens") ---
passo 'Imagens do Spark e da coleta'
"$RAIZ/scripts/spark.sh" imagem
"$RAIZ/scripts/coletar.sh" --so-imagem

# --- 4. DAG, manifestos e permissões ---
passo 'DAG, manifestos dos jobs e permissões'
k delete configmap airflow-dags airflow-manifestos --ignore-not-found
k create configmap airflow-dags --from-file="$RAIZ/airflow/dags/olist_pipeline.py" --from-file="$RAIZ/airflow/dags/olist_k8s.py"
k create configmap airflow-manifestos --from-file="$RAIZ/k8s/base/spark" --from-file=coleta-job.yaml="$RAIZ/k8s/base/coleta/job.yaml"
k apply -f "$RAIZ/k8s/base/airflow/rbac.yaml"
# Hash do DAG: vira anotação nos pods, que reiniciam quando o DAG muda (arquivos montados com subPath não se atualizam sozinhos).
if command -v sha256sum >/dev/null 2>&1; then hasher=(sha256sum); else hasher=(shasum -a 256); fi
hash="$(cat "$RAIZ/airflow/dags/olist_pipeline.py" "$RAIZ/airflow/dags/olist_k8s.py" | tr -d '\r' | "${hasher[@]}" | cut -c1-12)"

# --- 5. Helm ---
# SEM --wait no Helm: a migração do banco roda num hook post-install, e os pods só ficam prontos depois dela.
# Com --wait o Helm esperaria os pods antes de rodar o hook, e numa instalação nova nada andaria.
passo 'Airflow (Helm; a primeira vez baixa a imagem, que é grande)'
helm repo add apache-airflow https://airflow.apache.org --force-update >/dev/null
helm upgrade --install airflow apache-airflow/airflow --version "$AIRFLOW_VER" \
  --kube-context "$CTX" -n "$NS" -f "$RAIZ/helm/airflow-values.yaml" \
  --set-string "data.metadataConnection.pass=$(ler_segredo airflow-credentials db-password)" \
  --set-string "createUserJob.defaultUser.password=$(ler_segredo airflow-credentials admin-password)" \
  --set-string "scheduler.podAnnotations.dags-hash=$hash" --set-string "dagProcessor.podAnnotations.dags-hash=$hash" \
  --timeout 15m
for recurso in statefulset/airflow-scheduler deployment/airflow-dag-processor deployment/airflow-api-server; do
  if ! k rollout status "$recurso" --timeout=900s; then
    k get pods
    erro "O Airflow não ficou pronto ($recurso). Veja os pods acima e o log com: kubectl -n $NS logs $recurso"
  fi
done

printf '\nAirflow pronto: http://127.0.0.1:8080   (usuário admin; senha em ./scripts/credenciais.sh)\n'
echo 'O DAG olist_pipeline nasce PAUSADO: ative-o na tela para o agendamento diário (03:00) ou use "Trigger" para rodar agora.'
