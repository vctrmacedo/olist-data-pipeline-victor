#!/usr/bin/env bash
# Sobe o ambiente completo do projeto num cluster kind local. Pode ser repetido sem quebrar nada.
#   1. Confere os pré-requisitos (Docker ligado, kind, kubectl e Helm).
#   2. Cria o cluster kind "olist" (se ainda não existir).
#   3. Gera os Secrets com senhas aleatórias (só na primeira vez; nada vai para o Git).
#   4. Instala Postgres e MinIO com Helm (versões fixadas) e cria o bucket "datalake".
#   5. Aplica os scripts de sql/ no Postgres.
#   6. Constrói a API Olist e a coloca no cluster.
#   7. Roda a coleta (API -> schema raw), a menos que use --sem-coleta.
#   8. Roda o pipeline Spark (Bronze, Silver, Gold e a qualidade entre elas), a menos que use --sem-coleta ou --sem-pipeline.
#   9. Instala o Metabase (depois do pipeline, para o pico de memória não somar com o Spark) e configura a conexão com a Gold, as perguntas e o painel.
#   10. Instala o Airflow (scheduler do pipeline) e publica o DAG, a menos que use --sem-airflow.
set -euo pipefail

SEM_COLETA=0
SEM_PIPELINE=0
SEM_AIRFLOW=0
for arg in "$@"; do
  case "$arg" in
    --sem-coleta) SEM_COLETA=1 ;;
    --sem-pipeline) SEM_PIPELINE=1 ;;
    --sem-airflow) SEM_AIRFLOW=1 ;;
    *) echo "ERRO: opção desconhecida: $arg (use --sem-coleta, --sem-pipeline ou --sem-airflow)" >&2; exit 1 ;;
  esac
done

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER=olist
CTX="kind-${CLUSTER}"
NS=olist
PG_CHART='oci://registry-1.docker.io/cloudpirates/postgres'
PG_VER='0.22.1'
MINIO_VER='5.4.0'
SPARK_OP_VER='2.6.0'
METABASE_VER='2.27.8'
PORTAS=(5432 9000 9001 8000 3000 8080)

passo() { printf '\n==> %s\n' "$1"; }
erro()  { printf 'ERRO: %s\n' "$1" >&2; exit 1; }
k()     { kubectl --context "$CTX" -n "$NS" "$@"; }

novo_segredo() { LC_ALL=C tr -dc 'a-km-zA-HJ-NP-Z2-9' </dev/urandom | head -c 24 || true; }

garantir_secret() {  # $1 = nome; demais = chave=valor
  local nome="$1"; shift
  if k get secret "$nome" >/dev/null 2>&1; then
    echo "Secret $nome já existe (mantido)."; return
  fi
  local args=() par
  for par in "$@"; do args+=("--from-literal=$par"); done
  k create secret generic "$nome" "${args[@]}" >/dev/null
  echo "Secret $nome criado."
}

# --- 1. Pré-requisitos ---
passo 'Conferindo pré-requisitos'
faltam=()
for c in docker kind kubectl helm; do command -v "$c" >/dev/null 2>&1 || faltam+=("$c"); done
[ ${#faltam[@]} -eq 0 ] || erro "Faltam programas no PATH: ${faltam[*]}"
docker info >/dev/null 2>&1 || erro 'O Docker não está respondendo. Ligue o Docker e rode de novo.'
echo 'Docker, kind, kubectl e Helm: ok.'

DADOS_DIR="$RAIZ/api/dados"
[ -f "$DADOS_DIR/olist_orders_dataset.csv" ] || \
  echo "AVISO: os CSVs da Olist não estão em $DADOS_DIR. O cluster sobe, mas a API (fase 2) vai precisar deles." >&2

# --- 2. Cluster ---
passo "Cluster kind '$CLUSTER'"
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  echo 'Cluster já existe (mantido).'
else
  for p in "${PORTAS[@]}"; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
      erro "A porta $p já está em uso neste computador. Libere-a e rode de novo."
    fi
  done
  # No Git Bash (Windows), kind precisa do caminho no formato C:/...
  dados="$(cd "$DADOS_DIR" && { pwd -W 2>/dev/null || pwd; })"
  tmp="$(mktemp)"
  trap 'rm -f "$tmp"' EXIT
  sed "s|__DADOS_DIR__|${dados}|" "$RAIZ/kind-config.yaml" > "$tmp"
  kind create cluster --config "$tmp"
fi
kubectl --context "$CTX" wait --for=condition=Ready node --all --timeout=180s

# --- 3. Namespace e Secrets ---
passo 'Namespace e Secrets'
kubectl --context "$CTX" get namespace "$NS" >/dev/null 2>&1 || kubectl --context "$CTX" create namespace "$NS"
garantir_secret postgres-credentials "postgres-password=$(novo_segredo)"
garantir_secret minio-credentials 'rootUser=olist' "rootPassword=$(novo_segredo)"
# O Metabase tem o próprio banco e usuário no Postgres, e um usuário só de leitura (bi_leitor) para a Gold.
garantir_secret metabase-credentials 'db-user=metabase' "db-password=$(novo_segredo)" "encryption-key=$(novo_segredo)" \n  "bi-password=$(novo_segredo)" "admin-password=$(novo_segredo)A1a"

# --- 4. Serviços de terceiros (Helm) ---
passo 'Postgres (Helm)'
helm upgrade --install postgres "$PG_CHART" --version "$PG_VER" \
  --kube-context "$CTX" -n "$NS" -f "$RAIZ/helm/postgres-values.yaml" --wait --timeout 10m

passo 'MinIO (Helm)'
helm repo add minio https://charts.min.io/ --force-update >/dev/null
helm upgrade --install minio minio/minio --version "$MINIO_VER" \
  --kube-context "$CTX" -n "$NS" -f "$RAIZ/helm/minio-values.yaml" --wait --timeout 10m

passo 'Spark Operator (Helm)'
helm repo add spark-operator https://kubeflow.github.io/spark-operator --force-update >/dev/null
helm upgrade --install spark-operator spark-operator/spark-operator --version "$SPARK_OP_VER" \
  --kube-context "$CTX" -n "$NS" -f "$RAIZ/helm/spark-operator-values.yaml" --wait --timeout 10m

# --- 5. Scripts SQL ---
passo 'Scripts SQL (config, schema raw e schema gold)'
k delete configmap sql-init --ignore-not-found
k create configmap sql-init --from-file="$RAIZ/sql"
k delete job init-db --ignore-not-found
k apply -k "$RAIZ/k8s/base/init-db"
if ! k wait --for=condition=complete job/init-db --timeout=300s; then
  k logs job/init-db || true
  erro 'O Job init-db não terminou com sucesso (veja o log acima).'
fi
k logs job/init-db

# --- 6. API Olist ---
# A tag da imagem é um hash do código: só reconstrói e recarrega quando algo muda.
passo 'API Olist (imagem e Deployment)'
if command -v sha256sum >/dev/null 2>&1; then hasher=(sha256sum); else hasher=(shasum -a 256); fi
tag="$(cat "$RAIZ/api/main.py" "$RAIZ/api/requirements.txt" "$RAIZ/api/Dockerfile" "$RAIZ/api/mapas/brasil-estados.geojson" | tr -d '\r' | "${hasher[@]}" | cut -c1-12)"
imagem="olist-api:$tag"
docker build -t "$imagem" "$RAIZ/api"
if ! docker exec "${CLUSTER}-control-plane" sh -c "crictl images | grep -q 'olist-api.*$tag'" >/dev/null 2>&1; then
  kind load docker-image "$imagem" --name "$CLUSTER"
fi
kubectl kustomize "$RAIZ/k8s/base/api" | sed "s|olist-api:local|$imagem|" | k apply -f -
if ! k rollout status deployment/api --timeout=300s; then
  k logs deployment/api --tail=30 || true
  erro 'A API não ficou pronta (veja o log acima).'
fi
echo "API pronta: $imagem"

# --- 7. Coleta ---
if [ "$SEM_COLETA" -eq 1 ]; then
  echo 'Coleta pulada (--sem-coleta). Para rodar depois: ./scripts/coletar.sh'
else
  "$RAIZ/scripts/coletar.sh"
fi

# --- 8. Pipeline Spark: Bronze -> Silver -> qualidade -> Gold -> qualidade ---
# Para no primeiro erro (inclusive de qualidade): dado ruim não chega ao BI.
if [ "$SEM_COLETA" -eq 1 ] || [ "$SEM_PIPELINE" -eq 1 ]; then
  echo 'Pipeline pulado. Para rodar depois: ./scripts/spark.sh rodar todos'
  echo 'Depois do pipeline, configure o Metabase: ./scripts/metabase.sh'
else
  "$RAIZ/scripts/spark.sh" rodar todos

fi

# --- 9. Metabase (banco, usuários e Helm) ---
# Instalado DEPOIS do pipeline: o Spark e o Metabase juntos passam de 4,9 GiB no nó do kind (medido), então o
# Metabase só entra quando os jobs do Spark já terminaram. Precisa do schema gold (scripts SQL).
passo 'Metabase (banco, usuários e Helm)'
k delete job metabase-db --ignore-not-found
k apply -f "$RAIZ/k8s/base/metabase/db.yaml"
if ! k wait --for=condition=complete job/metabase-db --timeout=300s; then
  k logs job/metabase-db || true
  erro 'O Job metabase-db não terminou com sucesso (veja o log acima).'
fi
helm repo add pmint93 https://pmint93.github.io/helm-charts --force-update >/dev/null
helm upgrade --install metabase pmint93/metabase --version "$METABASE_VER"   --kube-context "$CTX" -n "$NS" -f "$RAIZ/helm/metabase-values.yaml" --wait --timeout 10m

if [ "$SEM_COLETA" -eq 0 ] && [ "$SEM_PIPELINE" -eq 0 ]; then
  # --- 10. Metabase: conexão com a Gold, perguntas e painel (precisa das tabelas da Gold) ---
  "$RAIZ/scripts/metabase.sh"
fi

# --- 11. Airflow: scheduler do pipeline (o DAG nasce pausado) ---
if [ "$SEM_AIRFLOW" -eq 1 ]; then
  echo 'Airflow pulado (--sem-airflow). Para instalar depois: ./scripts/airflow.sh'
else
  "$RAIZ/scripts/airflow.sh"
fi

# --- Pronto ---
passo 'Ambiente no ar'
cat <<'EOF'
Postgres        127.0.0.1:5432   banco: olist   usuário do banco: postgres
MinIO (S3)      http://127.0.0.1:9000
MinIO (console) http://127.0.0.1:9001   usuário do MinIO: olist
API Olist       http://127.0.0.1:8000/docs
Metabase        http://127.0.0.1:3000   (login em ./scripts/credenciais.sh)
Airflow         http://127.0.0.1:8080   (login em ./scripts/credenciais.sh)
Senhas          ./scripts/credenciais.sh
Derrubar tudo   ./scripts/derrubar.sh
EOF
