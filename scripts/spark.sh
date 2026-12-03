#!/usr/bin/env bash
# Testes e jobs PySpark. A imagem olist-spark traz o Java e o PySpark: nada disso é instalado no seu computador.
#   ./scripts/spark.sh testar            roda os testes de tests/spark dentro da imagem (usa Postgres e MinIO, se estiverem no ar)
#   ./scripts/spark.sh rodar <job>       roda um job como SparkApplication e acompanha o log
#   ./scripts/spark.sh rodar todos       o pipeline inteiro, em sequência, parando no primeiro erro
#   ./scripts/spark.sh imagem            só constrói a imagem, carrega no cluster e registra a tag (o Airflow usa isso)
# Jobs (arquivos de k8s/base/spark): bronze, silver, qualidade-silver, gold, qualidade-gold.
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER=olist
CTX="kind-${CLUSTER}"
NS=olist
k() { kubectl --context "$CTX" -n "$NS" "$@"; }
passo() { printf '\n==> %s\n' "$1"; }
erro()  { printf 'ERRO: %s\n' "$1" >&2; exit 1; }

ACAO="${1:-}"
JOB="${2:-}"
case "$ACAO" in testar|rodar|imagem) ;; *) erro "Uso: ./scripts/spark.sh testar | rodar <job|todos> | imagem" ;; esac

segredo() { k get secret "$1" -o "jsonpath={.data.$2}" | base64 -d; }

# Registra a tag da imagem no ConfigMap "imagens": é de lá que o Airflow lê qual imagem usar nos jobs.
registrar_imagem() {  # $1 = chave, $2 = imagem
  k get configmap imagens >/dev/null 2>&1 || k create configmap imagens >/dev/null
  k patch configmap imagens --type merge -p "{\"data\":{\"$1\":\"$2\"}}" >/dev/null
}

# --- Imagem: a tag é um hash do código, então só reconstrói quando algo muda ---
construir_imagem() {  # $1 = 1 para carregar no cluster
  local hasher tag arquivos
  if command -v sha256sum >/dev/null 2>&1; then hasher=(sha256sum); else hasher=(shasum -a 256); fi
  arquivos=$(cd "$RAIZ/spark" && ls | LC_ALL=C sort | grep -E '\.(py|txt)$|^Dockerfile$')
  tag="$(cd "$RAIZ/spark" && for f in $arquivos; do tr -d '\r' < "$f"; done | "${hasher[@]}" | cut -c1-12)"
  IMAGEM="olist-spark:$tag"
  docker build -t "$IMAGEM" "$RAIZ/spark" >&2
  if [ "${1:-0}" = 1 ] && ! docker exec "${CLUSTER}-control-plane" sh -c "crictl images | grep -q 'olist-spark.*$tag'" >/dev/null 2>&1; then
    passo 'Carregando a imagem no cluster (a imagem do Spark é grande; pode levar alguns minutos)'
    kind load docker-image "$IMAGEM" --name "$CLUSTER"
  fi
  if [ "${1:-0}" = 1 ]; then registrar_imagem spark "$IMAGEM"; fi
}

if [ "$ACAO" = imagem ]; then
  passo 'Imagem do Spark'
  construir_imagem 1
  exit 0
fi

if [ "$ACAO" = testar ]; then
  passo 'Imagem do Spark'
  construir_imagem 0
  envs=(--add-host=host.docker.internal:host-gateway)
  if kubectl --context "$CTX" get namespace "$NS" >/dev/null 2>&1; then
    echo 'Cluster no ar: os testes "com serviços" (Postgres e MinIO) também vão rodar.'
    envs+=(-e "PGPASSWORD=$(segredo postgres-credentials postgres-password)"
           -e "MINIO_USER=$(segredo minio-credentials rootUser)" -e "MINIO_PASSWORD=$(segredo minio-credentials rootPassword)"
           -e PGHOST=host.docker.internal -e PGPORT=5432 -e PGDATABASE=olist -e PGUSER=postgres
           -e MINIO_ENDPOINT=http://host.docker.internal:9000)
  else
    echo 'AVISO: cluster fora do ar: só os testes sem serviços vão rodar.' >&2
  fi
  passo 'Testes (dentro da imagem)'
  docker run --rm -v "$RAIZ:/work:ro" -w /work "${envs[@]}" "$IMAGEM" python3 -m pytest tests/spark -q -p no:cacheprovider
  exit 0
fi

# --- rodar ---
[ -n "$JOB" ] || erro 'Informe o job: ./scripts/spark.sh rodar bronze (ou "todos" para o pipeline inteiro)'

# O pipeline inteiro, na ordem. A qualidade da Silver vem ANTES da Gold: dado ruim não chega ao BI.
PIPELINE=(bronze silver qualidade-silver gold qualidade-gold)
if [ "$JOB" = todos ]; then JOBS=("${PIPELINE[@]}"); else JOBS=("$JOB"); fi
for j in "${JOBS[@]}"; do
  [ -f "$RAIZ/k8s/base/spark/$j.yaml" ] || erro "Não existe o job '$j' (esperado: k8s/base/spark/$j.yaml)."
done
k get crd sparkapplications.sparkoperator.k8s.io >/dev/null 2>&1 || erro 'O Spark Operator não está instalado. Rode ./scripts/subir.sh primeiro.'

rodar_job() {  # $1 = nome do job
  local nome="$1" driver="$1-driver" estado=''
  passo "Job '$nome' (SparkApplication)"
  k delete sparkapplication "$nome" --ignore-not-found --wait=true >/dev/null 2>&1 || true
  # O pod driver antigo some depois do SparkApplication; criar o novo antes disso falha ("driver pod already exist").
  k wait --for=delete "pod/$driver" --timeout=180s >/dev/null 2>&1 || true
  sed "s|olist-spark:local|$IMAGEM|" "$RAIZ/k8s/base/spark/$nome.yaml" | k apply -f -

  for _ in $(seq 1 90); do k get pod "$driver" >/dev/null 2>&1 && break; sleep 2; done
  k get pod "$driver" >/dev/null 2>&1 || { k describe sparkapplication "$nome" || true; erro "O driver '$driver' não foi criado."; }
  for _ in $(seq 1 60); do k logs "$driver" --tail=1 >/dev/null 2>&1 && break; sleep 2; done
  k logs -f "$driver" || true

  # O estado final chega ao SparkApplication alguns segundos depois do fim do log.
  for _ in $(seq 1 30); do
    estado="$(k get sparkapplication "$nome" -o 'jsonpath={.status.applicationState.state}' 2>/dev/null || true)"
    case "$estado" in COMPLETED|FAILED|SUBMISSION_FAILED) break ;; esac
    sleep 2
  done
  if [ "$estado" != COMPLETED ]; then
    k describe sparkapplication "$nome" || true
    erro "O job '$nome' terminou como '${estado:-desconhecido}' (veja o log acima). O pipeline foi interrompido."
  fi
  printf "\nJob '%s' concluído.\n" "$nome"
}

passo 'Imagem do Spark'
construir_imagem 1
for j in "${JOBS[@]}"; do rodar_job "$j"; done
if [ "${#JOBS[@]}" -gt 1 ]; then printf '\nPipeline concluído: %s.\n' "${JOBS[*]}"; fi
