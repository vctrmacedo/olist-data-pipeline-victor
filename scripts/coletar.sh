#!/usr/bin/env bash
# Roda a coleta (API -> schema raw do Postgres) como um Job no cluster. Pode ser repetido: não duplica dados.
#   ./scripts/coletar.sh [--tabelas pedidos,itens] [--data-inicio AAAA-MM-DD] [--data-fim AAAA-MM-DD] [--tamanho 1000]
#   ./scripts/coletar.sh --so-imagem   só constrói a imagem, carrega no cluster e registra a tag (o Airflow usa isso)
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER=olist
CTX="kind-${CLUSTER}"
NS=olist
k() { kubectl --context "$CTX" -n "$NS" "$@"; }
passo() { printf '\n==> %s\n' "$1"; }
erro()  { printf 'ERRO: %s\n' "$1" >&2; exit 1; }

TABELAS=''; DATA_INICIO=''; DATA_FIM=''; TAMANHO=''; SO_IMAGEM=0
while [ $# -gt 0 ]; do
  case "$1" in
    --tabelas)     TABELAS="${2:?valor ausente}"; shift 2 ;;
    --data-inicio) DATA_INICIO="${2:?valor ausente}"; shift 2 ;;
    --data-fim)    DATA_FIM="${2:?valor ausente}"; shift 2 ;;
    --tamanho)     TAMANHO="${2:?valor ausente}"; shift 2 ;;
    --so-imagem)   SO_IMAGEM=1; shift ;;
    *) erro "opção desconhecida: $1" ;;
  esac
done

kubectl --context "$CTX" get namespace "$NS" >/dev/null 2>&1 || erro "O cluster '$CLUSTER' não está no ar. Rode ./scripts/subir.sh primeiro."
k get deployment api >/dev/null 2>&1 || erro 'A API não está instalada no cluster. Rode ./scripts/subir.sh primeiro.'

# Registra a tag da imagem no ConfigMap "imagens": é de lá que o Airflow lê qual imagem usar nos jobs.
registrar_imagem() {  # $1 = chave, $2 = imagem
  k get configmap imagens >/dev/null 2>&1 || k create configmap imagens >/dev/null
  k patch configmap imagens --type merge -p "{\"data\":{\"$1\":\"$2\"}}" >/dev/null
}

# --- Imagem (a tag é um hash do código: só reconstrói e recarrega quando algo muda) ---
passo 'Imagem da coleta'
if command -v sha256sum >/dev/null 2>&1; then hasher=(sha256sum); else hasher=(shasum -a 256); fi
tag="$(cat "$RAIZ/coleta/coletar.py" "$RAIZ/coleta/requirements.txt" "$RAIZ/coleta/Dockerfile" | tr -d '\r' | "${hasher[@]}" | cut -c1-12)"
imagem="olist-coleta:$tag"
docker build -t "$imagem" "$RAIZ/coleta"
if ! docker exec "${CLUSTER}-control-plane" sh -c "crictl images | grep -q 'olist-coleta.*$tag'" >/dev/null 2>&1; then
  kind load docker-image "$imagem" --name "$CLUSTER"
fi
registrar_imagem coleta "$imagem"
[ "$SO_IMAGEM" -eq 1 ] && exit 0

# --- Job ---
passo 'Job de coleta'
k delete job coleta --ignore-not-found
kubectl kustomize "$RAIZ/k8s/base/coleta" \
  | sed -e "s|olist-coleta:local|$imagem|" -e "s|__TABELAS__|$TABELAS|" -e "s|__DATA_INICIO__|$DATA_INICIO|" \
        -e "s|__DATA_FIM__|$DATA_FIM|" -e "s|__TAMANHO__|$TAMANHO|" \
  | k apply -f -

# Acompanha o log até o fim (repete enquanto o container ainda está iniciando).
for _ in $(seq 1 60); do k logs job/coleta --tail=1 >/dev/null 2>&1 && break; sleep 2; done
k logs -f job/coleta || true
if ! k wait --for=condition=complete job/coleta --timeout=60s; then
  k describe job/coleta || true
  erro 'A coleta não terminou com sucesso (veja o log acima).'
fi
echo
echo 'Coleta concluída. Resumo em controle_coleta (DBeaver: banco olist, tabela public.controle_coleta).'
