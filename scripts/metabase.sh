#!/usr/bin/env bash
# (Re)configura o Metabase: conexão com a Gold, perguntas e painel. Pode ser repetido: nada é duplicado.
# Precisa do Metabase instalado (./scripts/subir.sh) e das tabelas da Gold (./scripts/spark.sh rodar todos).
set -euo pipefail

RAIZ="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CTX=kind-olist
NS=olist
k() { kubectl --context "$CTX" -n "$NS" "$@"; }
passo() { printf '\n==> %s\n' "$1"; }
erro()  { printf 'ERRO: %s\n' "$1" >&2; exit 1; }

k get deployment metabase >/dev/null 2>&1 || erro 'O Metabase não está instalado. Rode ./scripts/subir.sh primeiro.'

passo 'Configurando o Metabase (Job metabase-setup)'
k delete configmap bi-config --ignore-not-found >/dev/null
k create configmap bi-config --from-file="$RAIZ/bi/configurar_metabase.py" --from-file="$RAIZ/bi/paineis.py" >/dev/null
k delete job metabase-setup --ignore-not-found >/dev/null
k apply -f "$RAIZ/k8s/base/metabase/setup.yaml" >/dev/null

for _ in $(seq 1 60); do k logs job/metabase-setup --tail=1 >/dev/null 2>&1 && break; sleep 2; done
k logs -f job/metabase-setup || true
if ! k wait --for=condition=complete job/metabase-setup --timeout=60s >/dev/null 2>&1; then
  k describe job/metabase-setup | tail -15 || true
  erro 'A configuração do Metabase não terminou com sucesso (veja o log acima).'
fi
echo
echo 'Metabase pronto: http://127.0.0.1:3000   (login: ./scripts/credenciais.sh)'
