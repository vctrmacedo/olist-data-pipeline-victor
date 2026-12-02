#!/usr/bin/env bash
# Apaga o cluster kind "olist". Atenção: apagar o cluster apaga também os dados (Postgres e MinIO).
set -euo pipefail

command -v kind >/dev/null 2>&1 || { echo 'ERRO: o kind não está no PATH.' >&2; exit 1; }

if kind get clusters 2>/dev/null | grep -qx olist; then
  kind delete cluster --name olist
  echo 'Cluster "olist" apagado. Para recriar: ./scripts/subir.sh'
else
  echo 'O cluster "olist" não existe. Nada a fazer.'
fi
