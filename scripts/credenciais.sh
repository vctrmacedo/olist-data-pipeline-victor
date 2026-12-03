#!/usr/bin/env bash
# Mostra as senhas geradas na subida (para DBeaver e para o console do MinIO).
set -euo pipefail

ler() {  # $1 = secret, $2 = chave
  local v
  v="$(kubectl --context kind-olist -n olist get secret "$1" -o "jsonpath={.data.$2}")" || true
  [ -n "$v" ] || { echo "ERRO: não consegui ler $1/$2. O cluster está no ar? (./scripts/subir.sh)" >&2; exit 1; }
  printf '%s' "$v" | base64 -d
}

echo 'Postgres'
echo '  host: 127.0.0.1   porta: 5432   banco: olist   usuário: postgres'
echo "  senha: $(ler postgres-credentials postgres-password)"
echo 'MinIO'
echo '  console: http://127.0.0.1:9001   API S3: http://127.0.0.1:9000'
echo "  usuário: $(ler minio-credentials rootUser)"
echo "  senha:   $(ler minio-credentials rootPassword)"
echo 'Metabase'
echo '  endereço: http://127.0.0.1:3000'
echo '  e-mail: admin@olist.local'
echo "  senha:  $(ler metabase-credentials admin-password)"
echo 'Metabase lendo a Gold (usuário só de leitura do Postgres, já configurado no Metabase)'
echo "  usuário: bi_leitor   senha: $(ler metabase-credentials bi-password)"
echo 'Airflow (scheduler do pipeline)'
echo '  endereço: http://127.0.0.1:8080'
echo '  usuário: admin'
echo "  senha:   $(ler airflow-credentials admin-password)"
