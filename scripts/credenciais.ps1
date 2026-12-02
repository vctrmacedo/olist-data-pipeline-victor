<#
.SYNOPSIS
  Mostra as senhas geradas na subida (para DBeaver e para o console do MinIO).
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

function Ler-Secret([string]$Nome, [string]$Chave) {
    $b64 = & kubectl --context kind-olist -n olist get secret $Nome -o "jsonpath={.data.$Chave}"
    if ($LASTEXITCODE -ne 0 -or -not $b64) { throw "Não consegui ler $Nome/$Chave. O cluster está no ar? (.\scripts\subir.ps1)" }
    return [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($b64))
}

Write-Host 'Postgres'
Write-Host '  host: 127.0.0.1   porta: 5432   banco: olist   usuário: postgres'
Write-Host "  senha: $(Ler-Secret 'postgres-credentials' 'postgres-password')"
Write-Host 'MinIO'
Write-Host '  console: http://127.0.0.1:9001   API S3: http://127.0.0.1:9000'
Write-Host "  usuário: $(Ler-Secret 'minio-credentials' 'rootUser')"
Write-Host "  senha:   $(Ler-Secret 'minio-credentials' 'rootPassword')"
Write-Host 'Metabase'
Write-Host '  endereço: http://127.0.0.1:3000'
Write-Host "  e-mail: admin@olist.local"
Write-Host "  senha:  $(Ler-Secret 'metabase-credentials' 'admin-password')"
Write-Host 'Metabase lendo a Gold (usuário só de leitura do Postgres, já configurado no Metabase)'
Write-Host "  usuário: bi_leitor   senha: $(Ler-Secret 'metabase-credentials' 'bi-password')"
Write-Host 'Airflow (scheduler do pipeline)'
Write-Host '  endereço: http://127.0.0.1:8080'
Write-Host '  usuário: admin'
Write-Host "  senha:   $(Ler-Secret 'airflow-credentials' 'admin-password')"
