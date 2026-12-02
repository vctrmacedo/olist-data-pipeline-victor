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
