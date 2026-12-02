<#
.SYNOPSIS
  Apaga o cluster kind "olist". Atenção: apagar o cluster apaga também os dados (Postgres e MinIO).
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

if (-not (Get-Command kind -ErrorAction SilentlyContinue)) { throw 'O kind não está no PATH.' }

$existentes = & kind get clusters
if ($existentes -contains 'olist') {
    & kind delete cluster --name olist
    if ($LASTEXITCODE -ne 0) { throw 'Não foi possível apagar o cluster.' }
    Write-Host 'Cluster "olist" apagado. Para recriar: .\scripts\subir.ps1'
} else {
    Write-Host 'O cluster "olist" não existe. Nada a fazer.'
}
