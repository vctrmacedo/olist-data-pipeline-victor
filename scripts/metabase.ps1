<#
.SYNOPSIS
  (Re)configura o Metabase: conexão com a Gold, perguntas e painel. Pode ser repetido: nada é duplicado.
.DESCRIPTION
  Precisa do Metabase instalado (.\scripts\subir.ps1) e das tabelas da Gold (.\scripts\spark.ps1 -Acao rodar -Job todos).
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

$Raiz = Split-Path -Parent $PSScriptRoot
$Ctx  = 'kind-olist'
$k    = @('--context', $Ctx, '-n', 'olist')

function Passo([string]$Texto) { Write-Host "`n==> $Texto" -ForegroundColor Cyan }

function Tenta {
    param([string]$Exe, [string[]]$Argumentos)
    $antes = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    & $Exe @Argumentos *> $null
    $ok = ($LASTEXITCODE -eq 0)
    $ErrorActionPreference = $antes
    return $ok
}

if (-not (Tenta kubectl ($k + @('get', 'deployment', 'metabase')))) {
    throw 'O Metabase não está instalado. Rode .\scripts\subir.ps1 primeiro.'
}

Passo 'Configurando o Metabase (Job metabase-setup)'
Tenta kubectl ($k + @('delete', 'configmap', 'bi-config', '--ignore-not-found')) | Out-Null
& kubectl @k create configmap bi-config "--from-file=$(Join-Path $Raiz 'bi/configurar_metabase.py')" "--from-file=$(Join-Path $Raiz 'bi/paineis.py')" | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Falha ao criar o ConfigMap bi-config.' }
Tenta kubectl ($k + @('delete', 'job', 'metabase-setup', '--ignore-not-found')) | Out-Null
& kubectl @k apply -f (Join-Path $Raiz 'k8s/base/metabase/setup.yaml') | Out-Null
if ($LASTEXITCODE -ne 0) { throw 'Falha ao criar o Job metabase-setup.' }

foreach ($i in 1..60) {
    if (Tenta kubectl ($k + @('logs', 'job/metabase-setup', '--tail=1'))) { break }
    Start-Sleep -Seconds 2
}
& kubectl @k logs -f job/metabase-setup
if (-not (Tenta kubectl ($k + @('wait', '--for=condition=complete', 'job/metabase-setup', '--timeout=60s')))) {
    & kubectl @k describe job/metabase-setup
    throw 'A configuração do Metabase não terminou com sucesso (veja o log acima).'
}
Write-Host "`nMetabase pronto: http://127.0.0.1:3000   (login: .\scripts\credenciais.ps1)" -ForegroundColor Green
