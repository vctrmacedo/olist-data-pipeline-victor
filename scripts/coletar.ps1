<#
.SYNOPSIS
  Roda a coleta (API -> schema raw do Postgres) como um Job no cluster. Pode ser repetido: não duplica dados.
.PARAMETER Tabelas
  Quais tabelas coletar (padrão: todas). Ex.: -Tabelas pedidos,itens
.PARAMETER DataInicio
  Só pedidos, itens, pagamentos e avaliações com compra a partir desta data (AAAA-MM-DD).
.PARAMETER DataFim
  Idem, até esta data (inclusive). Use a mesma data nas duas para coletar um único dia.
.PARAMETER Tamanho
  Linhas por página (padrão 1000, máximo 5000).
#>
[CmdletBinding()]
param(
    [string[]]$Tabelas = @(),
    [string]$DataInicio = '',
    [string]$DataFim = '',
    [int]$Tamanho = 0
)

$ErrorActionPreference = 'Stop'

$Raiz    = Split-Path -Parent $PSScriptRoot
$Cluster = 'olist'
$Ctx     = "kind-$Cluster"
$Ns      = 'olist'
$k       = @('--context', $Ctx, '-n', $Ns)

function Passo([string]$Texto) { Write-Host "`n==> $Texto" -ForegroundColor Cyan }

function Executar {
    param([string]$Exe, [string[]]$Argumentos)
    $ErrorActionPreference = 'Continue'
    & $Exe @Argumentos
    if ($LASTEXITCODE -ne 0) { throw "Falhou (código $LASTEXITCODE): $Exe $($Argumentos -join ' ')" }
}

function Tenta {
    param([string]$Exe, [string[]]$Argumentos)
    $antes = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    & $Exe @Argumentos *> $null
    $ok = ($LASTEXITCODE -eq 0)
    $ErrorActionPreference = $antes
    return $ok
}

if (-not (Tenta kubectl @('--context', $Ctx, 'get', 'namespace', $Ns))) {
    throw "O cluster '$Cluster' não está no ar. Rode .\scripts\subir.ps1 primeiro."
}
if (-not (Tenta kubectl ($k + @('get', 'deployment', 'api')))) {
    throw 'A API não está instalada no cluster. Rode .\scripts\subir.ps1 primeiro.'
}

# --- Imagem (a tag é um hash do código: só reconstrói e recarrega quando algo muda) ---
Passo 'Imagem da coleta'
$hashes = 'coletar.py', 'requirements.txt', 'Dockerfile' | ForEach-Object { (Get-FileHash (Join-Path $Raiz "coleta/$_") -Algorithm SHA256).Hash }
$tag = (Get-FileHash -InputStream ([IO.MemoryStream]::new([Text.Encoding]::UTF8.GetBytes(($hashes -join '')))) -Algorithm SHA256).Hash.Substring(0, 12).ToLower()
$imagem = "olist-coleta:$tag"
Executar docker @('build', '-t', $imagem, (Join-Path $Raiz 'coleta'))
if (-not (Tenta docker @('exec', "$Cluster-control-plane", 'sh', '-c', "crictl images | grep -q 'olist-coleta.*$tag'"))) {
    Executar kind @('load', 'docker-image', $imagem, '--name', $Cluster)
}

# --- Job -----------------------------------------------------------------------
Passo 'Job de coleta'
$yaml = (& kubectl kustomize (Join-Path $Raiz 'k8s/base/coleta')) -join "`n"
if ($LASTEXITCODE -ne 0) { throw 'Falha ao montar o manifesto da coleta.' }
$yaml = $yaml.Replace('olist-coleta:local', $imagem).Replace('__TABELAS__', ($Tabelas -join ',')).Replace('__DATA_INICIO__', $DataInicio).Replace('__DATA_FIM__', $DataFim)
$yaml = $yaml.Replace('__TAMANHO__', $(if ($Tamanho -gt 0) { "$Tamanho" } else { '' }))
Tenta kubectl ($k + @('delete', 'job', 'coleta', '--ignore-not-found')) | Out-Null
$yaml | & kubectl @k apply -f -
if ($LASTEXITCODE -ne 0) { throw 'Falha ao criar o Job de coleta.' }

# Acompanha o log até o fim (repete enquanto o container ainda está iniciando).
$acompanhou = $false
foreach ($i in 1..60) {
    if (Tenta kubectl ($k + @('logs', 'job/coleta', '--tail=1'))) { $acompanhou = $true; break }
    Start-Sleep -Seconds 2
}
if ($acompanhou) { & kubectl @k logs -f job/coleta }
if (-not (Tenta kubectl ($k + @('wait', '--for=condition=complete', 'job/coleta', '--timeout=60s')))) {
    & kubectl @k describe job/coleta
    throw 'A coleta não terminou com sucesso (veja o log acima).'
}
Write-Host "`nColeta concluída. Resumo em controle_coleta (DBeaver: banco olist, tabela public.controle_coleta)." -ForegroundColor Green
