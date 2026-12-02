<#
.SYNOPSIS
  Testes e jobs PySpark. A imagem olist-spark traz o Java e o PySpark, então nada disso é instalado no Windows.
.PARAMETER Acao
  testar  Roda os testes de tests/spark dentro da imagem (usa o Postgres e o MinIO do cluster, se estiverem no ar).
  rodar   Roda um job como SparkApplication no cluster e acompanha o log (use com -Job).
  imagem  Só constrói a imagem do Spark, carrega no cluster e registra a tag (o Airflow usa isso).
.PARAMETER Job
  Nome do job (arquivo em k8s/base/spark/<job>.yaml): bronze, silver, gold, qualidade-silver ou qualidade-gold.
  `todos` roda o pipeline inteiro em sequência e para no primeiro erro.
.EXAMPLE
  .\scripts\spark.ps1 -Acao testar
  .\scripts\spark.ps1 -Acao rodar -Job bronze
  .\scripts\spark.ps1 -Acao rodar -Job todos
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('testar', 'rodar', 'imagem')][string]$Acao,
    [string]$Job = ''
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

function Segredo([string]$Nome, [string]$Chave) {
    $b64 = & kubectl @k get secret $Nome -o "jsonpath={.data.$Chave}"
    return [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($b64))
}

# Registra a tag da imagem no ConfigMap "imagens": é de lá que o Airflow lê qual imagem usar nos jobs.
function Registrar-Imagem([string]$Chave, [string]$Imagem) {
    if (-not (Tenta kubectl ($k + @('get', 'configmap', 'imagens')))) { Tenta kubectl ($k + @('create', 'configmap', 'imagens')) | Out-Null }
    $arq = [IO.Path]::GetTempFileName()
    try {
        [IO.File]::WriteAllText($arq, "{`"data`":{`"$Chave`":`"$Imagem`"}}", (New-Object Text.UTF8Encoding $false))
        Executar kubectl ($k + @('patch', 'configmap', 'imagens', '--type', 'merge', '--patch-file', $arq))
    } finally { Remove-Item $arq -ErrorAction SilentlyContinue }
}

# --- Imagem: a tag é um hash do código, então só reconstrói quando algo muda -----
function Construir-Imagem([bool]$CarregarNoCluster) {
    $arquivos = Get-ChildItem (Join-Path $Raiz 'spark') -File | Where-Object { $_.Extension -in '.py', '.txt' -or $_.Name -eq 'Dockerfile' } | Sort-Object Name
    $hashes = $arquivos | ForEach-Object { (Get-FileHash $_.FullName -Algorithm SHA256).Hash }
    $tag = (Get-FileHash -InputStream ([IO.MemoryStream]::new([Text.Encoding]::UTF8.GetBytes(($hashes -join '')))) -Algorithm SHA256).Hash.Substring(0, 12).ToLower()
    $imagem = "olist-spark:$tag"
    Executar docker @('build', '-t', $imagem, (Join-Path $Raiz 'spark'))
    if ($CarregarNoCluster -and -not (Tenta docker @('exec', "$Cluster-control-plane", 'sh', '-c', "crictl images | grep -q 'olist-spark.*$tag'"))) {
        Passo 'Carregando a imagem no cluster (a imagem do Spark é grande; pode levar alguns minutos)'
        Executar kind @('load', 'docker-image', $imagem, '--name', $Cluster)
    }
    if ($CarregarNoCluster) { Registrar-Imagem 'spark' $imagem }
    return $imagem
}

if ($Acao -eq 'imagem') {
    Passo 'Imagem do Spark'
    [void](Construir-Imagem $true)
    return
}

if ($Acao -eq 'testar') {
    Passo 'Imagem do Spark'
    $imagem = Construir-Imagem $false

    $envs = @()
    if (Tenta kubectl @('--context', $Ctx, 'get', 'namespace', $Ns)) {
        Write-Host 'Cluster no ar: os testes "com serviços" (Postgres e MinIO) também vão rodar.'
        $env:PGPASSWORD    = Segredo 'postgres-credentials' 'postgres-password'
        $env:MINIO_USER    = Segredo 'minio-credentials' 'rootUser'
        $env:MINIO_PASSWORD = Segredo 'minio-credentials' 'rootPassword'
        $envs = @('-e', 'PGPASSWORD', '-e', 'MINIO_USER', '-e', 'MINIO_PASSWORD',
                  '-e', 'PGHOST=host.docker.internal', '-e', 'PGPORT=5432', '-e', 'PGDATABASE=olist', '-e', 'PGUSER=postgres',
                  '-e', 'MINIO_ENDPOINT=http://host.docker.internal:9000')
    } else {
        Write-Warning 'Cluster fora do ar: só os testes sem serviços vão rodar.'
    }
    Passo 'Testes (dentro da imagem)'
    try {
        Executar docker (@('run', '--rm', '-v', "${Raiz}:/work:ro", '-w', '/work') + $envs +
            @($imagem, 'python3', '-m', 'pytest', 'tests/spark', '-q', '-p', 'no:cacheprovider'))
    } finally {
        Remove-Item Env:PGPASSWORD, Env:MINIO_USER, Env:MINIO_PASSWORD -ErrorAction SilentlyContinue
    }
    return
}

# --- rodar ---------------------------------------------------------------------
if (-not $Job) { throw 'Informe o job: -Job bronze (ou -Job todos para o pipeline inteiro)' }

# O pipeline inteiro, na ordem. A qualidade da Silver vem ANTES da Gold: dado ruim não chega ao BI.
$Pipeline = @('bronze', 'silver', 'qualidade-silver', 'gold', 'qualidade-gold')
$jobs = if ($Job -eq 'todos') { $Pipeline } else { @($Job) }
foreach ($j in $jobs) {
    if (-not (Test-Path (Join-Path $Raiz "k8s/base/spark/$j.yaml"))) { throw "Não existe o job '$j' (esperado: k8s/base/spark/$j.yaml)." }
}
if (-not (Tenta kubectl ($k + @('get', 'crd', 'sparkapplications.sparkoperator.k8s.io')))) {
    throw 'O Spark Operator não está instalado. Rode .\scripts\subir.ps1 primeiro.'
}

function Rodar-Job([string]$Nome, [string]$Imagem) {
    $manifesto = Join-Path $Raiz "k8s/base/spark/$Nome.yaml"
    Passo "Job '$Nome' (SparkApplication)"
    Tenta kubectl ($k + @('delete', 'sparkapplication', $Nome, '--ignore-not-found', '--wait=true')) | Out-Null
    # O pod driver antigo some depois do SparkApplication; criar o novo antes disso falha ("driver pod already exist").
    Tenta kubectl ($k + @('wait', '--for=delete', "pod/$Nome-driver", '--timeout=180s')) | Out-Null
    (Get-Content $manifesto -Raw -Encoding UTF8).Replace('olist-spark:local', $Imagem) | & kubectl @k apply -f -
    if ($LASTEXITCODE -ne 0) { throw 'Falha ao criar o SparkApplication.' }

    # Espera o driver nascer e acompanha o log até o fim.
    $driver = "$Nome-driver"
    $achou = $false
    foreach ($i in 1..90) {
        if (Tenta kubectl ($k + @('get', 'pod', $driver))) { $achou = $true; break }
        Start-Sleep -Seconds 2
    }
    if (-not $achou) { & kubectl @k describe sparkapplication $Nome; throw "O driver '$driver' não foi criado." }
    foreach ($i in 1..60) {
        if (Tenta kubectl ($k + @('logs', $driver, '--tail=1'))) { break }
        Start-Sleep -Seconds 2
    }
    & kubectl @k logs -f $driver

    # O estado final chega ao SparkApplication alguns segundos depois do fim do log.
    $estado = ''
    foreach ($i in 1..30) {
        $estado = & kubectl @k get sparkapplication $Nome -o 'jsonpath={.status.applicationState.state}'
        if ($estado -in 'COMPLETED', 'FAILED', 'SUBMISSION_FAILED') { break }
        Start-Sleep -Seconds 2
    }
    if ($estado -ne 'COMPLETED') {
        & kubectl @k describe sparkapplication $Nome
        throw "O job '$Nome' terminou como '$estado' (veja o log acima). O pipeline foi interrompido."
    }
    Write-Host "`nJob '$Nome' concluído." -ForegroundColor Green
}

Passo 'Imagem do Spark'
$imagem = Construir-Imagem $true
foreach ($j in $jobs) { Rodar-Job $j $imagem }
if ($jobs.Count -gt 1) { Write-Host "`nPipeline concluído: $($jobs -join ' -> ')." -ForegroundColor Green }
