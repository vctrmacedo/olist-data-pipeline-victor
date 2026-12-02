<#
.SYNOPSIS
  Testes e jobs PySpark. A imagem olist-spark traz o Java e o PySpark, então nada disso é instalado no Windows.
.PARAMETER Acao
  testar  Roda os testes de tests/spark dentro da imagem (usa o Postgres e o MinIO do cluster, se estiverem no ar).
  rodar   Roda um job como SparkApplication no cluster e acompanha o log (use com -Job).
.PARAMETER Job
  Nome do job (arquivo em k8s/base/spark/<job>.yaml): bronze, silver ou gold.
.EXAMPLE
  .\scripts\spark.ps1 -Acao testar
  .\scripts\spark.ps1 -Acao rodar -Job bronze
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('testar', 'rodar')][string]$Acao,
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
    return $imagem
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
if (-not $Job) { throw 'Informe o job: -Job bronze' }
$manifesto = Join-Path $Raiz "k8s/base/spark/$Job.yaml"
if (-not (Test-Path $manifesto)) { throw "Não existe o job '$Job' (esperado: $manifesto)." }
if (-not (Tenta kubectl ($k + @('get', 'crd', 'sparkapplications.sparkoperator.k8s.io')))) {
    throw 'O Spark Operator não está instalado. Rode .\scripts\subir.ps1 primeiro.'
}

Passo 'Imagem do Spark'
$imagem = Construir-Imagem $true

Passo "Job '$Job' (SparkApplication)"
Tenta kubectl ($k + @('delete', 'sparkapplication', $Job, '--ignore-not-found', '--wait=true')) | Out-Null
(Get-Content $manifesto -Raw -Encoding UTF8).Replace('olist-spark:local', $imagem) | & kubectl @k apply -f -
if ($LASTEXITCODE -ne 0) { throw 'Falha ao criar o SparkApplication.' }

# Espera o driver nascer e acompanha o log até o fim.
$driver = "$Job-driver"
$achou = $false
foreach ($i in 1..90) {
    if (Tenta kubectl ($k + @('get', 'pod', $driver))) { $achou = $true; break }
    Start-Sleep -Seconds 2
}
if (-not $achou) { & kubectl @k describe sparkapplication $Job; throw "O driver '$driver' não foi criado." }
foreach ($i in 1..60) {
    if (Tenta kubectl ($k + @('logs', $driver, '--tail=1'))) { break }
    Start-Sleep -Seconds 2
}
& kubectl @k logs -f $driver

# O estado final chega ao SparkApplication alguns segundos depois do fim do log.
$estado = ''
foreach ($i in 1..30) {
    $estado = & kubectl @k get sparkapplication $Job -o 'jsonpath={.status.applicationState.state}'
    if ($estado -in 'COMPLETED', 'FAILED', 'SUBMISSION_FAILED') { break }
    Start-Sleep -Seconds 2
}
if ($estado -ne 'COMPLETED') {
    & kubectl @k describe sparkapplication $Job
    throw "O job '$Job' terminou como '$estado' (veja o log acima)."
}
Write-Host "`nJob '$Job' concluído." -ForegroundColor Green
