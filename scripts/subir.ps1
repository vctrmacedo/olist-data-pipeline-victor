<#
.SYNOPSIS
  Sobe o ambiente completo do projeto num cluster kind local. Pode ser repetido sem quebrar nada.
.DESCRIPTION
  1. Confere os pré-requisitos (Docker ligado, kind, kubectl e Helm).
  2. Cria o cluster kind "olist" (se ainda não existir).
  3. Gera os Secrets com senhas aleatórias (só na primeira vez; nada vai para o Git).
  4. Instala Postgres e MinIO com Helm (versões fixadas) e cria o bucket "datalake".
  5. Aplica os scripts de sql/ no Postgres.
  6. Constrói a API Olist e a coloca no cluster.
  7. Roda a coleta (API -> schema raw), a menos que use -SemColeta.
  8. Roda o pipeline Spark (Bronze, Silver, Gold e a qualidade entre elas), a menos que use -SemColeta ou -SemPipeline.
  9. Instala o Metabase (depois do pipeline, para o pico de memória não somar com o Spark) e configura a conexão com a Gold, as perguntas e o painel.
  10. Instala o Airflow (scheduler do pipeline) e publica o DAG, a menos que use -SemAirflow.
.PARAMETER SemColeta
  Sobe a infraestrutura e a API, mas não roda a coleta nem o pipeline (para rodar depois com .\scripts\coletar.ps1).
.PARAMETER SemAirflow
  Não instala o Airflow (poupa cerca de 1 GiB de memória). O pipeline continua rodando por .\scripts\spark.ps1.
.PARAMETER SemPipeline
  Roda a coleta, mas não o pipeline Spark (para rodar depois com .\scripts\spark.ps1 -Acao rodar -Job todos).
#>
[CmdletBinding()]
param([switch]$SemColeta, [switch]$SemPipeline, [switch]$SemAirflow)

$ErrorActionPreference = 'Stop'

$Raiz     = Split-Path -Parent $PSScriptRoot
$Cluster  = 'olist'
$Ctx      = "kind-$Cluster"
$Ns       = 'olist'
$PgChart  = 'oci://registry-1.docker.io/cloudpirates/postgres'
$PgVer    = '0.22.1'
$MinioVer = '5.4.0'
$SparkOpVer = '2.6.0'
$MetabaseVer = '2.27.8'
$Portas   = 5432, 9000, 9001, 8000, 3000, 8080

function Passo([string]$Texto) { Write-Host "`n==> $Texto" -ForegroundColor Cyan }

# Roda um programa e para o script se ele falhar.
function Executar {
    param([string]$Exe, [string[]]$Argumentos)
    # Vários programas (docker, kind) escrevem o progresso em stderr: isso não é erro.
    $ErrorActionPreference = 'Continue'
    & $Exe @Argumentos
    if ($LASTEXITCODE -ne 0) { throw "Falhou (código $LASTEXITCODE): $Exe $($Argumentos -join ' ')" }
}

# Roda um programa em silêncio e devolve $true se deu certo (não para o script).
function Tenta {
    param([string]$Exe, [string[]]$Argumentos)
    $antes = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    & $Exe @Argumentos *> $null
    $ok = ($LASTEXITCODE -eq 0)
    $ErrorActionPreference = $antes
    return $ok
}

function Novo-Segredo {
    $letras = [char[]]'abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789'
    $bytes = New-Object byte[] 24
    [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    return -join ($bytes | ForEach-Object { $letras[$_ % $letras.Length] })
}

function Garantir-Secret([string]$Nome, [hashtable]$Valores) {
    if (Tenta kubectl @('--context', $Ctx, '-n', $Ns, 'get', 'secret', $Nome)) {
        Write-Host "Secret $Nome já existe (mantido)."
        return
    }
    $linhas = @('apiVersion: v1', 'kind: Secret', 'metadata:', "  name: $Nome", "  namespace: $Ns", 'type: Opaque', 'stringData:')
    foreach ($k in $Valores.Keys) { $linhas += "  ${k}: $($Valores[$k])" }
    $linhas -join "`n" | & kubectl --context $Ctx apply -f -
    if ($LASTEXITCODE -ne 0) { throw "Não foi possível criar o Secret $Nome" }
    Write-Host "Secret $Nome criado."
}

# --- 1. Pré-requisitos -------------------------------------------------------
Passo 'Conferindo pré-requisitos'
$faltam = @('docker', 'kind', 'kubectl', 'helm') | Where-Object { -not (Get-Command $_ -ErrorAction SilentlyContinue) }
if ($faltam) {
    throw "Faltam programas no PATH: $($faltam -join ', '). Instale (no Windows: winget install Kubernetes.kind Helm.Helm) e abra um novo terminal."
}
if (-not (Tenta docker @('info'))) {
    throw 'O Docker não está respondendo. Abra o Docker Desktop, espere ele iniciar e rode de novo.'
}
Write-Host 'Docker, kind, kubectl e Helm: ok.'

$DadosDir = Join-Path $Raiz 'api/dados'
if (-not (Test-Path (Join-Path $DadosDir 'olist_orders_dataset.csv'))) {
    Write-Warning "Os CSVs da Olist não estão em $DadosDir. O cluster sobe, mas a API (fase 2) vai precisar deles."
}

# --- 2. Cluster --------------------------------------------------------------
Passo "Cluster kind '$Cluster'"
$existentes = & kind get clusters
if ($existentes -contains $Cluster) {
    Write-Host 'Cluster já existe (mantido).'
} else {
    foreach ($p in $Portas) {
        $livre = $true
        try {
            $l = New-Object Net.Sockets.TcpListener([Net.IPAddress]::Loopback, $p)
            $l.Start(); $l.Stop()
        } catch { $livre = $false }
        if (-not $livre) { throw "A porta $p já está em uso neste computador. Libere-a e rode de novo." }
    }
    $dados = (Resolve-Path $DadosDir).Path -replace '\\', '/'
    $config = (Get-Content (Join-Path $Raiz 'kind-config.yaml') -Raw -Encoding UTF8).Replace('__DADOS_DIR__', $dados)
    $tmp = [IO.Path]::GetTempFileName()
    try {
        [IO.File]::WriteAllText($tmp, $config, (New-Object Text.UTF8Encoding $false))
        Executar kind @('create', 'cluster', '--config', $tmp)
    } finally {
        Remove-Item $tmp -ErrorAction SilentlyContinue
    }
}
Executar kubectl @('--context', $Ctx, 'wait', '--for=condition=Ready', 'node', '--all', '--timeout=180s')

# --- 3. Namespace e Secrets --------------------------------------------------
Passo 'Namespace e Secrets'
if (-not (Tenta kubectl @('--context', $Ctx, 'get', 'namespace', $Ns))) {
    Executar kubectl @('--context', $Ctx, 'create', 'namespace', $Ns)
}
Garantir-Secret 'postgres-credentials' @{ 'postgres-password' = (Novo-Segredo) }
Garantir-Secret 'minio-credentials'    @{ 'rootUser' = 'olist'; 'rootPassword' = (Novo-Segredo) }
# O Metabase tem o próprio banco e usuário no Postgres, e um usuário só de leitura (bi_leitor) para a Gold.
Garantir-Secret 'metabase-credentials' @{ 'db-user' = 'metabase'; 'db-password' = (Novo-Segredo); 'encryption-key' = (Novo-Segredo);
                                          'bi-password' = (Novo-Segredo); 'admin-password' = ((Novo-Segredo) + 'A1a') }

# --- 4. Serviços de terceiros (Helm) ----------------------------------------
Passo 'Postgres (Helm)'
Executar helm @('upgrade', '--install', 'postgres', $PgChart, '--version', $PgVer,
    '--kube-context', $Ctx, '-n', $Ns, '-f', (Join-Path $Raiz 'helm/postgres-values.yaml'), '--wait', '--timeout', '10m')

Passo 'MinIO (Helm)'
Executar helm @('repo', 'add', 'minio', 'https://charts.min.io/', '--force-update')
Executar helm @('upgrade', '--install', 'minio', 'minio/minio', '--version', $MinioVer,
    '--kube-context', $Ctx, '-n', $Ns, '-f', (Join-Path $Raiz 'helm/minio-values.yaml'), '--wait', '--timeout', '10m')

Passo 'Spark Operator (Helm)'
Executar helm @('repo', 'add', 'spark-operator', 'https://kubeflow.github.io/spark-operator', '--force-update')
Executar helm @('upgrade', '--install', 'spark-operator', 'spark-operator/spark-operator', '--version', $SparkOpVer,
    '--kube-context', $Ctx, '-n', $Ns, '-f', (Join-Path $Raiz 'helm/spark-operator-values.yaml'), '--wait', '--timeout', '10m')

# --- 5. Scripts SQL ----------------------------------------------------------
Passo 'Scripts SQL (config, schema raw e schema gold)'
$k = @('--context', $Ctx, '-n', $Ns)
Tenta kubectl ($k + @('delete', 'configmap', 'sql-init', '--ignore-not-found')) | Out-Null
Executar kubectl ($k + @('create', 'configmap', 'sql-init', "--from-file=$(Join-Path $Raiz 'sql')"))
Tenta kubectl ($k + @('delete', 'job', 'init-db', '--ignore-not-found')) | Out-Null
Executar kubectl ($k + @('apply', '-k', (Join-Path $Raiz 'k8s/base/init-db')))
if (-not (Tenta kubectl ($k + @('wait', '--for=condition=complete', 'job/init-db', '--timeout=300s')))) {
    & kubectl @k logs job/init-db
    throw 'O Job init-db não terminou com sucesso (veja o log acima).'
}
& kubectl @k logs job/init-db

# --- 6. API Olist ------------------------------------------------------------
# A tag da imagem é um hash do código: só reconstrói e recarrega quando algo muda.
Passo 'API Olist (imagem e Deployment)'
$hashes = 'main.py', 'requirements.txt', 'Dockerfile', 'mapas/brasil-estados.geojson' | ForEach-Object { (Get-FileHash (Join-Path $Raiz "api/$_") -Algorithm SHA256).Hash }
$bytes = [Text.Encoding]::UTF8.GetBytes(($hashes -join ''))
$tag = (Get-FileHash -InputStream ([IO.MemoryStream]::new($bytes)) -Algorithm SHA256).Hash.Substring(0, 12).ToLower()
$imagem = "olist-api:$tag"
Executar docker @('build', '-t', $imagem, (Join-Path $Raiz 'api'))
if (-not (Tenta docker @('exec', "$Cluster-control-plane", 'sh', '-c', "crictl images | grep -q 'olist-api.*$tag'"))) {
    Executar kind @('load', 'docker-image', $imagem, '--name', $Cluster)
}
$yaml = (& kubectl kustomize (Join-Path $Raiz 'k8s/base/api')) -join "`n"
if ($LASTEXITCODE -ne 0) { throw 'Falha ao montar o manifesto da API.' }
$yaml.Replace('olist-api:local', $imagem) | & kubectl --context $Ctx -n $Ns apply -f -
if ($LASTEXITCODE -ne 0) { throw 'Falha ao aplicar o Deployment da API.' }
if (-not (Tenta kubectl ($k + @('rollout', 'status', 'deployment/api', '--timeout=300s')))) {
    & kubectl @k logs deployment/api --tail=30
    throw 'A API não ficou pronta (veja o log acima).'
}
Write-Host "API pronta: $imagem"

# --- 7. Coleta ---------------------------------------------------------------
if ($SemColeta) {
    Write-Host 'Coleta pulada (-SemColeta). Para rodar depois: .\scripts\coletar.ps1'
} else {
    & (Join-Path $PSScriptRoot 'coletar.ps1')
}

# --- 8. Pipeline Spark: Bronze -> Silver -> qualidade -> Gold -> qualidade ------
# Para no primeiro erro (inclusive de qualidade): dado ruim não chega ao BI.
if ($SemColeta -or $SemPipeline) {
    Write-Host 'Pipeline pulado. Para rodar depois: .\scripts\spark.ps1 -Acao rodar -Job todos'
    Write-Host 'Depois do pipeline, configure o Metabase: .\scripts\metabase.ps1'
} else {
    & (Join-Path $PSScriptRoot 'spark.ps1') -Acao rodar -Job todos
}

# --- 9. Metabase (banco, usuários e Helm) ------------------------------------
# Instalado DEPOIS do pipeline: o Spark e o Metabase juntos passam de 4,9 GiB no nó do kind (medido), então o
# Metabase só entra quando os jobs do Spark já terminaram. Precisa do schema gold (scripts SQL).
Passo 'Metabase (banco, usuários e Helm)'
Tenta kubectl ($k + @('delete', 'job', 'metabase-db', '--ignore-not-found')) | Out-Null
Executar kubectl ($k + @('apply', '-f', (Join-Path $Raiz 'k8s/base/metabase/db.yaml')))
if (-not (Tenta kubectl ($k + @('wait', '--for=condition=complete', 'job/metabase-db', '--timeout=300s')))) {
    & kubectl @k logs job/metabase-db
    throw 'O Job metabase-db não terminou com sucesso (veja o log acima).'
}
Executar helm @('repo', 'add', 'pmint93', 'https://pmint93.github.io/helm-charts', '--force-update')
Executar helm @('upgrade', '--install', 'metabase', 'pmint93/metabase', '--version', $MetabaseVer,
    '--kube-context', $Ctx, '-n', $Ns, '-f', (Join-Path $Raiz 'helm/metabase-values.yaml'), '--wait', '--timeout', '10m')

if (-not ($SemColeta -or $SemPipeline)) {
    # --- 10. Metabase: conexão com a Gold, perguntas e painel (precisa das tabelas da Gold) ---
    & (Join-Path $PSScriptRoot 'metabase.ps1')
}

# --- 11. Airflow: scheduler do pipeline (o DAG nasce pausado) ----------------------------
if ($SemAirflow) {
    Write-Host 'Airflow pulado (-SemAirflow). Para instalar depois: .\scriptsirflow.ps1'
} else {
    & (Join-Path $PSScriptRoot 'airflow.ps1')
}

# --- Pronto ------------------------------------------------------------------
Passo 'Ambiente no ar'
Write-Host @"
Postgres        127.0.0.1:5432   banco: olist   usuário do banco: postgres
MinIO (S3)      http://127.0.0.1:9000
MinIO (console) http://127.0.0.1:9001   usuário do MinIO: olist
API Olist       http://127.0.0.1:8000/docs
Metabase        http://127.0.0.1:3000   (login em .\scripts\credenciais.ps1)
Airflow         http://127.0.0.1:8080   (login em .\scripts\credenciais.ps1)
Senhas          .\scripts\credenciais.ps1
Derrubar tudo   .\scripts\derrubar.ps1
"@
