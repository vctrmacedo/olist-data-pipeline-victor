<#
.SYNOPSIS
  Instala (ou atualiza) o Airflow no cluster e publica o DAG do pipeline. Pode ser repetido: nada é duplicado.
.DESCRIPTION
  1. Gera os Secrets do Airflow (só na primeira vez).
  2. Cria o banco e o usuário "airflow" no Postgres.
  3. Constrói as imagens do Spark e da coleta e registra as tags (o DAG lê de lá qual imagem usar).
  4. Publica o DAG e os manifestos dos jobs (ConfigMaps) e as permissões (RBAC).
  5. Instala o Airflow com o Helm. Se o DAG mudou, os pods reiniciam sozinhos (hash do DAG em anotação).
  Precisa do cluster no ar (.\scripts\subir.ps1) e da API instalada.
#>
[CmdletBinding()]
param()

$ErrorActionPreference = 'Stop'

$Raiz       = Split-Path -Parent $PSScriptRoot
$Ctx        = 'kind-olist'
$Ns         = 'olist'
$k          = @('--context', $Ctx, '-n', $Ns)
$AirflowVer = '1.22.0'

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

function Novo-Segredo {
    $letras = [char[]]'abcdefghijkmnopqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789'
    $bytes = New-Object byte[] 24
    [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    return -join ($bytes | ForEach-Object { $letras[$_ % $letras.Length] })
}

function Ler-Segredo([string]$Nome, [string]$Chave) {
    $b64 = & kubectl @k get secret $Nome -o "jsonpath={.data.$Chave}"
    return [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($b64))
}

if (-not (Tenta kubectl ($k + @('get', 'deployment', 'api')))) {
    throw 'O cluster ou a API não estão no ar. Rode .\scripts\subir.ps1 primeiro.'
}

# --- 1. Secrets ----------------------------------------------------------------
Passo 'Secrets do Airflow'
if (Tenta kubectl ($k + @('get', 'secret', 'airflow-credentials'))) {
    Write-Host 'Secret airflow-credentials já existe (mantido).'
} else {
    $fernet = New-Object byte[] 32
    [Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($fernet)
    $fernet = [Convert]::ToBase64String($fernet).Replace('+', '-').Replace('/', '_')   # chave Fernet: base64 "url-safe" de 32 bytes
    Executar kubectl ($k + @('create', 'secret', 'generic', 'airflow-credentials',
        "--from-literal=db-password=$(Novo-Segredo)", "--from-literal=fernet-key=$fernet",
        "--from-literal=api-secret-key=$(Novo-Segredo)", "--from-literal=jwt-secret=$(Novo-Segredo)",
        "--from-literal=admin-password=$((Novo-Segredo) + 'A1a')"))
}

# --- 2. Banco do Airflow no Postgres ----------------------------------------------
Passo 'Banco e usuário do Airflow (Postgres)'
Tenta kubectl ($k + @('delete', 'job', 'airflow-db', '--ignore-not-found')) | Out-Null
Executar kubectl ($k + @('apply', '-f', (Join-Path $Raiz 'k8s/base/airflow/db.yaml')))
if (-not (Tenta kubectl ($k + @('wait', '--for=condition=complete', 'job/airflow-db', '--timeout=300s')))) {
    & kubectl @k logs job/airflow-db
    throw 'O Job airflow-db não terminou com sucesso (veja o log acima).'
}

# --- 3. Imagens (o DAG lê as tags do ConfigMap "imagens") -------------------------------
Passo 'Imagens do Spark e da coleta'
& (Join-Path $PSScriptRoot 'spark.ps1') -Acao imagem
& (Join-Path $PSScriptRoot 'coletar.ps1') -SoImagem

# --- 4. DAG, manifestos e permissões ----------------------------------------------------
Passo 'DAG, manifestos dos jobs e permissões'
Tenta kubectl ($k + @('delete', 'configmap', 'airflow-dags', 'airflow-manifestos', '--ignore-not-found')) | Out-Null
Executar kubectl ($k + @('create', 'configmap', 'airflow-dags',
    "--from-file=$(Join-Path $Raiz 'airflow/dags/olist_pipeline.py')", "--from-file=$(Join-Path $Raiz 'airflow/dags/olist_k8s.py')"))
Executar kubectl ($k + @('create', 'configmap', 'airflow-manifestos',
    "--from-file=$(Join-Path $Raiz 'k8s/base/spark')", "--from-file=coleta-job.yaml=$(Join-Path $Raiz 'k8s/base/coleta/job.yaml')"))
Executar kubectl ($k + @('apply', '-f', (Join-Path $Raiz 'k8s/base/airflow/rbac.yaml')))
# Hash do DAG: vira anotação nos pods, que reiniciam quando o DAG muda (arquivos montados com subPath não se atualizam sozinhos).
$texto = (Get-Content (Join-Path $Raiz 'airflow/dags/olist_pipeline.py'), (Join-Path $Raiz 'airflow/dags/olist_k8s.py') -Raw -Encoding UTF8) -join ''
$hash = (Get-FileHash -InputStream ([IO.MemoryStream]::new([Text.Encoding]::UTF8.GetBytes($texto.Replace("`r`n", "`n")))) -Algorithm SHA256).Hash.Substring(0, 12).ToLower()

# --- 5. Helm ----------------------------------------------------------------------------------
# SEM --wait no Helm: a migração do banco roda num hook post-install, e os pods só ficam prontos depois dela.
# Com --wait o Helm esperaria os pods antes de rodar o hook, e numa instalação nova nada andaria.
Passo 'Airflow (Helm; a primeira vez baixa a imagem, que é grande)'
Executar helm @('repo', 'add', 'apache-airflow', 'https://airflow.apache.org', '--force-update')
Executar helm @('upgrade', '--install', 'airflow', 'apache-airflow/airflow', '--version', $AirflowVer,
    '--kube-context', $Ctx, '-n', $Ns, '-f', (Join-Path $Raiz 'helm/airflow-values.yaml'),
    '--set-string', "data.metadataConnection.pass=$(Ler-Segredo 'airflow-credentials' 'db-password')",
    '--set-string', "createUserJob.defaultUser.password=$(Ler-Segredo 'airflow-credentials' 'admin-password')",
    '--set-string', "scheduler.podAnnotations.dags-hash=$hash", '--set-string', "dagProcessor.podAnnotations.dags-hash=$hash",
    '--timeout', '15m')
foreach ($recurso in 'statefulset/airflow-scheduler', 'deployment/airflow-dag-processor', 'deployment/airflow-api-server') {
    if (-not (Tenta kubectl ($k + @('rollout', 'status', $recurso, '--timeout=900s')))) {
        & kubectl @k get pods
        throw "O Airflow não ficou pronto ($recurso). Veja os pods acima e o log com: kubectl -n $Ns logs $recurso"
    }
}

Write-Host "`nAirflow pronto: http://127.0.0.1:8080   (usuário admin; senha em .\scripts\credenciais.ps1)" -ForegroundColor Green
Write-Host 'O DAG olist_pipeline nasce PAUSADO: ative-o na tela para o agendamento diário (03:00) ou use "Trigger" para rodar agora.'
