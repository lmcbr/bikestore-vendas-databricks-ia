<#
.SYNOPSIS
  Prepara o Databricks: acesso ao storage no Unity Catalog, notebooks e job. O que já existe é mantido.
.EXAMPLE
  .\scripts\prepara_databricks.ps1 -PastaProjeto '/Users/<seu-usuario>/projeto_vendas'
#>
param(
    [Parameter(Mandatory)] [string] $PastaProjeto,
    [string] $GrupoRecursos = 'projeto_vendas',
    [string] $Workspace = 'dbw-bikestore',
    [string] $Conector = 'dbac-bikestore',
    [string] $StorageAccount = 'stbikestorevendas',
    [string] $Container = 'bikestore',
    [string] $NomeJob = 'carga_raw_bikestore',
    [switch] $Sobrescrever   # substitui os notebooks que já existem no workspace
)
$ErrorActionPreference = 'Stop'
$raiz = Split-Path $PSScriptRoot -Parent

$url = az resource show -g $GrupoRecursos -n $Workspace --resource-type Microsoft.Databricks/workspaces --query properties.workspaceUrl -o tsv
$conectorId = az resource show -g $GrupoRecursos -n $Conector --resource-type Microsoft.Databricks/accessConnectors --query id -o tsv
# 2ff814a6-... é o identificador fixo do Azure Databricks
$token = az account get-access-token --resource 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d --query accessToken -o tsv
if (-not ($url -and $conectorId -and $token)) { throw 'Implante infra/main.json e faça az login antes de continuar' }
$cabecalho = @{ Authorization = "Bearer $token" }

function Get-Api($caminho) { Invoke-RestMethod "https://$url/api/$caminho" -Headers $cabecalho }
function Send-Api($caminho, $json) {
    $bytes = [Text.Encoding]::UTF8.GetBytes($json)
    try { Invoke-RestMethod "https://$url/api/$caminho" -Method Post -Headers $cabecalho -ContentType 'application/json; charset=utf-8' -Body $bytes }
    catch { throw "Falha em ${caminho}: $($_.Exception.Message) $($_.ErrorDetails.Message)" }
}

# 1. Credencial e local externo
if ((Get-Api '2.1/unity-catalog/storage-credentials').storage_credentials.name -contains 'cred_bikestore') { 'credencial cred_bikestore: já existe' }
else {
    $null = Send-Api '2.1/unity-catalog/storage-credentials' (@{
        name = 'cred_bikestore'; comment = "Conector $Conector"; azure_managed_identity = @{ access_connector_id = $conectorId }
    } | ConvertTo-Json -Depth 5)
    'credencial cred_bikestore: criada'
}
if ((Get-Api '2.1/unity-catalog/external-locations').external_locations.name -contains 'ext_bikestore') { 'local externo ext_bikestore: já existe' }
else {
    $null = Send-Api '2.1/unity-catalog/external-locations' (@{
        name = 'ext_bikestore'; credential_name = 'cred_bikestore'; url = "abfss://$Container@$StorageAccount.dfs.core.windows.net/"
        comment = 'Container bikestore (raw, silver, gold)'
    } | ConvertTo-Json)
    'local externo ext_bikestore: criado'
}

# 2. Notebooks
foreach ($pasta in 'controle', 'raw') {
    $null = Send-Api '2.0/workspace/mkdirs' (@{ path = "$PastaProjeto/$pasta" } | ConvertTo-Json)
    $existentes = @((Get-Api "2.0/workspace/list?path=$([uri]::EscapeDataString("$PastaProjeto/$pasta"))").objects.path)
    foreach ($arquivo in Get-ChildItem (Join-Path $raiz $pasta) -Filter *.py) {
        $destino = "$PastaProjeto/$pasta/$($arquivo.BaseName)"
        if ($existentes -contains $destino -and -not $Sobrescrever) { "$pasta/$($arquivo.BaseName): já existe"; continue }
        $null = Send-Api '2.0/workspace/import' (@{
            path = $destino; format = 'SOURCE'; language = 'PYTHON'; overwrite = [bool]$Sobrescrever
            content = [Convert]::ToBase64String([IO.File]::ReadAllBytes($arquivo.FullName))
        } | ConvertTo-Json)
        "$pasta/$($arquivo.BaseName): importado"
    }
}

# 3. Job
if ((Get-Api "2.1/jobs/list?name=$([uri]::EscapeDataString($NomeJob))").jobs) { "job ${NomeJob}: já existe" }
else {
    $definicao = [IO.File]::ReadAllText((Join-Path $raiz 'jobs/carga_raw_bikestore.json'))
    $definicao = $definicao.Replace('__PASTA_PROJETO__', $PastaProjeto).Replace('"name": "carga_raw_bikestore"', "`"name`": `"$NomeJob`"")
    "job ${NomeJob}: criado ($((Send-Api '2.1/jobs/create' $definicao).job_id))"
}
