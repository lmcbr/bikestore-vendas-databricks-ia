<#
.SYNOPSIS
  Cria as pastas raw, silver e gold no container e envia os CSVs para raw/arquivos.
.EXAMPLE
  .\scripts\prepara_storage.ps1 -PastaCsv 'D:\tmp\Bike Store'
#>
param(
    [Parameter(Mandatory)] [string] $PastaCsv,
    [string] $GrupoRecursos = 'projeto_vendas',
    [string] $StorageAccount = 'stbikestorevendas',
    [string] $Container = 'bikestore',
    [switch] $Sobrescrever   # reenvia os CSVs que já existem no container
)
$ErrorActionPreference = 'Stop'

$arquivos = @(Get-ChildItem -LiteralPath $PastaCsv -Filter *.csv -File)
if (-not $arquivos) { throw "Nenhum CSV encontrado em $PastaCsv" }

# A chave fica só na memória deste processo e é removida no final
$env:AZURE_STORAGE_ACCOUNT = $StorageAccount
$env:AZURE_STORAGE_KEY = az storage account keys list -g $GrupoRecursos -n $StorageAccount --query '[0].value' -o tsv
if (-not $env:AZURE_STORAGE_KEY) { throw "Sem acesso ao storage $StorageAccount" }

try {
    # Só cria o que falta: recriar uma pasta existente poderia apagar o conteúdo dela
    $existentes = @(az storage fs file list -f $Container --query '[].name' -o tsv)
    if ($LASTEXITCODE) { throw "Falha ao listar o container $Container" }

    foreach ($pasta in 'raw', 'silver', 'gold') {
        if ($existentes -contains $pasta) { "pasta ${pasta}: já existe"; continue }
        az storage fs directory create -f $Container -n $pasta --only-show-errors -o none
        if ($LASTEXITCODE) { throw "Falha ao criar a pasta $pasta" }
        "pasta ${pasta}: criada"
    }

    foreach ($arquivo in $arquivos) {
        $destino = "raw/arquivos/$($arquivo.Name)"
        if ($existentes -contains $destino -and -not $Sobrescrever) { "${destino}: já existe"; continue }
        az storage blob upload -f $arquivo.FullName -c $Container -n $destino --overwrite true --no-progress --only-show-errors -o none
        if ($LASTEXITCODE) { throw "Falha ao enviar $destino" }
        "${destino}: enviado"
    }
}
finally {
    Remove-Item Env:AZURE_STORAGE_KEY, Env:AZURE_STORAGE_ACCOUNT -ErrorAction SilentlyContinue
}
