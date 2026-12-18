# Sobe (ou recria) o app de cobranca com as variaveis de usuario do Windows lidas do REGISTRO.
#
# Por que: o docker compose le NFSE_AMBIENTE / NFSE_PFX_PASSWORD do ambiente do terminal. Um terminal aberto ANTES
# de a variavel ser criada nao a enxerga, e ai o compose usa o padrao (NFSE_AMBIENTE=restrita = modo teste). Foi o
# que aconteceu em 07/12/2026: um "docker compose up -d" num terminal antigo voltou o app para o modo teste.
#
# Uso:  powershell -ExecutionPolicy Bypass -File scripts\subir_cobranca.ps1          (recria se mudou algo)
#       powershell -ExecutionPolicy Bypass -File scripts\subir_cobranca.ps1 -Build   (reconstroi a imagem antes)
param([switch]$Build)
$ErrorActionPreference = "Stop"

foreach ($v in "NFSE_AMBIENTE", "NFSE_PFX_PASSWORD", "NFSE_PASTA_DANFSE") {
    Set-Item "env:$v" ([Environment]::GetEnvironmentVariable($v, "User"))
}
$amb = if ($env:NFSE_AMBIENTE) { $env:NFSE_AMBIENTE } else { "restrita (padrao)" }
Write-Host "NFS-e: ambiente = $amb | senha do certificado definida = $([bool]$env:NFSE_PFX_PASSWORD)"
if ($env:NFSE_PASTA_DANFSE -and -not (Test-Path $env:NFSE_PASTA_DANFSE)) {
    throw "NFSE_PASTA_DANFSE aponta para uma pasta que nao existe: $env:NFSE_PASTA_DANFSE"
}
Write-Host "DANFSe salvo em: $(if ($env:NFSE_PASTA_DANFSE) { $env:NFSE_PASTA_DANFSE } else { '(desligado)' })"

Set-Location (Join-Path $PSScriptRoot "..\apps\cobranca")
if ($Build) { docker compose build }
docker compose up -d
Start-Sleep -Seconds 8
docker exec cobranca python -c "import nfse, os; print('app no ar | ambiente:', nfse.ambiente(), '| configurado:', nfse.configurado()[0], '| pasta DANFSe gravavel:', os.access('/danfse', os.W_OK))"
