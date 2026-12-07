<#
.SYNOPSIS
    "Atualizar dados agora": leva para o warehouse (e para a fila de cobranca) os CSVs que voce exportou a mao no
    Simples Vet. Unico jeito de atualizar os dados desde 27/11/2026: o site passou a exigir captcha (e vai exigir
    MFA), entao nao ha mais robo nem tarefa agendada.

    1. Procura em Downloads o Vendas*.csv (obrigatorio) e o clientes*.csv (opcional) das ultimas $HorasArquivo h,
       o mais novo de cada.
    2. Confere se o Vendas.csv comeca no inicio da janela (dia 1 de 4 meses atras). Fora do periodo exportado o
       warehouse fica com a foto antiga, SEM erro nenhum: em 11/11/2026 uma exportacao a partir de 01/10 deixou de
       fora a baixa de uma venda de setembro e a cliente continuou na fila.
    3. Move os arquivos para C:\Airflow\files\FisioVet\ com o nome que a DAG espera e roda scripts/run_pipeline.ps1
       (sobe o Docker, roda a DAG, derruba). Leva uns 3 a 5 minutos.

    Uso normal: atalho na area de trabalho (criado por scripts/create_desktop_shortcut.ps1).
    Teste/automacao: powershell -File scripts/atualizar_agora.ps1 -NoPause [-AceitarPeriodo]
      -NoPause: nao pergunta nada (se o periodo das vendas estiver curto, para, a menos que -AceitarPeriodo).
    Manter este arquivo so com caracteres ASCII (PowerShell 5.1 le UTF-8 sem BOM como ANSI).
#>
param([switch]$NoPause, [switch]$AceitarPeriodo)

$ErrorActionPreference = "Continue"
$LogFile = "C:\Airflow\logs\pipeline.log"
$LockFile = "C:\Airflow\logs\pipeline.lock"
$Downloads = Join-Path $env:USERPROFILE "Downloads"
$PastaEntrada = "C:\Airflow\files\FisioVet"
$HorasArquivo = 12
$MesesJanela = 4   # igual a MESES_JANELA_VENDAS de plugins/fisiovet/arquivos_manuais.py

function Get-Baixado {
    param([string]$Padrao)
    $limite = (Get-Date).AddHours(-$HorasArquivo)
    return Get-ChildItem -Path $Downloads -Filter $Padrao -File -ErrorAction SilentlyContinue |
        Where-Object { $_.LastWriteTime -ge $limite } | Sort-Object LastWriteTime -Descending | Select-Object -First 1
}

# Primeira data do arquivo de vendas: 1a coluna "dd/mm/aaaa hh:mm" de cada linha
function Get-PrimeiraData {
    param([string]$Caminho)
    $primeira = $null
    foreach ($linha in (Get-Content -Path $Caminho | Select-Object -Skip 1)) {
        if ($linha -match '^"?(\d{2}/\d{2}/\d{4})') {
            $d = [datetime]::ParseExact($Matches[1], 'dd/MM/yyyy', $null)
            if (-not $primeira -or $d -lt $primeira) { $primeira = $d }
        }
    }
    return $primeira
}

function Exit-Script {
    param([int]$Codigo)
    if (-not $NoPause) { Read-Host "Pressione Enter para fechar" | Out-Null }
    exit $Codigo
}

# uma atualizacao por vez: o lock guarda o PID de quem esta rodando
if (Test-Path $LockFile) {
    $pidLock = Get-Content $LockFile -ErrorAction SilentlyContinue
    if ($pidLock -and (Get-Process -Id $pidLock -ErrorAction SilentlyContinue)) {
        Write-Host "Ja ha uma atualizacao em andamento (processo $pidLock). Espere ela terminar." -ForegroundColor Yellow
        Exit-Script 1
    }
}

$hoje = (Get-Date).Date
$iniJanela = (Get-Date -Year $hoje.Year -Month $hoje.Month -Day 1).Date.AddMonths(-$MesesJanela)
$clientes = Get-Baixado "clientes*.csv"
$vendas = Get-Baixado "Vendas*.csv"

if (-not $vendas) {
    Write-Host "Nao achei o Vendas.csv em $Downloads (exportado nas ultimas $HorasArquivo h)." -ForegroundColor Red
    Write-Host ""
    Write-Host "Exporte no Simples Vet e rode o atalho de novo:"
    Write-Host ("  1. Vendas > periodo {0:dd/MM/yyyy} a {1:dd/MM/yyyy} > Relatorio > Exportar para CSV  (Vendas.csv, obrigatorio)" -f $iniJanela, $hoje)
    Write-Host "  2. Clientes > Relatorios > Pessoas e animais > Gerar planilha  (clientes.csv, opcional: so se o cadastro mudou)"
    Exit-Script 1
}

$primeira = Get-PrimeiraData $vendas.FullName
if (-not $primeira) {
    Write-Host "$($vendas.Name) nao tem nenhuma venda com data (arquivo errado ou vazio?)." -ForegroundColor Red
    Exit-Script 1
}
Write-Host ("Vendas.csv: vendas de {0:dd/MM/yyyy} em diante." -f $primeira)
if ($primeira -gt $iniJanela) {
    Write-Host ("ATENCAO: o periodo deveria comecar em {0:dd/MM/yyyy}. Baixas de vendas entre {0:dd/MM/yyyy} e {1:dd/MM/yyyy} NAO serao atualizadas" -f $iniJanela, $primeira.AddDays(-1)) -ForegroundColor Yellow
    Write-Host "(quem pagou uma sessao desse periodo continuaria aparecendo como devedor na fila)." -ForegroundColor Yellow
    if (-not $AceitarPeriodo) {
        if ($NoPause) { exit 1 }
        $resp = Read-Host "Continuar mesmo assim? [s/N]"
        if ($resp -notmatch "^[sS]") { Exit-Script 1 }
    }
}
if (-not $clientes) {
    # so vendas: a DAG mantem o arquivo de clientes que ja esta no GCS
    Write-Host "Sem clientes.csv: so as VENDAS serao atualizadas (cadastro fica como esta)." -ForegroundColor Yellow
}

New-Item -ItemType Directory -Force -Path $PastaEntrada | Out-Null
Write-Host "Arquivos movidos para $PastaEntrada :" -ForegroundColor Cyan
if ($clientes) {
    Move-Item -Force -Path $clientes.FullName -Destination (Join-Path $PastaEntrada "clientes.csv")
    Write-Host "  $($clientes.Name) ($($clientes.LastWriteTime.ToString('dd/MM HH:mm'))) -> clientes.csv"
}
Move-Item -Force -Path $vendas.FullName -Destination (Join-Path $PastaEntrada "Vendas.csv")
Write-Host "  $($vendas.Name) ($($vendas.LastWriteTime.ToString('dd/MM HH:mm'))) -> Vendas.csv"
Write-Host ""

$inicio = Get-Date
$skip = @(Get-Content -Path $LogFile -ErrorAction SilentlyContinue).Count
Set-Content -Path $LockFile -Value $PID
try {
    & "$PSScriptRoot\run_pipeline.ps1"
} finally {
    Remove-Item -Path $LockFile -ErrorAction SilentlyContinue
}

$resultado = @(Get-Content -Path $LogFile | Select-Object -Skip $skip) -match "RESULTADO:|ERRO:" | Select-Object -Last 1
$minutos = [math]::Round(((Get-Date) - $inicio).TotalMinutes, 1)
Write-Host ""
if ($resultado -match "SUCESSO") {
    Write-Host "PRONTO em $minutos min: dados atualizados. No app, clique em 'Atualizar dados'." -ForegroundColor Green
    Exit-Script 0
}
Write-Host "A atualizacao NAO terminou bem ($resultado). Veja o log: $LogFile" -ForegroundColor Red
Exit-Script 1
