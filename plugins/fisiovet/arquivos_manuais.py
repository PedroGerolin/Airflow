"""Arquivos exportados A MAO no Simples Vet (desde 27/11/2026 nao ha mais robo: o site passou a usar captcha da
Cloudflare e vai exigir MFA). O usuario baixa no navegador e o atalho "Atualizar dados agora"
(scripts/atualizar_agora.ps1) move os CSVs para files/FisioVet/ com o nome que a DAG espera:
  clientes.csv  Clientes > Relatorios > Pessoas e animais > Gerar planilha   (opcional)
  Vendas.csv    Vendas > periodo da janela abaixo > Relatorio > Exportar para CSV   (obrigatorio)
"""
import os
import time

PASTA_ARQUIVOS = "/opt/airflow/files/FisioVet"
# arquivo mais velho que isso nao e usado (seria levar dado velho como se fosse de hoje)
IDADE_MAXIMA_H = 24
# Janela de vendas a exportar: do dia 1 de 4 meses atras ate hoje (o atalho mostra o periodo exato).
# Cada particao diaria do GCS so e regravada se o dia estiver no arquivo; fora dele fica a "foto" antiga. 4 meses
# cobre os 120 dias que o dbt reprocessa e as dividas antigas da fila de cobranca (vistos em 20/09 e 11/11/2026).
MESES_JANELA_VENDAS = 4


def arquivo_manual(nome: str) -> bool:
    """True se files/FisioVet/<nome> existe e e recente; False se nao existe. Levanta erro se e velho demais."""
    caminho = os.path.join(PASTA_ARQUIVOS, nome)
    if not os.path.isfile(caminho):
        return False
    idade_h = (time.time() - os.path.getmtime(caminho)) / 3600
    if idade_h > IDADE_MAXIMA_H:
        raise RuntimeError(f"{nome} em files/FisioVet tem {idade_h:.0f} h: exporte de novo no Simples Vet "
                           f"(arquivo velho levaria dado desatualizado para o warehouse).")
    print(f"[arquivo manual] {caminho} ({os.path.getsize(caminho)} bytes, exportado ha {idade_h:.1f} h)")
    return True
