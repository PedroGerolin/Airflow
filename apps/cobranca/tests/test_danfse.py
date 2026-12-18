"""Testes do DANFSe (danfse.py): so offline, com uma NFS-e de MENTIRA (CNPJ/CPF ficticios).

Rodar: docker compose run --rm cobranca python tests/test_danfse.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import danfse  # noqa: E402

CHAVE = "35503082112223330001810000000000001226126633059352"


def _xml(tp_amb="1", toma=True, ndps="7"):
    tomador = "<toma><CPF>11144477735</CPF><xNome>FULANA DE TESTE &amp; CIA</xNome></toma>" if toma else ""
    return f"""<?xml version="1.0" encoding="utf-8"?><NFSe versao="1.01" xmlns="http://www.sped.fazenda.gov.br/nfse">
<infNFSe Id="NFS{CHAVE}"><xLocEmi>SÃ£o Paulo</xLocEmi><xLocPrestacao>SÃ£o Paulo</xLocPrestacao><nNFSe>12</nNFSe>
<cLocIncid>3550308</cLocIncid><xLocIncid>SÃ£o Paulo</xLocIncid><xTribNac>Descricao nacional</xTribNac>
<xTribMun>Descricao municipal</xTribMun><ambGer>2</ambGer><cStat>100</cStat><dhProc>2026-12-07T10:07:08-03:00</dhProc>
<emit><CNPJ>11222333000181</CNPJ><xNome>EMPRESA DE TESTE LTDA</xNome><enderNac><xLgr>RUA A</xLgr><nro>10</nro>
<xBairro>CENTRO</xBairro><cMun>3550308</cMun><UF>SP</UF><CEP>1001000</CEP></enderNac><fone>1133334444</fone>
<email>TESTE@EXEMPLO.COM</email></emit><valores><vLiq>840.00</vLiq></valores>
<DPS versao="1.01"><infDPS Id="DPS3550308211222333000181000010000000000000{ndps}"><tpAmb>{tp_amb}</tpAmb>
<dhEmi>2026-12-07T10:06:08-03:00</dhEmi><serie>1</serie><nDPS>{ndps}</nDPS><dCompet>2026-12-07</dCompet><tpEmit>1</tpEmit>
<cLocEmi>3550308</cLocEmi><prest><CNPJ>11222333000181</CNPJ><IM>000000012345678</IM><regTrib><opSimpNac>3</opSimpNac>
<regApTribSN>1</regApTribSN><regEspTrib>0</regEspTrib></regTrib></prest>{tomador}
<serv><locPrest><cLocPrestacao>3550308</cLocPrestacao></locPrest><cServ><cTribNac>080201</cTribNac><cTribMun>003</cTribMun>
<xDescServ>ServiÃ§os Prestados</xDescServ><cNBS>122051900</cNBS></cServ></serv><valores><vServPrest><vServ>840.00</vServ>
</vServPrest><trib><tribMun><tribISSQN>1</tribISSQN><tpRetISSQN>1</tpRetISSQN></tribMun><totTrib><pTotTribSN>8.33</pTotTribSN>
</totTrib></trib></valores></infDPS></DPS></infNFSe></NFSe>"""


def test_formatacao():
    assert danfse.doc(cnpj="11222333000181") == "11.222.333/0001-81"
    assert danfse.doc(cpf="11144477735") == "111.444.777-35"
    assert danfse.cep("4603001") == "04.603-001", "CEP vem sem o zero a esquerda no XML"
    assert danfse.dinheiro("1234.5") == "R$ 1.234,50" and danfse.dinheiro(None) == "-"
    assert danfse.pct("8.33") == "8,33%"
    assert danfse.cod_trib("080201", "003") == "08.02.01 / 003" and danfse.nbs("122051900") == "1.2205.19.00"
    assert danfse.data_hora("2026-12-07T10:07:08-03:00") == "07/12/2026 10:07:08"
    assert danfse.corta("x" * 50, 40) == "x" * 37 + "..."


def test_pdf_de_uma_pagina_com_os_dados_da_nota():
    pdf = danfse.gerar(_xml(), comprimir=False)
    assert pdf[:4] == b"%PDF" and pdf.count(b"/Type /Page\n") + pdf.count(b"/Type /Page ") >= 1
    texto = pdf.decode("latin-1")
    assert CHAVE in texto, "chave de acesso de 50 digitos impressa"
    assert "SEM VALIDADE" not in texto, "nota de producao nao leva a tarja de teste"
    assert "R$ 840,00" in texto and "111.444.777-35" in texto and "Simples Nacional: 8,33%" in texto
    assert danfse.nome_arquivo(_xml()) == "NFSe_12.pdf"


def test_nota_de_teste_tem_tarja_e_sem_tomador_vira_linha_unica():
    texto = danfse.gerar(_xml(tp_amb="2", toma=False), comprimir=False).decode("latin-1")
    assert "SEM VALIDADE JUR" in texto, "NT 008 item 2.4.3: tpAmb=2 leva 'NFS-e SEM VALIDADE JURIDICA'"
    assert "NO IDENTIFICADO NA NFS-e" in texto or "IDENTIFICADO NA NFS-e" in texto


def test_nome_padrao_da_pasta():
    """Cliente_Paciente_AAAAMMDD, como os arquivos que o usuario ja tinha: primeiro nome, sem acento, Capitalizado,
    data de emissao da NFS-e (dhProc)."""
    xml = _xml()
    assert danfse.nome_padrao("joão da silva", "Thor", xml) == "Joao_Thor_20261207"
    assert danfse.nome_padrao("MARIA JOSÉ", "Mel, Thor", xml) == "Maria_Mel-Thor_20261207", "varios animais: hifen"
    assert danfse.nome_padrao(None, None, xml) == "Cliente_Paciente_20261207"
    assert danfse.nome_padrao("Ana-Clara Souza", "Bidu / Rex", xml) == "Ana_Bidu-Rex_20261207"


def test_salvar_na_pasta_nunca_sobrescreve():
    import tempfile
    with tempfile.TemporaryDirectory() as d:
        assert danfse.salvar_na_pasta(d, "Joao_Thor_20261207", b"1") == "Joao_Thor_20261207.pdf"
        assert danfse.salvar_na_pasta(d, "Joao_Thor_20261207", b"2") == "Joao_Thor_20261207_2.pdf"
        assert open(os.path.join(d, "Joao_Thor_20261207.pdf"), "rb").read() == b"1", "o primeiro ficou intacto"


def test_pagina_unica():
    import re
    pdf = danfse.gerar(_xml(), comprimir=False)
    assert len(re.findall(rb"/Type\s*/Page[^s]", pdf)) == 1, "NT 008 item 2.2: DANFSe em uma unica pagina"


if __name__ == "__main__":
    falhas = 0
    for nome, fn in sorted((n, f) for n, f in globals().items() if n.startswith("test_") and callable(f)):
        try:
            fn()
            print(f"PASS  {nome}")
        except Exception as e:  # noqa: BLE001
            falhas += 1
            print(f"FAIL  {nome}: {type(e).__name__}: {e}")
    print(f"\n{'TUDO OK' if not falhas else str(falhas) + ' FALHA(S)'}")
    sys.exit(1 if falhas else 0)
