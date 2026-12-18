"""Testes da emissao de NFS-e (nfse.py).

Offline (sempre rodam): montagem da DPS nos dois leiautes, validacao contra o XSD oficial e assinatura, com um
certificado de MENTIRA gerado na hora (nunca usa o da empresa), e as travas de emitir_pagamento com um repo falso.
Online (so com o certificado configurado E NFSE_AMBIENTE=restrita): emite uma nota de R$ 1,00 SEM CPF na producao
restrita do governo (sem valor fiscal) para um pagamento de mentira (cliente -1) e apaga o pagamento no fim. As
linhas de nfse_emissoes do teste ficam (Ambiente='restrita'): elas guardam os numeros de DPS ja usados.
Nunca roda contra producao.

Rodar: docker compose run --rm cobranca python tests/test_nfse.py
"""
import os
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import nfse  # noqa: E402
import repo  # noqa: E402

CFG = {  # prestador de mentira (CNPJ com digitos validos de exemplo)
    "cnpj": "11222333000181", "inscricao_municipal": "000000012345678", "fone": "1133334444",
    "email": "TESTE@EXEMPLO.COM", "municipio_ibge": "3550308", "op_simp_nac": "3", "reg_ap_trib_sn": "1",
    "reg_esp_trib": "0", "codigo_tributacao_nacional": "080201", "codigo_tributacao_municipal": "003",
    "codigo_nbs": "122051900", "descricao_servico": "Serviços Prestados & cia", "percentual_tributos_sn": "8.33",
    "serie": 1,
}


def _cert_de_mentira():
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import rsa
    from cryptography.x509.oid import NameOID
    chave = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    nome = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "TESTE:11222333000181")])
    agora = datetime.now(timezone.utc)
    cert = (x509.CertificateBuilder().subject_name(nome).issuer_name(nome).public_key(chave.public_key())
            .serial_number(1).not_valid_before(agora - timedelta(days=1)).not_valid_after(agora + timedelta(days=1))
            .sign(chave, hashes.SHA256()))
    return chave, cert


CHAVE, CERT = _cert_de_mentira()


def test_id_dps_tem_45_posicoes_no_formato_do_governo():
    i = nfse.id_dps(CFG, 1, 48)
    assert len(i) == 45 and i == "DPS3550308211222333000181" + "00001" + "000000000000048"


def test_leiaute_e_ambiente_padrao():
    assert nfse.leiaute("restrita") == "rtc" and nfse.leiaute("producao") == "atual"
    antigo = os.environ.pop("NFSE_AMBIENTE", None)
    try:
        assert nfse.ambiente() == "restrita", "sem configuracao, o padrao TEM que ser o ambiente de testes"
        os.environ["NFSE_AMBIENTE"] = "PRODUCAO "
        assert nfse.ambiente() == "producao"
        os.environ["NFSE_AMBIENTE"] = "homologacao"
        try:
            nfse.ambiente()
        except ValueError:
            pass
        else:
            raise AssertionError("ambiente desconhecido tem que dar erro, nunca cair em producao")
    finally:
        os.environ.pop("NFSE_AMBIENTE", None)
        if antigo is not None:
            os.environ["NFSE_AMBIENTE"] = antigo


def test_dps_valida_no_xsd_dos_dois_ambientes_com_e_sem_cpf():
    for amb in ("restrita", "producao"):
        for tomador in (None, nfse.Tomador("11144477735", "Fulana d'Ávila & Filhos <teste>")):
            xml = nfse.assinar(nfse.montar_dps(CFG, amb, 1, 7, Decimal("840"), tomador), CHAVE, CERT)
            erros = nfse.validar(xml, amb)
            assert erros == [], f"{amb} tomador={bool(tomador)}: {erros}"


def test_diferencas_de_leiaute_e_im():
    rtc = nfse.montar_dps(CFG, "restrita", 1, 1, Decimal("1"), None).decode()
    atual = nfse.montar_dps(CFG, "producao", 1, 1, Decimal("1"), None).decode()
    assert "<finNFSe>0</finNFSe>" in rtc and "<indDest>0</indDest>" in rtc
    assert "finNFSe" not in atual and "indDest" not in atual, "producao ainda usa o leiaute original"
    assert rtc.index("<cNBS>") < rtc.index("<xDescServ>") and atual.index("<xDescServ>") < atual.index("<cNBS>")
    assert "<IM>" not in rtc, "na producao restrita a IM da erro E0120"
    assert "<IM>000000012345678</IM>" in atual
    assert "<tpAmb>2</tpAmb>" in rtc and "<tpAmb>1</tpAmb>" in atual
    assert "<vServ>1.00</vServ>" in rtc, "valor sempre com 2 casas"


def test_dhemi_no_passado_e_dcompet_no_dia():
    agora = datetime(2026, 12, 6, 0, 0, 30, tzinfo=nfse.TZ)
    x = nfse.montar_dps(CFG, "restrita", 1, 1, Decimal("1"), None, agora=agora).decode()
    assert "<dhEmi>2026-12-05T23:59:30-03:00</dhEmi>" in x, "1 minuto de folga para o relogio do governo"
    assert "<dCompet>2026-12-06</dCompet>" in x


def test_assinatura_confere():
    from cryptography.hazmat.primitives.serialization import Encoding
    from lxml import etree
    from signxml import XMLVerifier
    xml = nfse.assinar(nfse.montar_dps(CFG, "producao", 1, 3, Decimal("10.5"), None), CHAVE, CERT)
    raiz = etree.fromstring(xml)
    assert raiz[-1].tag == "{http://www.w3.org/2000/09/xmldsig#}Signature", "Signature logo depois de infDPS"
    ok = XMLVerifier().verify(xml, x509_cert=CERT.public_bytes(Encoding.PEM).decode())
    assert ok.signed_xml.get("Id") == nfse.id_dps(CFG, 1, 3)


def test_tomador_exige_cpf_ou_cnpj_valido():
    for ruim in ("", None, "1234567890", "11144477736", "11111111111", "11222333000180", "00000000000000"):
        try:
            nfse.Tomador(ruim, "x")
        except ValueError:
            continue
        raise AssertionError(f"aceitou documento {ruim!r}")
    assert nfse.Tomador("111.444.777-35", "x").doc == "11144477735", "aceita com pontuacao, guarda so digitos"
    assert nfse.Tomador("11.222.333/0001-81", "Empresa").tag == "CNPJ"
    try:
        nfse.Tomador("11144477735", "  ")
    except ValueError:
        pass
    else:
        raise AssertionError("nome vazio deveria ser recusado")


def test_documento_valido_e_mascara():
    assert nfse.documento_valido("529.982.247-25") == "52998224725"
    assert nfse.documento_valido("52998224724") is None, "digito verificador errado"
    assert nfse.documento_valido("11.222.333/0001-81") == "11222333000181"
    assert nfse.mascarar_documento("52998224725") == "***.982.247-**", "CPF: so o miolo aparece"
    assert nfse.mascarar_documento("11222333000181") == "11.222.333/0001-81", "CNPJ e de empresa: inteiro"


def test_tomador_cnpj_vai_na_tag_cnpj_e_passa_no_xsd():
    tomador = nfse.Tomador("11222333000181", "EMPRESA PAGADORA LTDA")
    for amb in ("restrita", "producao"):
        xml = nfse.montar_dps(CFG, amb, 1, 9, Decimal("190"), tomador)
        assert b"<toma><CNPJ>11222333000181</CNPJ><xNome>EMPRESA PAGADORA LTDA</xNome></toma>" in xml
        assert nfse.validar(nfse.assinar(xml, CHAVE, CERT), amb) == [], amb


def test_leitura_dos_erros_da_api():
    assert nfse._erros({"erros": [{"Codigo": "E0120", "Descricao": "IM"}]}) == ["E0120 - IM"]
    assert nfse._erros({"erro": {"codigo": "E2401", "descricao": "nao achou", "complemento": "x"}}) == [
        "E2401 - nao achou - x"]


def test_travas_de_emitir_pagamento():
    """Sem rede e sem BigQuery: repo falso. Nenhuma trava pode chegar a reservar numero ou enviar."""
    originais = {n: getattr(repo, n) for n in ("dados_para_nfse", "tentativa_nfse_ativa", "proximo_numero_dps")}
    orig_prest = nfse.prestador
    chamou_numero = []
    try:
        nfse.prestador = lambda: CFG
        repo.proximo_numero_dps = lambda *a: chamou_numero.append(1) or 1
        casos = [
            (None, None, "nao encontrado"),
            ({"NotaFiscal": None, "NFEmitidaEm": None, "Doc": None, "OutroTomador": False, "Nome": "X", "Valor": 1}, None, "nao pede NF"),
            ({"NotaFiscal": "COM_CPF", "NFEmitidaEm": None, "Doc": None, "OutroTomador": False, "Nome": "X", "Valor": 1}, None, "CPF"),
            ({"NotaFiscal": "COM_CPF", "NFEmitidaEm": None, "Doc": "52998224724", "OutroTomador": True, "Nome": "X",
              "Valor": 1}, None, "outra pessoa"),
            ({"NotaFiscal": "SEM_CPF", "NFEmitidaEm": None, "Doc": None, "OutroTomador": False, "Nome": "X", "Valor": 1}, "EMITIDA", "ja existe"),
        ]
        for dados, ativa, trecho in casos:
            repo.dados_para_nfse = lambda c, pid, d=dados: d
            repo.tentativa_nfse_ativa = lambda c, pid, amb, a=ativa: a
            r = nfse.emitir_pagamento(None, "pid")
            assert r.status == "REJEITADA" and trecho in " ".join(r.erros), (trecho, r)
        assert not chamou_numero, "trava tem que vir antes de reservar numero"
    finally:
        for n, f in originais.items():
            setattr(repo, n, f)
        nfse.prestador = orig_prest


def test_emissao_real_na_producao_restrita():
    pronto, motivo = nfse.configurado()
    if not pronto or nfse.ambiente() != "restrita":
        print(f"  (pulado: {motivo or 'ambiente nao e restrita'})")
        return
    c = repo.get_client()
    pid = repo.registrar_pagamento(c, date(2026, 12, 6), 1.00, "teste nfse", "PIX", -1, "teste automatico nfse",
                                   nota_fiscal="SEM_CPF")
    try:
        r = nfse.emitir_pagamento(c, pid)
        assert r.status == "EMITIDA", r.erros
        assert r.chave and len(r.chave) == 50 and r.numero_nfse, r
        assert "<tpAmb>2</tpAmb>" in r.xml_nfse or "<ambGer>" in r.xml_nfse
        linha = repo.emissoes_nfse(c, "restrita").set_index("PagamentoId").loc[pid]
        assert linha["Status"] == "EMITIDA" and linha["ChaveAcesso"] == r.chave
        de_novo = nfse.emitir_pagamento(c, pid)
        assert de_novo.status == "REJEITADA" and "ja existe" in de_novo.erros[0], "nunca emite 2x o mesmo pagamento"
        assert repo.dados_para_nfse(c, pid)["NFEmitidaEm"] is None, "teste nao marca NF como emitida"
        print(f"  NFS-e de teste nº {r.numero_nfse}, chave {r.chave}")
    finally:
        repo.excluir_pagamento(c, pid)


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
