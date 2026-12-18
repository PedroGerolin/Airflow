"""Emissao de NFS-e pela API do Emissor Nacional (Sefin Nacional NFS-e), desde 06/12/2026.

Fluxo de uma nota (ver emitir_pagamento):
  1. monta a DPS (Declaracao de Prestacao de Servico, o "pedido" de nota) em XML;
  2. valida contra o XSD oficial (nfse_xsd/<ambiente>/), antes de gastar um envio;
  3. assina (XML-DSig: RSA-SHA256, certificado e-CNPJ A1 da empresa) o elemento infDPS;
  4. compacta (gzip), codifica em base64 e envia por POST /nfse, com o MESMO certificado autenticando a conexao (mTLS);
  5. o governo valida e devolve a NFS-e (XML) com a chave de acesso, ou a lista de erros.

Ambientes: 'restrita' (producao restrita = testes, nota sem valor fiscal; PADRAO) e 'producao'. So emite nota de
verdade com NFSE_AMBIENTE=producao. Os leiautes tambem diferem (06/12/2026): a producao ainda usa o v1.01 original
(o das notas do Emissor Web) e a producao restrita ja usa o da reforma tributaria (finNFSe, indDest, cNBS antes de
xDescServ). Quando a producao migrar, a emissao passa a falhar com E1235 ("Falha no esquema XML"): troque
NFSE_LEIAUTE_PRODUCAO para 'rtc' e atualize nfse_xsd/producao.

Segredos: o .pfx e a configuracao do prestador ficam em credential/ (fora do git) e entram so-leitura no container; a
senha do .pfx vem de NFSE_PFX_PASSWORD. O CPF do tomador sai do cadastro so para ir na nota: nunca e mostrado.

Tomador (quem recebe a nota): o do cadastro do Simples Vet ou, se o pagamento tiver TomadorDoc/TomadorNome (desde
07/12/2026), outra pessoa ou empresa: CPF (11 digitos) ou CNPJ (14). Os digitos verificadores sao conferidos.
"""
from __future__ import annotations

import base64
import gzip
import json
import os
import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo

TZ = ZoneInfo("America/Sao_Paulo")
NS = "http://www.sped.fazenda.gov.br/nfse"
URLS = {
    "producao": "https://sefin.nfse.gov.br/SefinNacional",
    "restrita": "https://sefin.producaorestrita.nfse.gov.br/SefinNacional",
}
XSD_DIR = Path(__file__).parent / "nfse_xsd"
VERSAO_APP = "FisioVetCobranca1.0"  # verAplic: ate 20 caracteres


def _dv_ok(doc: str, pesos_1: list[int], pesos_2: list[int]) -> bool:
    """Confere os 2 digitos verificadores (modulo 11) de CPF/CNPJ."""
    for pesos in (pesos_1, pesos_2):
        n = len(pesos)
        resto = sum(int(d) * p for d, p in zip(doc[:n], pesos)) % 11
        if int(doc[n]) != (0 if resto < 2 else 11 - resto):
            return False
    return True


def documento_valido(texto) -> str | None:
    """So os digitos de um CPF (11) ou CNPJ (14) VALIDO (digitos verificadores certos), ou None. Recusa sequencias
    repetidas (111.111.111-11 passa no calculo, mas nao existe)."""
    doc = re.sub(r"\D", "", str(texto or ""))
    if len(doc) not in (11, 14) or len(set(doc)) == 1:
        return None
    if len(doc) == 11:
        ok = _dv_ok(doc, list(range(10, 1, -1)), list(range(11, 1, -1)))
    else:
        ok = _dv_ok(doc, [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2], [6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2])
    return doc if ok else None


def mascarar_documento(doc) -> str:
    """Para mostrar na tela: CPF mascarado (***.444.777-**); CNPJ e de empresa, aparece inteiro."""
    doc = re.sub(r"\D", "", str(doc or ""))
    if len(doc) == 11:
        return f"***.{doc[3:6]}.{doc[6:9]}-**"
    if len(doc) == 14:
        return f"{doc[:2]}.{doc[2:5]}.{doc[5:8]}/{doc[8:12]}-{doc[12:]}"
    return ""


# ------------------------------------------------------------------ configuracao

def ambiente() -> str:
    amb = os.environ.get("NFSE_AMBIENTE", "restrita").strip().lower()
    if amb not in URLS:
        raise ValueError(f"NFSE_AMBIENTE invalido: {amb!r} (use 'restrita' ou 'producao')")
    return amb


def leiaute(amb: str) -> str:
    """'atual' = v1.01 original (producao hoje); 'rtc' = v1.01 da reforma tributaria (producao restrita hoje)."""
    if amb == "restrita":
        return "rtc"
    return os.environ.get("NFSE_LEIAUTE_PRODUCAO", "atual").strip().lower()


def caminho_pfx() -> Path:
    return Path(os.environ.get("NFSE_PFX_PATH", "/run/secrets/nfse_certificado.pfx"))


def caminho_prestador() -> Path:
    return Path(os.environ.get("NFSE_PRESTADOR_PATH", "/run/secrets/nfse_prestador.json"))


def configurado() -> tuple[bool, str]:
    """(pronto?, motivo). O app so mostra o botao de emitir quando tudo esta no lugar."""
    if not caminho_pfx().is_file():
        return False, f"certificado nao encontrado ({caminho_pfx()})"
    if not os.environ.get("NFSE_PFX_PASSWORD"):
        return False, "variavel NFSE_PFX_PASSWORD vazia"
    if not caminho_prestador().is_file():
        return False, f"configuracao do prestador nao encontrada ({caminho_prestador()})"
    return True, ""


@lru_cache(maxsize=1)
def prestador() -> dict:
    return json.loads(caminho_prestador().read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def _certificado():
    from cryptography.hazmat.primitives.serialization import pkcs12
    senha = os.environ["NFSE_PFX_PASSWORD"].encode()
    chave, cert, _ = pkcs12.load_key_and_certificates(caminho_pfx().read_bytes(), senha)
    return chave, cert


def validade_certificado() -> datetime:
    return _certificado()[1].not_valid_after_utc


# ------------------------------------------------------------------ DPS

@dataclass
class Tomador:
    doc: str   # CPF (11 digitos) ou CNPJ (14)
    nome: str

    def __post_init__(self):
        doc = documento_valido(self.doc)
        if not doc:
            raise ValueError("CPF/CNPJ do tomador invalido (digitos ou digito verificador errados)")
        if not (self.nome or "").strip():
            raise ValueError("Nome do tomador vazio")
        self.doc = doc

    @property
    def tag(self) -> str:
        return "CPF" if len(self.doc) == 11 else "CNPJ"


def id_dps(cfg: dict, serie: int, numero: int) -> str:
    """DPS + municipio (7) + tipo de inscricao (2 = CNPJ) + CNPJ (14) + serie (5) + numero (15) = 45 posicoes."""
    return f"DPS{cfg['municipio_ibge']}2{cfg['cnpj']}{serie:05d}{numero:015d}"


def montar_dps(cfg: dict, amb: str, serie: int, numero: int, valor: Decimal, tomador: Tomador | None,
               agora: datetime | None = None) -> bytes:
    """XML da DPS, ainda sem assinatura. `valor` em reais (2 casas)."""
    lay = leiaute(amb)
    agora = (agora or datetime.now(TZ)).astimezone(TZ).replace(microsecond=0)
    # dhEmi nao pode estar no futuro em relacao ao relogio do governo: 1 minuto de folga para diferenca de relogio
    dh_emi = (agora - timedelta(minutes=1)).isoformat()
    tp_amb = "1" if amb == "producao" else "2"
    e = lambda v: escape(str(v))  # noqa: E731
    valor_txt = f"{Decimal(valor).quantize(Decimal('0.01'))}"

    prest = f"<CNPJ>{e(cfg['cnpj'])}</CNPJ>"
    # na producao restrita a empresa nao tem cadastro municipal complementar: mandar a IM da erro E0120
    if amb == "producao" and cfg.get("inscricao_municipal"):
        prest += f"<IM>{e(cfg['inscricao_municipal'])}</IM>"
    if cfg.get("fone"):
        prest += f"<fone>{e(cfg['fone'])}</fone>"
    if cfg.get("email"):
        prest += f"<email>{e(cfg['email'])}</email>"
    prest += (f"<regTrib><opSimpNac>{e(cfg['op_simp_nac'])}</opSimpNac>"
              f"<regApTribSN>{e(cfg['reg_ap_trib_sn'])}</regApTribSN>"
              f"<regEspTrib>{e(cfg['reg_esp_trib'])}</regEspTrib></regTrib>")

    toma = (f"<toma><{tomador.tag}>{tomador.doc}</{tomador.tag}><xNome>{e(tomador.nome.strip())[:300]}</xNome></toma>"
            if tomador else "")
    desc = f"<xDescServ>{e(cfg['descricao_servico'])}</xDescServ>"
    nbs = f"<cNBS>{e(cfg['codigo_nbs'])}</cNBS>" if cfg.get("codigo_nbs") else ""
    cserv = (f"<cTribNac>{e(cfg['codigo_tributacao_nacional'])}</cTribNac>"
             f"<cTribMun>{e(cfg['codigo_tributacao_municipal'])}</cTribMun>"
             + (nbs + desc if lay == "rtc" else desc + nbs))  # o leiaute novo inverteu a ordem

    return (
        f'<DPS xmlns="{NS}" versao="1.01"><infDPS Id="{id_dps(cfg, serie, numero)}">'
        f"<tpAmb>{tp_amb}</tpAmb><dhEmi>{dh_emi}</dhEmi><verAplic>{VERSAO_APP}</verAplic>"
        f"<serie>{serie}</serie><nDPS>{numero}</nDPS><dCompet>{agora.date().isoformat()}</dCompet>"
        f"<tpEmit>1</tpEmit>"
        + ("<finNFSe>0</finNFSe>" if lay == "rtc" else "")
        + f"<cLocEmi>{e(cfg['municipio_ibge'])}</cLocEmi><prest>{prest}</prest>{toma}"
        + ("<indDest>0</indDest>" if lay == "rtc" else "")
        + f"<serv><locPrest><cLocPrestacao>{e(cfg['municipio_ibge'])}</cLocPrestacao></locPrest>"
          f"<cServ>{cserv}</cServ></serv>"
          f"<valores><vServPrest><vServ>{valor_txt}</vServ></vServPrest><trib>"
          f"<tribMun><tribISSQN>1</tribISSQN><tpRetISSQN>1</tpRetISSQN></tribMun>"
          f"<totTrib><pTotTribSN>{e(cfg['percentual_tributos_sn'])}</pTotTribSN></totTrib>"
          f"</trib></valores></infDPS></DPS>"
    ).encode("utf-8")


def assinar(xml: bytes, chave=None, cert=None) -> bytes:
    """Assinatura envelopada do infDPS (referencia #Id), RSA-SHA256, C14N, com o certificado no KeyInfo."""
    from cryptography.hazmat.primitives.serialization import Encoding, NoEncryption, PrivateFormat
    from lxml import etree
    from signxml import XMLSigner, methods

    if chave is None:
        chave, cert = _certificado()
    raiz = etree.fromstring(xml)
    ref = raiz.find(f"{{{NS}}}infDPS").get("Id")
    signer = XMLSigner(method=methods.enveloped, signature_algorithm="rsa-sha256", digest_algorithm="sha256",
                       c14n_algorithm="http://www.w3.org/TR/2001/REC-xml-c14n-20010315")
    signer.namespaces = {None: "http://www.w3.org/2000/09/xmldsig#"}
    assinado = signer.sign(raiz, key=chave.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()),
                           cert=cert.public_bytes(Encoding.PEM), reference_uri=ref)
    return etree.tostring(assinado, xml_declaration=True, encoding="UTF-8")


@lru_cache(maxsize=2)
def _xsd(amb: str):
    from lxml import etree
    return etree.XMLSchema(etree.parse(str(XSD_DIR / amb / "DPS_v1.01.xsd")))


def validar(xml_assinado: bytes, amb: str) -> list[str]:
    """Erros do XSD oficial (lista vazia = ok). Pega erro de leiaute sem gastar envio."""
    from lxml import etree
    xsd = _xsd(amb)
    if xsd.validate(etree.fromstring(xml_assinado)):
        return []
    return [f"linha {e.line}: {e.message}" for e in xsd.error_log]


# ------------------------------------------------------------------ API

@dataclass
class Resultado:
    status: str                    # EMITIDA | REJEITADA | INCERTA
    chave: str | None = None
    numero_nfse: int | None = None
    xml_nfse: str | None = None
    erros: list[str] = field(default_factory=list)


def _sessao():
    import requests
    from requests_pkcs12 import Pkcs12Adapter
    s = requests.Session()
    s.mount("https://", Pkcs12Adapter(pkcs12_data=caminho_pfx().read_bytes(),
                                      pkcs12_password=os.environ["NFSE_PFX_PASSWORD"]))
    return s


def _numero_nfse(xml_nfse: str) -> int | None:
    m = re.search(r"<nNFSe>(\d+)</nNFSe>", xml_nfse or "")
    return int(m.group(1)) if m else None


def _erros(j: dict) -> list[str]:
    itens = j.get("erros") or ([j["erro"]] if j.get("erro") else [])
    saida = []
    for it in itens:
        it = {k.lower(): v for k, v in it.items()}  # a API devolve ora "Codigo", ora "codigo"
        saida.append(" - ".join(x for x in (it.get("codigo"), it.get("descricao"), it.get("complemento")) if x))
    return saida or [json.dumps(j, ensure_ascii=False)[:500]]


def enviar(xml_assinado: bytes, amb: str, sessao=None) -> Resultado:
    """POST /nfse. 201 = emitida; 400/403 = rejeitada (nada foi gerado); rede/5xx = INCERTA (consultar antes de
    tentar de novo: a nota pode ter sido gerada e so a resposta se perdeu)."""
    s = sessao or _sessao()
    corpo = {"dpsXmlGZipB64": base64.b64encode(gzip.compress(xml_assinado)).decode()}
    try:
        r = s.post(f"{URLS[amb]}/nfse", json=corpo, timeout=60)
    except Exception as ex:  # timeout, conexao caiu...
        return Resultado("INCERTA", erros=[f"falha de comunicacao: {type(ex).__name__}: {ex}"[:500]])
    try:
        j = r.json()
    except ValueError:
        j = {}
    if r.status_code == 201 and j.get("chaveAcesso"):
        xml_nfse = gzip.decompress(base64.b64decode(j["nfseXmlGZipB64"])).decode("utf-8")
        return Resultado("EMITIDA", chave=j["chaveAcesso"], numero_nfse=_numero_nfse(xml_nfse), xml_nfse=xml_nfse,
                         erros=[f"alerta: {a}" for a in _erros({"erros": j["alertas"]})] if j.get("alertas") else [])
    if r.status_code in (400, 403):
        return Resultado("REJEITADA", erros=_erros(j) if j else [f"HTTP {r.status_code}: {r.text[:300]}"])
    return Resultado("INCERTA", erros=[f"HTTP {r.status_code}: " + ("; ".join(_erros(j)) if j else r.text[:300])])


def consultar_dps(id_dps_: str, amb: str, sessao=None) -> Resultado:
    """Descobre se uma DPS virou nota (GET /dps/{id}); se virou, baixa a nota (GET /nfse/{chave})."""
    s = sessao or _sessao()
    try:
        r = s.get(f"{URLS[amb]}/dps/{id_dps_}", timeout=30)
        if r.status_code == 404:
            return Resultado("REJEITADA", erros=["o governo informa que esta DPS nao gerou nota"])
        if r.status_code != 200:
            return Resultado("INCERTA", erros=[f"consulta da DPS: HTTP {r.status_code}"])
        chave = r.json()["chaveAcesso"]
        n = s.get(f"{URLS[amb]}/nfse/{chave}", timeout=30)
        xml_nfse = None
        if n.status_code == 200 and n.json().get("nfseXmlGZipB64"):
            xml_nfse = gzip.decompress(base64.b64decode(n.json()["nfseXmlGZipB64"])).decode("utf-8")
        return Resultado("EMITIDA", chave=chave, numero_nfse=_numero_nfse(xml_nfse), xml_nfse=xml_nfse)
    except Exception as ex:
        return Resultado("INCERTA", erros=[f"consulta da DPS falhou: {type(ex).__name__}: {ex}"[:500]])


# ------------------------------------------------------------------ orquestracao (BigQuery + API)

def emitir_pagamento(client, pagamento_id: str) -> Resultado:
    """Emite a NFS-e de UM pagamento da conciliacao. Nunca emite duas vezes: recusa se ja houver tentativa
    EMITIDA/PENDENTE/INCERTA no mesmo ambiente (as duas ultimas se resolvem com resolver_pendentes)."""
    import repo

    amb = ambiente()
    cfg = prestador()
    pag = repo.dados_para_nfse(client, pagamento_id)
    if pag is None:
        return Resultado("REJEITADA", erros=["pagamento nao encontrado"])
    if not pag["NotaFiscal"]:
        return Resultado("REJEITADA", erros=["este pagamento nao pede NF"])
    if amb == "producao" and pag["NFEmitidaEm"] is not None:
        return Resultado("REJEITADA", erros=["NF ja marcada como emitida (talvez pelo site): desmarque antes, se for o caso"])
    aberta = repo.tentativa_nfse_ativa(client, pagamento_id, amb)
    if aberta:
        return Resultado("REJEITADA", erros=[f"ja existe uma emissao {aberta} para este pagamento neste ambiente"])

    tomador = None
    if pag["NotaFiscal"] == "COM_CPF":
        # Doc/Nome ja vem resolvidos por repo.dados_para_nfse: o do pagamento (outra pessoa) ou o do cadastro
        if not documento_valido(pag["Doc"]):
            return Resultado("REJEITADA", erros=[
                "NF em nome de outra pessoa com CPF/CNPJ invalido" if pag["OutroTomador"] else
                "NF com CPF, mas o cliente nao tem CPF valido no cadastro do Simples Vet "
                "(cadastre lá ou use “Trocar tomador”)"])
        tomador = Tomador(pag["Doc"], pag["Nome"] or "")

    serie = int(cfg.get("serie", 1))
    numero = repo.proximo_numero_dps(client, amb, serie)
    xml = assinar(montar_dps(cfg, amb, serie, numero, pag["Valor"], tomador))
    erros_xsd = validar(xml, amb)
    if erros_xsd:  # nada reservado nem enviado: e erro do app (leiaute), nao do pagamento
        return Resultado("REJEITADA", erros=["XSD: " + e for e in erros_xsd[:5]])

    ident = id_dps(cfg, serie, numero)
    emissao_id = uuid.uuid4().hex
    repo.registrar_tentativa_nfse(client, emissao_id, pagamento_id, amb, serie, numero, ident, pag["NotaFiscal"],
                                  pag["Valor"])
    s = _sessao()
    res = enviar(xml, amb, s)
    if res.status == "INCERTA":
        # a resposta se perdeu: pergunta ao governo. So acredita no "gerou"; um "nao gerou" logo apos a falha pode ser
        # so atraso, entao a tentativa fica INCERTA ate resolver_pendentes confirmar mais tarde
        consulta = consultar_dps(ident, amb, s)
        if consulta.status == "EMITIDA":
            res = consulta
    repo.atualizar_tentativa_nfse(client, emissao_id, res.status, res.chave, res.numero_nfse, res.xml_nfse,
                                  "; ".join(res.erros) or None)
    if res.status == "EMITIDA" and amb == "producao":
        repo.marcar_nf_emitida(client, pagamento_id, True)
    return res


def resolver_pendentes(client) -> int:
    """Tentativas PENDENTE/INCERTA (app caiu ou rede falhou no meio): pergunta ao governo o que aconteceu."""
    import repo

    amb = ambiente()
    resolvidas = 0
    for t in repo.tentativas_nfse_abertas(client, amb):
        res = consultar_dps(t["IdDPS"], amb)
        if res.status == "INCERTA":
            continue
        repo.atualizar_tentativa_nfse(client, t["EmissaoId"], res.status, res.chave, res.numero_nfse, res.xml_nfse,
                                      "; ".join(res.erros) or None)
        if res.status == "EMITIDA" and amb == "producao":
            repo.marcar_nf_emitida(client, t["PagamentoId"], True)
        resolvidas += 1
    return resolvidas
