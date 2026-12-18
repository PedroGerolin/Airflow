"""DANFSe (PDF da NFS-e) gerado pelo proprio app, a partir do XML da nota.

Por que gerar aqui: a API nacional de DANFSe (adn.nfse.gov.br/danfse) foi SUSPENSA em 03/08/2026 pela Nota Tecnica
SE/CGNFS-e 008/2026 v1.02 (responde 503); desde entao cada sistema emissor gera o PDF seguindo o modelo do Anexo I da
NT. Este modulo segue a NT: A4 retrato, pagina unica, blocos e colunas nas posicoes sugeridas (item 2.4.5), titulos de
bloco 7pt negrito caixa alta, titulos de campo 6pt negrito, conteudo 7pt, linhas de 0,5pt e borda de 1pt, sombreamento
cinza 5% no cabecalho/titulos/"Emitente"/"Valor liquido + IBS/CBS", QR Code da consulta publica, "-" em campo sem
valor no XML (nota 12) e os textos de bloco suprimido (notas 2-4). Desvios conscientes:
  - fonte Helvetica no lugar de Arial/Microsoft Sans Serif (mesmas metricas; o container nao tem as fontes da Microsoft);
  - sem canhoto (opcional, item 2.3.3) e sem marca d'agua CANCELADA/SUBSTITUIDA (o app ainda nao cancela nota).
So imprime o que esta no XML (item 2.1): nada vem do BigQuery.
"""
from __future__ import annotations

import io
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

from lxml import etree
from reportlab.graphics import renderPDF
from reportlab.graphics.barcode.qr import QrCodeWidget
from reportlab.graphics.shapes import Drawing
from reportlab.lib.colors import Color, black, white
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import cm
from reportlab.lib.utils import simpleSplit
from reportlab.pdfgen import canvas

NS = {"n": "http://www.sped.fazenda.gov.br/nfse"}
LOGO = Path(__file__).parent / "danfse_logo.png"
URL_CONSULTA = "https://www.nfse.gov.br/ConsultaPublica/?tpc=1&chave="

CINZA = Color(0.95, 0.95, 0.95)   # "cinza claro (5% de densidade)"
VERMELHO = Color(1, 0, 0)
F, FB = "Helvetica", "Helvetica-Bold"

# colunas do modelo (cm a partir da borda esquerda da folha) e larguras
X = [0.30, 5.41, 10.51, 15.62]
W1, W2, W3, W4 = 5.09, 10.19, 15.30, 20.40
TOPO, BASE = 0.30, 29.40          # corpo do DANFSe (cm a partir do topo)

# descricoes dos codigos (textos dos XSD oficiais)
EMITENTE = {"1": "Prestador", "2": "Tomador", "3": "Intermediário"}
SITUACAO = {"100": "NFS-e Gerada", "101": "NFS-e de Substituição Gerada",
            "102": "NFS-e de Decisão Judicial ou Administrativa", "103": "NFS-e Avulsa"}
FINALIDADE = {"0": "NFS-e regular"}
AMB_GER = {"1": "Prefeitura", "2": "Sistema Nacional da NFS-e"}
TP_AMB = {"1": "Produção", "2": "Homologação"}
SIMPLES = {"1": "Não Optante", "2": "Optante - Microempreendedor Individual (MEI)",
           "3": "Optante - Microempresa ou Empresa de Pequeno Porte (ME/EPP)"}
REG_AP_SN = {"1": "Regime de apuração dos tributos federais e municipal pelo SN",
             "2": "Regime de apuração dos tributos federais pelo SN e ISSQN por fora do SN conforme respectiva "
                  "legislação municipal do tributo",
             "3": "Regime de apuração dos tributos federais e municipal por fora do SN conforme respectivas "
                  "legislações federal e municipal de cada tributo"}
REG_ESP = {"0": "Nenhum", "1": "Ato Cooperado (Cooperativa)", "2": "Estimativa", "3": "Microempresa Municipal",
           "4": "Notário ou Registrador", "5": "Profissional Autônomo", "6": "Sociedade de Profissionais",
           "9": "Outros"}
TRIB_ISSQN = {"1": "Operação Tributável", "2": "Imunidade", "3": "Exportação de Serviço", "4": "Não Incidência"}
RET_ISSQN = {"1": "Não Retido", "2": "Retido pelo Tomador", "3": "Retido pelo Intermediário"}


# ------------------------------------------------------------------ formatacao

def _dig(s):
    return re.sub(r"\D", "", s or "")


def doc(cnpj=None, cpf=None, nif=None) -> str:
    if cnpj:
        d = _dig(cnpj).zfill(14)
        return f"{d[:2]}.{d[2:5]}.{d[5:8]}/{d[8:12]}-{d[12:]}"
    if cpf:
        d = _dig(cpf).zfill(11)
        return f"{d[:3]}.{d[3:6]}.{d[6:9]}-{d[9:]}"
    return nif or "-"


def cep(v) -> str:
    d = _dig(v)
    if not d:
        return "-"
    d = d.zfill(8)  # o XML guarda CEP como numero: 04603001 vira 4603001
    return f"{d[:2]}.{d[2:5]}-{d[5:]}"


def dinheiro(v) -> str:
    if v in (None, ""):
        return "-"
    try:
        q = Decimal(v).quantize(Decimal("0.01"))
    except InvalidOperation:
        return v
    inteiro, dec = f"{q:,.2f}".split(".")
    return f"R$ {inteiro.replace(',', '.')},{dec}"


def pct(v) -> str:
    if v in (None, ""):
        return "-"
    try:
        return f"{Decimal(v).quantize(Decimal('0.01'))}".replace(".", ",") + "%"
    except InvalidOperation:
        return v


def data(v) -> str:
    return datetime.fromisoformat(v).strftime("%d/%m/%Y") if v else "-"


def data_hora(v) -> str:
    return datetime.fromisoformat(v).strftime("%d/%m/%Y %H:%M:%S") if v else "-"


def cod_trib(nac, mun) -> str:
    n = _dig(nac)
    n = f"{n[:2]}.{n[2:4]}.{n[4:6]}" if len(n) == 6 else (nac or "-")
    return f"{n} / {mun}" if mun else n


def nbs(v) -> str:
    d = _dig(v)
    return f"{d[0]}.{d[1:5]}.{d[5:7]}.{d[7:9]}" if len(d) == 9 else (v or "-")


def corta(texto: str, limite: int) -> str:
    """'Preencher com reticencias (...) caso supere N caracteres' (item 2.4.5)."""
    texto = texto or "-"
    return texto if len(texto) <= limite else texto[: limite - 3] + "..."


# ------------------------------------------------------------------ leitura do XML

class Nota:
    def __init__(self, xml: bytes | str):
        raw = xml.encode("utf-8") if isinstance(xml, str) else xml
        self.r = etree.fromstring(raw)
        self.inf = self.r.find("n:infNFSe", NS)
        self.dps = self.inf.find("n:DPS/n:infDPS", NS)

    def t(self, caminho: str, base=None) -> str | None:
        """Texto de um caminho relativo (ex.: 'prest/regTrib/opSimpNac'), ou None."""
        el = (base if base is not None else self.inf).find("/".join(f"n:{p}" for p in caminho.split("/")), NS)
        return el.text.strip() if el is not None and el.text else None

    def d(self, caminho: str) -> str | None:
        return self.t(caminho, self.dps)

    @property
    def chave(self) -> str:
        return self.inf.get("Id", "")[3:]  # "sem o prefixo NFS"


# ------------------------------------------------------------------ desenho

class Pagina:
    def __init__(self, c: canvas.Canvas):
        self.c = c
        self.y = TOPO

    def _pt(self, x_cm, y_cm):
        """(x, y) em cm a partir do canto superior esquerdo -> pontos do PDF (origem embaixo)."""
        return x_cm * cm, A4[1] - y_cm * cm

    def caixa_cinza(self, x, y, w, h):
        self.c.setFillColor(CINZA)
        px, py = self._pt(x, y + h)
        self.c.rect(px, py, w * cm, h * cm, stroke=0, fill=1)
        self.c.setFillColor(black)

    def linha(self, y):
        self.c.setLineWidth(0.5)
        a, b = self._pt(TOPO, y), self._pt(TOPO + W4, y)
        self.c.line(a[0], a[1], b[0], b[1])

    def texto(self, x, y, s, fonte=F, tam=7, cor=black, centro_w=None):
        self.c.setFont(fonte, tam)
        self.c.setFillColor(cor)
        px, py = self._pt(x, y)
        if centro_w:
            self.c.drawCentredString(px + centro_w * cm / 2, py, s)
        else:
            self.c.drawString(px, py, s)
        self.c.setFillColor(black)

    def campo(self, col, rotulo, valor, w=W1, h=0.63, y=None, rot_tam=6, val_tam=7, cinza=False, caixa_alta=False):
        """Titulo (label) em cima, conteudo embaixo, dentro da celula."""
        y = self.y if y is None else y
        x = X[col]
        if cinza:
            self.caixa_cinza(x, y, w, h)
        self.texto(x + 0.08, y + 0.25, rotulo.upper() if caixa_alta else rotulo, FB, rot_tam)
        # conteudo cabe na largura? (corta com reticencias pelo tamanho real do texto)
        valor = valor or "-"
        limite = w * cm - 0.16 * cm
        while self.c.stringWidth(valor, F, val_tam) > limite and len(valor) > 4:
            valor = valor[:-4] + "..."
        self.texto(x + 0.08, y + 0.52, valor, F, val_tam)

    def titulo_bloco(self, titulo, h=0.63):
        self.linha(self.y)
        self.caixa_cinza(X[0], self.y, W1, h)
        self.texto(X[0] + 0.08, self.y + 0.38, titulo, FB, 7)

    def bloco_suprimido(self, texto):
        """Notas 2-4: bloco sem dados vira uma linha so (altura minima 0,32 cm)."""
        self.linha(self.y)
        self.caixa_cinza(X[0], self.y, W4, 0.40)
        self.texto(X[0] + 0.08, self.y + 0.29, texto, FB, 7)
        self.y += 0.40


def gerar(xml: bytes | str, comprimir: bool = True) -> bytes:
    """PDF (bytes) do DANFSe de uma NFS-e. comprimir=False deixa o texto legivel nos bytes (usado nos testes)."""
    n = Nota(xml)
    buf = io.BytesIO()
    c = canvas.Canvas(buf, pagesize=A4, pageCompression=1 if comprimir else 0)
    c.setTitle(f"DANFSe {n.t('nNFSe') or ''}")
    p = Pagina(c)

    # ---------------- cabecalho
    p.caixa_cinza(TOPO, TOPO, W4, 1.16)
    if LOGO.is_file():
        px, py = p._pt(0.49, 0.44 + 0.85)
        c.drawImage(str(LOGO), px, py, width=4.00 * cm, height=0.85 * cm, preserveAspectRatio=True, mask="auto")
    teste = n.d("tpAmb") == "2"
    p.texto(5.41, 0.62 if teste else 0.75, "DANFSe v2.0", FB, 9, centro_w=W2)
    p.texto(5.41, 0.94 if teste else 1.10, "Documento Auxiliar da NFS-e", FB, 9, centro_w=W2)
    if teste:
        p.texto(5.41, 1.30, "NFS-e SEM VALIDADE JURÍDICA", FB, 9, cor=VERMELHO, centro_w=W2)
    uf = n.t("emit/enderNac/UF")
    if not (n.d("serv/cServ/cTribNac") or "").startswith("99"):
        p.texto(15.62, 0.62, corta(f"Município: {n.t('xLocEmi') or '-'} / {uf or '-'}", 40), F, 8)
    p.texto(15.62, 0.97, f"Ambiente Gerador: {AMB_GER.get(n.t('ambGer'), n.t('ambGer') or '-')}", F, 6)
    p.texto(15.62, 1.22, f"Tipo de Ambiente: {TP_AMB.get(n.d('tpAmb'), '-')}", F, 6)
    p.y = 1.48
    p.linha(p.y)

    # ---------------- dados da NFS-e (rotulos 7pt caixa alta)
    p.campo(0, "CHAVE DE ACESSO DA NFS-E", n.chave, w=W3, h=0.77, rot_tam=7)
    p.y = 2.27
    p.campo(0, "NÚMERO DA NFS-E", n.t("nNFSe"), rot_tam=7)
    p.campo(1, "COMPETÊNCIA DA NFS-E", data(n.d("dCompet")), rot_tam=7)
    p.campo(2, "DATA E HORA DA EMISSÃO DA NFS-E", data_hora(n.t("dhProc")), rot_tam=7)
    p.y = 2.96
    p.campo(0, "NÚMERO DA DPS", n.d("nDPS"), rot_tam=7)
    p.campo(1, "SÉRIE DA DPS", n.d("serie"), rot_tam=7)
    p.campo(2, "DATA E HORA DA EMISSÃO DA DPS", data_hora(n.d("dhEmi")), rot_tam=7)
    p.y = 3.65
    p.campo(0, "EMITENTE DA NFS-E", EMITENTE.get(n.d("tpEmit"), "-"), rot_tam=7, cinza=True)
    p.campo(1, "SITUAÇÃO DA NFS-E", corta(SITUACAO.get(n.t("cStat"), n.t("cStat") or "-"), 40), rot_tam=7)
    p.campo(2, "FINALIDADE", FINALIDADE.get(n.d("finNFSe") or n.d("IBSCBS/finNFSe") or "", "-"), rot_tam=7)
    # QR Code (1,52 x 1,52 cm em X 17,48 / Y 1,67) + texto de autenticidade
    qr = QrCodeWidget(URL_CONSULTA + n.chave, barBorder=0)
    x0, y0, x1, y1 = qr.getBounds()
    lado = 1.52 * cm
    dwg = Drawing(lado, lado, transform=[lado / (x1 - x0), 0, 0, lado / (y1 - y0), 0, 0])
    dwg.add(qr)
    px, py = p._pt(17.48, 1.67 + 1.52)
    renderPDF.draw(dwg, c, px, py)
    for i, linha in enumerate(("A autenticidade desta NFS-e pode ser verificada",
                               "pela leitura deste código QR ou pela consulta da",
                               "chave de acesso no portal nacional da NFS-e")):
        p.texto(15.80, 3.50 + i * 0.22, linha, F, 6)
    p.y = 4.34

    # ---------------- prestador (nome/endereco/contato vem de emit; IM e regime, da DPS)
    p.titulo_bloco("PRESTADOR / FORNECEDOR")
    p.campo(1, "CNPJ / CPF / NIF", doc(n.t("emit/CNPJ"), n.t("emit/CPF")))
    p.campo(2, "Indicador Municipal (Inscrição)", n.d("prest/IM") or n.t("emit/IM"))
    p.campo(3, "Telefone", n.t("emit/fone") or n.d("prest/fone"))
    p.y += 0.63
    p.campo(0, "Nome / Nome Empresarial", corta(n.t("emit/xNome"), 80), w=W2)
    p.campo(2, "Município / Sigla UF", corta(f"{n.t('xLocEmi') or '-'} / {uf or '-'}", 37))
    p.campo(3, "Código IBGE / CEP", f"{n.t('emit/enderNac/cMun') or '-'} / {cep(n.t('emit/enderNac/CEP'))}")
    p.y += 0.63
    end = ", ".join(x for x in (n.t("emit/enderNac/xLgr"), n.t("emit/enderNac/nro"), n.t("emit/enderNac/xCpl"),
                                n.t("emit/enderNac/xBairro")) if x)
    p.campo(0, "Endereço", corta(end, 80), w=W2)
    p.campo(2, "E-mail", corta(n.t("emit/email") or n.d("prest/email"), 80), w=W2)
    p.y += 0.63
    p.campo(0, "Simples Nacional na Data de Competência", corta(SIMPLES.get(n.d("prest/regTrib/opSimpNac"), "-"), 40))
    p.campo(1, "Regime de Apuração Tributária pelo SN",
            corta(REG_AP_SN.get(n.d("prest/regTrib/regApTribSN"), "-"), 80), w=W3)
    p.y += 0.63

    # ---------------- tomador
    toma = n.dps.find("n:toma", NS)
    if toma is None:
        p.bloco_suprimido("TOMADOR/ADQUIRENTE DA OPERAÇÃO NÃO IDENTIFICADO NA NFS-e")
    else:
        t = lambda c_: n.t(c_, toma)  # noqa: E731
        p.titulo_bloco("TOMADOR / ADQUIRENTE")
        p.campo(1, "CNPJ / CPF / NIF", doc(t("CNPJ"), t("CPF"), t("NIF")))
        p.campo(2, "Indicador Municipal (Inscrição)", t("IM"))
        p.campo(3, "Telefone", t("fone"))
        p.y += 0.63
        p.campo(0, "Nome / Nome Empresarial", corta(t("xNome"), 80), w=W2)
        mun = t("end/endNac/cMun")
        p.campo(2, "Município / Sigla UF", mun or t("end/endExt/xCidade"))
        p.campo(3, "Código IBGE / CEP", f"{mun} / {cep(t('end/endNac/CEP'))}" if mun else None)
        p.y += 0.63
        end_t = ", ".join(x for x in (t("end/xLgr"), t("end/nro"), t("end/xCpl"), t("end/xBairro")) if x)
        p.campo(0, "Endereço", corta(end_t, 80) if end_t else None, w=W2)
        p.campo(2, "E-mail", t("email"), w=W2)
        p.y += 0.63

    # ---------------- destinatario e intermediario
    if n.d("IBSCBS/dest/CPF") or n.d("IBSCBS/dest/CNPJ"):
        p.bloco_suprimido("DESTINATÁRIO DA OPERAÇÃO: ver dados no XML da NFS-e")  # nao ocorre no uso do app
    elif toma is not None:
        p.bloco_suprimido("O DESTINATÁRIO É O PRÓPRIO TOMADOR/ADQUIRENTE DA OPERAÇÃO")
    else:
        p.bloco_suprimido("DESTINATÁRIO DA OPERAÇÃO NÃO IDENTIFICADO NA NFS-e")
    if n.dps.find("n:interm", NS) is None:
        p.bloco_suprimido("INTERMEDIÁRIO DA OPERAÇÃO NÃO IDENTIFICADO NA NFS-e")

    # ---------------- servico prestado (a descricao cresce com o espaco que sobrar)
    p.titulo_bloco("SERVIÇO PRESTADO")
    p.campo(1, "Código de Tributação Nacional / Municipal",
            cod_trib(n.d("serv/cServ/cTribNac"), n.d("serv/cServ/cTribMun")))
    p.campo(2, "Código da NBS", nbs(n.d("serv/cServ/cNBS")))
    p.campo(3, "Local da Prestação / Sigla UF / País",
            corta(f"{n.t('xLocPrestacao') or '-'} / {uf or '-'} / {n.d('serv/locPrest/cPaisPrestacao') or 'BR'}", 42))
    p.y += 0.63
    desc_cod = n.t("xTribMun") or n.t("xTribNac") or "-"
    p.texto(X[0] + 0.08, p.y + 0.25, corta(desc_cod, 170), F, 6)
    p.y += 0.38
    # item 2.3.1: o espaco dos blocos suprimidos vai para a descricao; a tributacao comeca, no minimo, onde o modelo
    # a poe (14,43 cm)
    altura_desc = max(1.60, 14.43 - p.y)
    p.texto(X[0] + 0.08, p.y + 0.25, "Descrição do Serviço", FB, 6)
    for i, linha in enumerate(simpleSplit(corta(n.d("serv/cServ/xDescServ"), 1300), F, 7, (W4 - 0.16) * cm)[:7]):
        p.texto(X[0] + 0.08, p.y + 0.52 + i * 0.30, linha, F, 7)
    p.y += altura_desc

    # ---------------- tributacao municipal
    if n.d("valores/trib/tribMun/tribISSQN") is None:
        p.bloco_suprimido("TRIBUTAÇÃO MUNICIPAL (ISSQN) - OPERAÇÃO NÃO SUJEITA AO ISSQN")
    else:
        tm = "valores/trib/tribMun/"
        p.titulo_bloco("TRIBUTAÇÃO MUNICIPAL (ISSQN)")
        p.campo(1, "Tipo de Tributação do ISSQN", TRIB_ISSQN.get(n.d(tm + "tribISSQN"), "-"))
        p.campo(2, "Município / Sigla UF / País de Incidência do ISSQN",
                corta(f"{n.t('xLocIncid') or '-'} / {uf or '-'} / {n.d(tm + 'cPaisResult') or 'BR'}", 42), w=W2)
        p.y += 0.63
        p.campo(0, "Regime Especial de Tributação do ISSQN", REG_ESP.get(n.d("prest/regTrib/regEspTrib"), "-"))
        p.campo(1, "Tipo de Imunidade do ISSQN", n.d(tm + "tpImunidade"))
        susp = {"1": "Exigibilidade Suspensa por Decisão Judicial",
                "2": "Exigibilidade Suspensa por Processo Administrativo"}.get(n.d(tm + "exigSusp/tpSusp") or "")
        p.campo(2, "Suspensão da Exigibilidade do ISSQN", corta(susp, 40) if susp else None)
        p.campo(3, "Número Processo Suspensão", n.d(tm + "exigSusp/nProcesso"))
        p.y += 0.63
        linha_bm = (n.t("valores/tpBM"), n.t("valores/vCalcBM"), n.t("valores/vCalcDR") or n.d("valores/vDedRed/vDR"),
                    n.d("valores/vDescCondIncond/vDescIncond"))
        if any(linha_bm):  # nota 5: linha suprimida quando nao ha nenhum dado nela
            p.campo(0, "Benefício Municipal", linha_bm[0])
            p.campo(1, "Cálculo do BM", dinheiro(linha_bm[1]))
            p.campo(2, "Total Deduções/Reduções", dinheiro(linha_bm[2]))
            p.campo(3, "Desconto Incondicionado", dinheiro(linha_bm[3]))
            p.y += 0.63
        p.campo(0, "BC ISSQN", dinheiro(n.t("valores/vBC")))
        p.campo(1, "Alíquota Aplicada", pct(n.t("valores/pAliqAplic")))
        p.campo(2, "Retenção do ISSQN", RET_ISSQN.get(n.d(tm + "tpRetISSQN"), "-"))
        p.campo(3, "ISSQN Apurado", dinheiro(n.t("valores/vISSQN")))
        p.y += 0.63

    # ---------------- tributacao federal (linha de PIS/COFINS so ate competencia 2026)
    tf = "valores/trib/tribFed/"
    p.titulo_bloco("TRIBUTAÇÃO FEDERAL (EXCETO CBS)")
    p.campo(1, "IRRF", dinheiro(n.d(tf + "vRetIRRF")))
    p.campo(2, "Contribuição Previdenciária - Retida", dinheiro(n.d(tf + "vRetCP")))
    ret_pc = n.d(tf + "piscofins/tpRetPisCofins")
    csll = n.d(tf + "vRetCSLL")
    if ret_pc == "1":
        soma = sum(Decimal(v) for v in (csll, n.d(tf + "piscofins/vPis"), n.d(tf + "piscofins/vCofins")) if v)
        csll = str(soma)
    p.campo(3, "Contribuições Sociais - Retidas", dinheiro(csll))
    p.y += 0.63
    if (n.d("dCompet") or "9999") <= "2026-12-31":
        retido = ret_pc == "1"
        p.campo(0, "PIS - Débito Apuração Própria", "R$ 0,00" if retido else dinheiro(n.d(tf + "piscofins/vPis")))
        p.campo(1, "COFINS - Débito Apuração Própria", "R$ 0,00" if retido else dinheiro(n.d(tf + "piscofins/vCofins")))
        p.campo(2, "Descrição Contrib. Sociais - Retidas", ret_pc, w=W2)
        p.y += 0.63

    # ---------------- IBS / CBS
    ib = "IBSCBS/valores/"
    p.titulo_bloco("TRIBUTAÇÃO IBS / CBS")
    cst = n.d("IBSCBS/valores/trib/gIBSCBS/CST")
    p.campo(1, "CST / cClassTrib", f"{cst} / {n.d('IBSCBS/valores/trib/gIBSCBS/cClassTrib')}" if cst else None)
    ind = n.d("IBSCBS/cIndOp")
    p.campo(2, "Indicador de Operação / Código IBGE Incidência / Município Incidência / Sigla UF",
            f"{ind} / {n.t('IBSCBS/cLocalidadeIncid')} / {n.t('IBSCBS/xLocalidadeIncid')}" if ind else None, w=W2)
    p.y += 0.63
    p.campo(0, "Exclusões e Reduções da Base de Cálculo", dinheiro(n.t("IBSCBS/valores/vCalcReeRepRes")))
    p.campo(1, "Base de Cálculo Após Exclusões e Reduções", dinheiro(n.t(ib + "vBC")))
    p.campo(2, "Red. Alíquota IBS / Red. Alíquota CBS", None)
    p.campo(3, "Alíquota - IBS UF / IBS Mun",
            f"{pct(n.t(ib + 'uf/pIBSUF'))} / {pct(n.t(ib + 'mun/pIBSMun'))}" if n.t(ib + "uf/pIBSUF") else None)
    p.y += 0.63
    p.campo(0, "Alíq. Efetiva Municipal - IBS", pct(n.t(ib + "mun/pAliqEfetMun")))
    p.campo(1, "Valor Apurado Municipal - IBS", dinheiro(n.t("IBSCBS/totCIBS/gIBS/gIBSMunTot/vIBSMun")))
    p.campo(2, "Alíq. Efetiva Estadual - IBS", pct(n.t(ib + "uf/pAliqEfetUF")))
    p.campo(3, "Valor Apurado Estadual - IBS", dinheiro(n.t("IBSCBS/totCIBS/gIBS/gIBSUFTot/vIBSUF")))
    p.y += 0.63
    p.campo(0, "Valor Total Apurado - IBS", dinheiro(n.t("IBSCBS/totCIBS/gIBS/vIBSTot")))
    p.campo(1, "Alíquota - CBS", pct(n.t(ib + "fed/pCBS")))
    p.campo(2, "Alíquota Efetiva - CBS", pct(n.t(ib + "fed/pAliqEfetCBS")))
    p.campo(3, "Valor Total Apurado - CBS", dinheiro(n.t("IBSCBS/totCIBS/gCBS/vCBS")))
    p.y += 0.63

    # ---------------- valor total
    p.linha(p.y)
    p.caixa_cinza(X[0], p.y, W1, 0.67)
    p.texto(X[0] + 0.08, p.y + 0.38, "VALOR TOTAL DA NFS-E", FB, 7)
    p.campo(1, "VALOR DA OPERAÇÃO / SERVIÇO", dinheiro(n.d("valores/vServPrest/vServ")), h=0.67, rot_tam=7)
    p.campo(2, "Desconto Incondicionado", dinheiro(n.d("valores/vDescCondIncond/vDescIncond")), h=0.67)
    p.campo(3, "Desconto Condicionado", dinheiro(n.d("valores/vDescCondIncond/vDescCond")), h=0.67)
    p.y += 0.67
    ibs, cbs = n.t("IBSCBS/totCIBS/gIBS/vIBSTot"), n.t("IBSCBS/totCIBS/gCBS/vCBS")
    p.campo(0, "Total das Retenções (ISSQN / Federais)", dinheiro(n.t("valores/vTotalRet")), h=0.67)
    p.campo(1, "VALOR LÍQUIDO DA NFS-E", dinheiro(n.t("valores/vLiq")), h=0.67, rot_tam=7)
    p.campo(2, "Total do IBS/CBS", dinheiro(str(Decimal(ibs or 0) + Decimal(cbs or 0))) if (ibs or cbs) else None, h=0.67)
    p.campo(3, "VALOR LÍQUIDO DA NFS-E + IBS/CBS", dinheiro(n.t("IBSCBS/totCIBS/vTotNF")), h=0.67, rot_tam=7,
            cinza=True)
    p.y += 0.67

    # ---------------- informacoes complementares (totais aproximados: obrigatorio)
    p.linha(p.y)
    p.texto(X[0] + 0.08, p.y + 0.30, "INFORMAÇÕES COMPLEMENTARES", FB, 7)
    partes = []
    for rotulo, cam in (("Inf. Cont.", "serv/infoCompl/xInfComp"), ("NFS-e Subst.", "subst/chSubstda"),
                        ("Doc. Ref.", "serv/infoCompl/docRef"), ("Cod. Obra", "serv/obra/cObra"),
                        ("Cod. Evt.", "serv/atvEvento/idAtvEvt"), ("Núm. Ped.", "serv/infoCompl/gItemPed/xPed"),
                        ("Item Ped.", "serv/infoCompl/gItemPed/xItemPed")):
        v = n.d(cam)
        if v:
            partes.append(f"{rotulo}: {v}")
    if n.t("xOutInf"):
        partes.append(f"Inf. A. T. Mun.: {n.t('xOutInf')}")
    tt = "valores/trib/totTrib/"
    if n.d(tt + "pTotTribSN"):
        totais = f"Simples Nacional: {pct(n.d(tt + 'pTotTribSN'))}"
    elif n.d(tt + "vTotTrib/vTotTribFed"):
        totais = (f"Federais: {dinheiro(n.d(tt + 'vTotTrib/vTotTribFed'))}; Estaduais: "
                  f"{dinheiro(n.d(tt + 'vTotTrib/vTotTribEst'))}; Municipais: {dinheiro(n.d(tt + 'vTotTrib/vTotTribMun'))}")
    elif n.d(tt + "pTotTrib/pTotTribFed"):
        totais = (f"Federais: {pct(n.d(tt + 'pTotTrib/pTotTribFed'))}; Estaduais: "
                  f"{pct(n.d(tt + 'pTotTrib/pTotTribEst'))}; Municipais: {pct(n.d(tt + 'pTotTrib/pTotTribMun'))}")
    else:
        totais = "-"
    texto = corta(" | ".join(partes), 1997) if partes else ""
    linhas = (simpleSplit(texto, F, 7, (W4 - 0.16) * cm) if texto else []) + \
        [f"Totais Aproximados dos Tributos cfe. Lei nº 12.741/2012: {totais}"]
    for i, linha in enumerate(linhas[:12]):
        p.texto(X[0] + 0.08, p.y + 0.62 + i * 0.30, linha, F, 7)

    # borda da pagina (1 pt)
    c.setLineWidth(1)
    px, py = p._pt(TOPO, BASE)
    c.rect(px, py, W4 * cm, (BASE - TOPO) * cm, stroke=1, fill=0)
    c.showPage()
    c.save()
    return buf.getvalue()


def nome_arquivo(xml: bytes | str) -> str:
    n = Nota(xml)
    return f"NFSe_{n.t('nNFSe') or n.chave}.pdf"


# ------------------------------------------------------------------ pasta de NFS-e do usuario

def _primeiro_nome(texto: str | None) -> str:
    """'joão da silva' -> 'Joao' (sem acento, so letras, primeira maiuscula), como os arquivos que o usuario ja tinha."""
    import unicodedata
    sem_acento = unicodedata.normalize("NFKD", texto or "").encode("ascii", "ignore").decode()
    palavras = re.findall(r"[A-Za-z]+", sem_acento)
    return palavras[0].capitalize() if palavras else ""


def nome_padrao(cliente: str | None, animais: str | None, xml: bytes | str) -> str:
    """Cliente_Paciente_AAAAMMDD (data de emissao da NFS-e). Varios animais: primeiro nome de cada, com hifen."""
    n = Nota(xml)
    pac = "-".join(p for p in (_primeiro_nome(a) for a in re.split(r"[,/]", animais or "")) if p)
    dia = datetime.fromisoformat(n.t("dhProc")).strftime("%Y%m%d") if n.t("dhProc") else "semdata"
    return "_".join(p for p in (_primeiro_nome(cliente) or "Cliente", pac or "Paciente", dia))


def salvar_na_pasta(pasta: str | Path, base: str, pdf: bytes) -> str:
    """Grava <base>.pdf na pasta sem sobrescrever nada: se ja existir, usa <base>_2.pdf, _3... Devolve o nome usado."""
    pasta = Path(pasta)
    for i in range(1, 100):
        nome = f"{base}.pdf" if i == 1 else f"{base}_{i}.pdf"
        destino = pasta / nome
        try:
            with open(destino, "xb") as f:  # "x" = falha se ja existir (nunca sobrescreve)
                f.write(pdf)
            return nome
        except FileExistsError:
            continue
    raise RuntimeError(f"ja existem 99 arquivos {base}*.pdf na pasta")
