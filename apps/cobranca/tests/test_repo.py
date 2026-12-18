"""Testes da camada de dados (repo.py). Funcionam com pytest OU direto: python tests/test_repo.py

- Puros: sem rede.
- Integracao: usam o BigQuery de verdade com a chave da SA cobranca-app (GOOGLE_APPLICATION_CREDENTIALS).
  So mexem em dados de mentira (cliente -1, mes 1999-01) e limpam tudo no finally. Se ja existir um ciclo REAL
  iniciado, o teste que precisa criar ciclo e pulado, para nunca tocar em dado real.
"""
import os
import sys
from datetime import date

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import repo  # noqa: E402

SENTINELA = -1
MES_TESTE = date(1999, 1, 1)


# ---------- puros ----------

def test_normalizar_telefone():
    assert repo.normalizar_telefone("(11) 99999-9999") == "5511999999999"
    assert repo.normalizar_telefone("+55 11 99999-9999") == "5511999999999"
    assert repo.normalizar_telefone("11 3333-4444") == "551133334444"
    assert repo.normalizar_telefone("55 99999-9999") == "5555999999999"  # DDD 55 (RS) nao confunde com o pais
    assert repo.normalizar_telefone("") is None
    assert repo.normalizar_telefone(None) is None
    for ruim in ("123", "99999-999", "(11) 99999-99999999"):
        try:
            repo.normalizar_telefone(ruim)
        except ValueError:
            continue
        raise AssertionError(f"deveria rejeitar {ruim!r}")


def test_formatar_telefone():
    assert repo.formatar_telefone("5511999999999") == "(11) 99999-9999"
    assert repo.formatar_telefone("551133334444") == "(11) 3333-4444"
    assert repo.formatar_telefone(None) == ""


def test_brl():
    assert repo.brl(1234.5) == "R$ 1.234,50"
    assert repo.brl(0) == "R$ 0,00"
    assert repo.brl(None) == "R$ 0,00"
    assert repo.brl(2934.5) == "R$ 2.934,50"


def test_meses():
    assert repo.mes_sugerido(date(2026, 9, 21)) == date(2026, 8, 1)
    assert repo.mes_sugerido(date(2026, 1, 5)) == date(2025, 12, 1)
    assert repo.fim_do_mes(date(2026, 2, 1)) == date(2026, 2, 28)
    assert repo.fim_do_mes(date(2026, 8, 1)) == date(2026, 8, 31)
    assert repo.nome_mes(date(2026, 3, 1)) == "Março/2026"
    assert type(repo.mes_sugerido(date(2026, 9, 21))) is date


def test_rotulos_de_nota_fiscal():
    assert repo.rotulo_nf("COM_CPF") == "Fazer NF com CPF"
    assert repo.rotulo_nf("SEM_CPF") == "Fazer NF sem CPF"
    assert repo.rotulo_nf(None) is None and repo.rotulo_nf(float("nan")) is None and repo.rotulo_nf("") is None
    assert repo.nf_do_rotulo("Fazer NF com CPF") == "COM_CPF"
    assert repo.nf_do_rotulo("Fazer NF sem CPF") == "SEM_CPF"
    for vazio in (None, "", repo.NF_SEM, float("nan")):
        assert repo.nf_do_rotulo(vazio) is None
    try:
        repo.nf_do_rotulo("qualquer coisa")
    except ValueError:
        pass
    else:
        raise AssertionError("rotulo invalido deveria ser rejeitado")


def _sessoes(*linhas):
    return pd.DataFrame(linhas, columns=["DataSessao", "NomeAnimal", "ProdutoServico", "Valor", "Parcial"])


def test_juntar_lista_e_meses():
    assert repo.juntar_lista([]) == "" and repo.juntar_lista(["Mel"]) == "Mel"
    assert repo.juntar_lista(["Mel", "Thor"]) == "Mel e Thor"
    assert repo.juntar_lista(["A", "B", "C"]) == "A, B e C"
    assert repo.juntar_lista(["Mel", "", None]) == "Mel", "vazio e None nao viram texto ('None')"
    assert repo.mes_extenso(date(2026, 8, 1)) == "agosto de 2026"
    assert repo.mes_extenso(date(2026, 3, 1)) == "março de 2026"


def test_marcadores_desconhecidos():
    assert repo.marcadores_desconhecidos("Oi {nome_contato}, {total} {mes} {animais} {lista_sessoes} {nome_cliente}") == []
    assert repo.marcadores_desconhecidos("Chave {pix} e {nome_contat} e {pix}") == ["pix", "nome_contat"]
    assert repo.marcadores_desconhecidos("") == [] and repo.marcadores_desconhecidos(None) == []


def test_formatar_sessoes_um_mes():
    s = _sessoes((date(2026, 8, 12), "Thor", "Acupuntura", 150, True), (date(2026, 8, 5), "Mel", "Fisioterapia", 120, False))
    assert repo.formatar_sessoes(s) == ("05/08 - Mel - Fisioterapia - R$ 120,00\n"
                                        "12/08 - Thor - Acupuntura - R$ 150,00 (baixa parcial)")
    assert repo.formatar_sessoes(_sessoes()) == ""


def test_formatar_sessoes_varios_meses_com_subtotal():
    s = _sessoes((date(2026, 8, 5), "Mel", "Fisioterapia", 120, False), (date(2026, 7, 10), "Mel", "Fisioterapia", 100.5, False),
                 (date(2026, 7, 20), "Mel", "Fisioterapia", 100, False))
    esperado = ("*Julho/2026*\n10/07 - Mel - Fisioterapia - R$ 100,50\n20/07 - Mel - Fisioterapia - R$ 100,00\n"
                "Subtotal: R$ 200,50\n\n"
                "*Agosto/2026*\n05/08 - Mel - Fisioterapia - R$ 120,00\nSubtotal: R$ 120,00")
    assert repo.formatar_sessoes(s) == esperado


def test_montar_contexto_e_renderizar():
    s = _sessoes((date(2026, 8, 5), "Thor", "Fisioterapia", 120, False), (date(2026, 8, 6), "Mel", "Acupuntura", 80, False))
    linha = {"NomeContato": "Maria", "NomeCliente": "Maria da Silva", "MesCiclo": date(2026, 8, 1), "TotalEmAberto": 200}
    ctx = repo.montar_contexto(linha, s)
    assert ctx["animais"] == "Mel e Thor" and ctx["mes"] == "agosto de 2026" and ctx["total"] == "R$ 200,00"
    texto = "Bom dia, {nome_contato}! Sessões de {animais} até {mes}:\n{lista_sessoes}\n*Total: {total}* {pix}"
    r = repo.renderizar_mensagem(texto, ctx)
    assert r.startswith("Bom dia, Maria! Sessões de Mel e Thor até agosto de 2026:\n05/08 - Thor")
    assert "*Total: R$ 200,00*" in r and "{pix}" in r, "marcador desconhecido fica como esta (aparece na conferencia)"
    # valor com chaves nao e reprocessado (uma passada so)
    assert repo.renderizar_mensagem("{nome_contato}", {"nome_contato": "{total}", "total": "X"}) == "{total}"


def test_link_whatsapp():
    url, com_texto = repo.link_whatsapp("5511999999999", "Olá!\n*Total*: R$ 1,00")
    assert com_texto and url.startswith("https://web.whatsapp.com/send?phone=5511999999999&text="), "abre direto no WhatsApp Web"
    assert "wa.me" not in url
    assert "%0A" in url and "%2A" in url and "%C3%A1" in url, "quebra de linha, asterisco e acento precisam ir codificados"
    assert " " not in url and "\n" not in url
    longo, incluido = repo.link_whatsapp("5511999999999", "x" * 3000)
    base = "https://web.whatsapp.com/send?phone=5511999999999"
    assert longo == base and incluido is False, "texto longo: link sem texto"
    assert repo.link_whatsapp("5511999999999", None) == (base, False)


def test_resumo_por_estado():
    df = pd.DataFrame({"EstadoFila": ["A_COBRAR", "A_COBRAR", "COBRADO"], "TotalEmAberto": [100.0, 50.5, 10.0]})
    r = repo.resumo_por_estado(df)
    assert r["A_COBRAR"] == (2, 150.5) and r["COBRADO"] == (1, 10.0)
    assert r["INCOBRAVEL"] == (0, 0.0)
    assert repo.resumo_por_estado(pd.DataFrame(columns=["EstadoFila", "TotalEmAberto"]))["A_COBRAR"] == (0, 0.0)


# ---------- integracao (BigQuery real) ----------

def _cliente():
    return repo.get_client()


def _limpar(c):
    repo._q(c, f"DELETE FROM {repo.T_CICLOS} WHERE MesReferencia = @m", m=("DATE", MES_TESTE))
    repo._q(c, f"DELETE FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA))
    repo._q(c, f"DELETE FROM {repo.T_ENVIOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA))
    repo._q(c, f"DELETE FROM {repo.T_HISTORICO} WHERE CodigoCliente = @k", k=("INT64", SENTINELA))
    repo._q(c, f"DELETE FROM {repo.T_CONCILIACAO} WHERE CodigoCliente = @k", k=("INT64", SENTINELA))
    repo._q(c, f"DELETE FROM {repo.T_ENVIOS_AVULSOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA))


def test_ciclo_idempotente():
    c = _cliente()
    try:
        assert repo.iniciar_ciclo(c, MES_TESTE) is True
        assert repo.iniciar_ciclo(c, MES_TESTE) is False, "iniciar duas vezes nao pode duplicar"
        n = list(repo._q(c, f"SELECT COUNT(*) AS n FROM {repo.T_CICLOS} WHERE MesReferencia = @m", m=("DATE", MES_TESTE)))[0]["n"]
        assert n == 1
        assert MES_TESTE in repo.ciclos_iniciados(c)
        try:
            repo.iniciar_ciclo(c, date(2026, 8, 15))
        except ValueError:
            pass
        else:
            raise AssertionError("mes que nao e dia 1 deveria ser rejeitado")
    finally:
        _limpar(c)


def test_contato_crud():
    c = _cliente()
    try:
        repo.salvar_contato(c, SENTINELA, "  Maria (filha) ", "(11) 99999-9999", " obs ", revisado=False)
        repo.salvar_contato(c, SENTINELA, "Maria (filha)", "(11) 99999-9999", "obs", revisado=False)  # MERGE: nao duplica
        df = repo._q(c, f"SELECT * FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA)).to_dataframe()
        assert len(df) == 1, "MERGE nao pode duplicar a linha"
        r = df.iloc[0]
        assert r["NomeContato"] == "Maria (filha)" and r["TelefoneWhatsapp"] == "5511999999999"
        assert r["Situacao"] == "ATIVO" and pd.isna(r["RevisadoEm"])
        repo.salvar_contato(c, SENTINELA, "Maria (filha)", "11 98888-7777", None, revisado=True)
        r = repo._q(c, f"SELECT * FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA)).to_dataframe().iloc[0]
        assert r["TelefoneWhatsapp"] == "5511988887777" and not pd.isna(r["RevisadoEm"]) and pd.isna(r["Observacao"])
        repo.definir_situacao(c, SENTINELA, "INCOBRAVEL")
        repo.definir_nao_cobrar(c, SENTINELA, date(2026, 8, 1))
        r = repo._q(c, f"SELECT * FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA)).to_dataframe().iloc[0]
        assert r["Situacao"] == "INCOBRAVEL" and r["NaoCobrarNoCiclo"] == date(2026, 8, 1)
        repo.definir_nao_cobrar(c, SENTINELA, None)
        r = repo._q(c, f"SELECT * FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA)).to_dataframe().iloc[0]
        assert pd.isna(r["NaoCobrarNoCiclo"])
        try:
            repo.definir_situacao(c, SENTINELA, "QUALQUER")
        except ValueError:
            pass
        else:
            raise AssertionError("situacao invalida deveria ser rejeitada")
        assert SENTINELA in repo.contatos_df(c)["CodigoCliente"].tolist()
    finally:
        _limpar(c)


def test_nota_fiscal_padrao_do_cliente():
    """contatos.NotaFiscal e so a NF PADRAO (pre-preenche a NF do pagamento); cria o contato se nao existir."""
    c = _cliente()

    def linha():
        return repo._q(c, f"SELECT * FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA)).to_dataframe().iloc[0]

    try:
        repo.salvar_contato(c, SENTINELA, "Teste", None, None, revisado=False)
        repo.definir_nota_fiscal(c, SENTINELA, "COM_CPF")
        assert linha()["NotaFiscal"] == "COM_CPF"
        repo.definir_nota_fiscal(c, SENTINELA, "SEM_CPF")
        assert linha()["NotaFiscal"] == "SEM_CPF"
        repo.definir_nota_fiscal(c, SENTINELA, None)
        assert pd.isna(linha()["NotaFiscal"])
        try:
            repo.definir_nota_fiscal(c, SENTINELA, "XPTO")
        except ValueError:
            pass
        else:
            raise AssertionError("valor invalido deveria ser rejeitado")
        assert "NotaFiscal" in repo.contatos_df(c).columns
    finally:
        _limpar(c)


def test_registrar_pagamento_e_confirmar_baixa():
    c = _cliente()
    try:
        pid = repo.registrar_pagamento(c, date(2026, 10, 5), 123.45, "  Fulano de Tal  ", "PIX", SENTINELA,
                                       "  teste  ")
        assert pid and isinstance(pid, str)

        def linha():
            df = repo.pagamentos_conciliacao(c, so_pendentes=False)
            return df[df["PagamentoId"] == pid].iloc[0]

        r = linha()
        assert r["NomeNoExtrato"] == "Fulano de Tal" and r["Observacao"] == "teste"
        assert float(r["Valor"]) == 123.45 and r["FormaPagamento"] == "PIX"
        assert "Animais" in r.index and pd.isna(r["Animais"]), "traz os animais (cliente de mentira nao tem nenhum)"
        assert pd.isna(r["BaixaConfirmadaEm"]), "comeca pendente"

        pendentes = repo.pagamentos_conciliacao(c, so_pendentes=True)
        assert pid in set(pendentes["PagamentoId"])

        assert repo.confirmar_baixa_pagamento(c, pid, True) == 1
        assert not pd.isna(linha()["BaixaConfirmadaEm"])
        pendentes = repo.pagamentos_conciliacao(c, so_pendentes=True)
        assert pid not in set(pendentes["PagamentoId"]), "confirmado sai dos pendentes"

        assert repo.confirmar_baixa_pagamento(c, pid, False) == 1
        assert pd.isna(linha()["BaixaConfirmadaEm"]), "desconfirmar volta a NULL"
        assert repo.confirmar_baixa_pagamento(c, "id-que-nao-existe", True) == 0

        for forma, nome, valor, codigo, erro in [
            ("Boleto", "x", 10, SENTINELA, "forma"), ("PIX", "   ", 10, SENTINELA, "nome"),
            ("PIX", "x", 0, SENTINELA, "valor"), ("PIX", "x", -5, SENTINELA, "valor"),
            ("PIX", "x", 10, None, "cliente"), ("PIX", "x", None, SENTINELA, "valor vazio"),
        ]:
            try:
                repo.registrar_pagamento(c, date(2026, 10, 5), valor, nome, forma, codigo)
            except ValueError:
                continue
            raise AssertionError(f"deveria rejeitar: forma={forma!r} nome={nome!r} valor={valor!r} codigo={codigo!r}")
        try:
            repo.registrar_pagamento(c, date(2026, 10, 5), 10, "x", "PIX", SENTINELA, nota_fiscal="XPTO")
        except ValueError:
            pass
        else:
            raise AssertionError("NF invalida deveria ser rejeitada")
        assert pd.isna(r["NotaFiscal"]), "sem nota_fiscal, o pagamento nao pede NF"

        assert repo.excluir_pagamento(c, pid) == 1
        assert pid not in set(repo.pagamentos_conciliacao(c, so_pendentes=False)["PagamentoId"]), "excluido some"
        assert repo.excluir_pagamento(c, pid) == 0, "excluir de novo nao acha nada"
    finally:
        _limpar(c)


def test_nf_por_pagamento():
    """NF decidida no pagamento: aparece em notas_fiscais() como pendente, marca/desmarca emitida, e tirar a NF
    apaga a marca. Pagamento sem NF nunca entra na lista nem aceita 'emitida'."""
    c = _cliente()

    def nfs():
        df = repo.notas_fiscais(c)
        return df.set_index("PagamentoId")

    try:
        com_nf = repo.registrar_pagamento(c, date(2026, 11, 4), 90, "Fulano", "PIX", SENTINELA, nota_fiscal="COM_CPF")
        sem_nf = repo.registrar_pagamento(c, date(2026, 11, 4), 50, "Fulano", "Dinheiro", SENTINELA)
        lista = nfs()
        assert com_nf in lista.index and sem_nf not in lista.index, "so pagamento com NF entra na aba Notas fiscais"
        r = lista.loc[com_nf]
        assert r["NotaFiscal"] == "COM_CPF" and pd.isna(r["NFEmitidaEm"]) and float(r["Valor"]) == 90
        assert not bool(r["TemCPF"]), "cliente de mentira nao tem CPF no cadastro"

        assert repo.marcar_nf_emitida(c, com_nf, True) == 1
        emitida = nfs().loc[com_nf, "NFEmitidaEm"]
        assert pd.notna(emitida)
        assert repo.marcar_nf_emitida(c, com_nf, True) == 1 and nfs().loc[com_nf, "NFEmitidaEm"] == emitida, \
            "marcar de novo nao muda a data da emissao"
        assert repo.marcar_nf_emitida(c, com_nf, False) == 1 and pd.isna(nfs().loc[com_nf, "NFEmitidaEm"])
        assert repo.marcar_nf_emitida(c, sem_nf, True) == 0, "pagamento sem NF: marcar emitida e ignorado"

        repo.marcar_nf_emitida(c, com_nf, True)
        assert repo.definir_nf_pagamento(c, com_nf, "SEM_CPF") == 1
        r = nfs().loc[com_nf]
        assert r["NotaFiscal"] == "SEM_CPF" and pd.notna(r["NFEmitidaEm"]), "trocar o tipo nao apaga a emissao"
        assert repo.definir_nf_pagamento(c, com_nf, None) == 1
        assert com_nf not in nfs().index, "tirar a NF tira o pagamento da lista"
        linha = repo.pagamentos_conciliacao(c, so_pendentes=False).set_index("PagamentoId").loc[com_nf]
        assert pd.isna(linha["NotaFiscal"]) and pd.isna(linha["NFEmitidaEm"]), "e apaga a marca de emitida"

        assert repo.definir_nf_pagamento(c, sem_nf, "SEM_CPF") == 1, "da para pedir NF num pagamento ja registrado"
        assert sem_nf in nfs().index
        assert repo.definir_nf_pagamento(c, "id-que-nao-existe", "SEM_CPF") == 0
        try:
            repo.definir_nf_pagamento(c, sem_nf, "XPTO")
        except ValueError:
            pass
        else:
            raise AssertionError("NF invalida deveria ser rejeitada")
    finally:
        _limpar(c)


def test_tomador_alternativo():
    """NF em nome de outra pessoa: digitado no pagamento, padrao do contato (copiado no SQL), troca depois do registro,
    volta ao cadastro, e dados_para_nfse resolve quem vai na nota. O documento so aparece mascarado nas listas."""
    c = _cliente()
    cpf, cnpj = "52998224725", "11222333000181"  # numeros de exemplo com digitos validos
    try:
        for doc, nome in (("52998224724", "X"), (cpf, ""), ("", "So o nome")):
            try:
                repo.registrar_pagamento(c, date(2026, 12, 7), 10, "x", "PIX", SENTINELA, nota_fiscal="COM_CPF",
                                         tomador_doc=doc, tomador_nome=nome)
            except ValueError:
                continue
            raise AssertionError(f"aceitou tomador {doc!r}/{nome!r}")
        try:
            repo.registrar_pagamento(c, date(2026, 12, 7), 10, "x", "PIX", SENTINELA, nota_fiscal="SEM_CPF",
                                     tomador_doc=cpf, tomador_nome="Fulana")
        except ValueError:
            pass
        else:
            raise AssertionError("tomador exige NF com CPF")

        digitado = repo.registrar_pagamento(c, date(2026, 12, 7), 100, "x", "PIX", SENTINELA, nota_fiscal="COM_CPF",
                                            tomador_doc="529.982.247-25", tomador_nome=" Fulana Pagadora ")
        d = repo.dados_para_nfse(c, digitado)
        assert d["OutroTomador"] and d["Doc"] == cpf and d["Nome"] == "Fulana Pagadora"
        r = repo.notas_fiscais(c).set_index("PagamentoId").loc[digitado]
        assert r["TomadorNome"] == "Fulana Pagadora" and r["TomadorDocMascarado"] == "***.982.247-**"
        assert bool(r["TemCPF"]), "com tomador, nao avisa 'sem CPF no cadastro'"
        lista = repo.pagamentos_conciliacao(c, so_pendentes=False)
        assert "TomadorDoc" not in lista.columns, "o documento inteiro nao chega a tela"

        repo.salvar_contato(c, SENTINELA, "Teste", None, None, False)  # cliente de mentira: sem cadastro para copiar
        repo.definir_tomador_padrao(c, SENTINELA, cnpj, "EMPRESA PAGADORA LTDA")
        busca = repo.clientes_com_animais(c)  # SENTINELA nao esta no cadastro: confere direto no contato
        assert "TomadorPadraoDocMascarado" in busca.columns
        do_padrao = repo.registrar_pagamento(c, date(2026, 12, 7), 50, "x", "PIX", SENTINELA, nota_fiscal="COM_CPF",
                                             usar_tomador_padrao=True)
        d = repo.dados_para_nfse(c, do_padrao)
        assert d["Doc"] == cnpj and d["Nome"] == "EMPRESA PAGADORA LTDA", "padrao copiado no INSERT"
        sem_nf = repo.registrar_pagamento(c, date(2026, 12, 7), 50, "x", "PIX", SENTINELA, usar_tomador_padrao=True)
        assert not repo.dados_para_nfse(c, sem_nf)["OutroTomador"], "sem NF, o padrao nao e copiado"

        assert repo.definir_tomador_pagamento(c, sem_nf, cpf, "Fulana") == 1
        d = repo.dados_para_nfse(c, sem_nf)
        assert d["Doc"] == cpf and d["NotaFiscal"] == "COM_CPF", "trocar o tomador ja pede NF com CPF"
        assert repo.definir_tomador_pagamento(c, sem_nf, None, None) == 1
        d = repo.dados_para_nfse(c, sem_nf)
        assert not d["OutroTomador"] and d["Doc"] is None, "voltou ao cadastro (cliente de mentira: sem CPF)"

        repo.marcar_nf_emitida(c, digitado, True)
        assert repo.definir_tomador_pagamento(c, digitado, cnpj, "Outra") == 0, "NF emitida nao muda o tomador"
        repo.definir_tomador_padrao(c, SENTINELA, None, None)
        padrao = repo._q(c, f"SELECT TomadorPadraoDoc FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k",
                         k=("INT64", SENTINELA)).to_dataframe()
        assert padrao["TomadorPadraoDoc"].isna().all(), "padrao apagado"
    finally:
        _limpar(c)


def test_clientes_com_animais_busca():
    """So leitura: a lista para a busca manual de cliente na conciliacao tem 1 linha por cliente, com a NF
    padrao (so COM_CPF/SEM_CPF/vazio) e se ja tem contato."""
    df = repo.clientes_com_animais(_cliente())
    assert not df.empty
    assert df["CodigoCliente"].is_unique
    assert df["Nome"].notna().all()
    assert set(df["NotaFiscal"].dropna()) <= {"COM_CPF", "SEM_CPF"}
    assert df["TemContato"].notna().all()
    assert not df[df["NotaFiscal"].notna()]["TemContato"].eq(False).any(), "quem tem NF padrao tem contato"


def test_envios_registrar_e_desfazer():
    c = _cliente()
    try:
        id1 = repo.registrar_envio(c, SENTINELA, MES_TESTE, "Inicial", "Maria", "5511999999999", 630.5, "texto 1 — ação")
        id2 = repo.registrar_envio(c, SENTINELA, MES_TESTE, "Lembrete", "Maria", "5511999999999", 630.5, "texto 2")
        assert id1 != id2
        df = repo._q(c, f"SELECT * FROM {repo.T_ENVIOS} WHERE CodigoCliente = @k ORDER BY EnviadoEm", k=("INT64", SENTINELA)).to_dataframe()
        assert len(df) == 2 and df.iloc[0]["MensagemNome"] == "Inicial" and df.iloc[0]["TextoEnviado"] == "texto 1 — ação"
        assert float(df.iloc[0]["ValorNoEnvio"]) == 630.5 and df.iloc[0]["MesReferencia"] == MES_TESTE
        assert repo.desfazer_ultimo_envio(c, SENTINELA, MES_TESTE) == 1
        resto = repo._q(c, f"SELECT MensagemNome FROM {repo.T_ENVIOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA)).to_dataframe()
        assert resto["MensagemNome"].tolist() == ["Inicial"], "desfazer apaga o MAIS RECENTE"
        assert repo.desfazer_ultimo_envio(c, SENTINELA, MES_TESTE) == 1
        assert repo.desfazer_ultimo_envio(c, SENTINELA, MES_TESTE) == 0, "sem envios: nada a desfazer"
        assert repo.desfazer_ultimo_envio(c, SENTINELA, date(1999, 2, 1)) == 0, "outro ciclo nao e afetado"
    finally:
        _limpar(c)


def test_pets_com_artigo_pelo_sexo():
    assert repo.pets_com_artigo([("Thor", "Macho")], True) == "do Thor"
    assert repo.pets_com_artigo([("Mel", "Fêmea")], True) == "da Mel"
    assert repo.pets_com_artigo([("Mel", "Fêmea"), ("Thor", "Macho")], True) == "da Mel e do Thor"
    assert repo.pets_com_artigo([("Rex", ""), ("Mel", "Fêmea")], True) == "de Rex e da Mel", "sem sexo: 'de'"
    assert repo.pets_com_artigo([("A", "Macho"), ("B", "Fêmea"), ("C", None)], False) == "o A, a B e C"
    assert repo.pets_com_artigo([("Rex", "Indeterminado")], False) == "Rex"
    assert repo.pets_com_artigo([], True) == ""


def test_marcadores_de_pet_na_cobranca_e_nas_outras():
    sessoes = pd.DataFrame([(date(2026, 8, 5), "Thor", "Fisio", 100, False, "Macho"),
                            (date(2026, 8, 6), "Thor", "Fisio", 100, False, "Macho"),
                            (date(2026, 8, 7), "Mel", "Fisio", 100, False, "Fêmea")],
                           columns=["DataSessao", "NomeAnimal", "ProdutoServico", "Valor", "Parcial", "Sexo"])
    linha = {"NomeContato": "Maria", "NomeCliente": "Maria S", "MesCiclo": date(2026, 8, 1), "TotalEmAberto": 300}
    ctx = repo.montar_contexto(linha, sessoes)
    assert ctx["animais"] == "Mel e Thor" and ctx["do_pet"] == "da Mel e do Thor" and ctx["o_pet"] == "a Mel e o Thor"
    sem_sexo = repo.montar_contexto(linha, sessoes.drop(columns="Sexo"))
    assert sem_sexo["do_pet"] == "de Mel e de Thor", "sem a coluna Sexo nao quebra"
    av = repo.contexto_avulso("Ana", "Ana B", [("Thor", "Macho")])
    texto = repo.renderizar_mensagem("Oi {nome_contato}, fotos {do_pet}; total {total}", av)
    assert texto == "Oi Ana, fotos do Thor; total {total}", "na mensagem avulsa {total} fica escrito (sem valor)"


def test_envio_avulso_nao_conta_como_cobranca():
    c = _cliente()
    try:
        antes = repo._q(c, f"SELECT COUNT(*) n FROM {repo.T_ENVIOS} WHERE CodigoCliente = @k",
                        k=("INT64", SENTINELA)).to_dataframe()["n"][0]
        repo.registrar_envio_avulso(c, SENTINELA, "Msg teste", "Teste", "5511999999999", "texto 1")
        repo.registrar_envio_avulso(c, SENTINELA, "Msg teste", "Teste", "5511999999999", "texto 2")
        depois = repo._q(c, f"SELECT COUNT(*) n FROM {repo.T_ENVIOS} WHERE CodigoCliente = @k",
                         k=("INT64", SENTINELA)).to_dataframe()["n"][0]
        assert antes == depois, "envio avulso nunca vai para envios (a tabela da cobranca)"
        df = repo.envios_avulsos_df(c)
        assert (df["CodigoCliente"] == SENTINELA).sum() == 2
        assert repo.desfazer_ultimo_envio_avulso(c, SENTINELA, "Msg teste") == 1
        df = repo.envios_avulsos_df(c)
        restou = df[df["CodigoCliente"] == SENTINELA]
        assert restou["TextoEnviado"].tolist() == ["texto 1"], "desfazer apaga so o mais recente"
        assert repo.desfazer_ultimo_envio_avulso(c, SENTINELA, "Outra msg") == 0
    finally:
        _limpar(c)


def test_clientes_para_avulsas():
    """So leitura no cadastro real: todo mundo tem pet vivo, telefone ou None, e nenhum incobravel."""
    c = _cliente()
    df = repo.clientes_para_avulsas(c, "mensagem que nao existe")
    assert not df.empty and df["CodigoCliente"].is_unique
    assert df["UltimoEnvioMensagem"].isna().all()
    assert all(len(p) > 0 for p in df["Pets"]), "so cliente com pet vivo"
    mortos = repo._q(c, f"""SELECT CAST(Cliente_Codigo AS INT64) AS k, Nome FROM {repo.T_ANIMALS}
                            WHERE VivoMorto <> 'Vivo'""").to_dataframe()
    vivos = repo._q(c, f"""SELECT CAST(Cliente_Codigo AS INT64) AS k, Nome FROM {repo.T_ANIMALS}
                           WHERE VivoMorto = 'Vivo'""").to_dataframe()
    so_mortos = set(map(tuple, mortos.values)) - set(map(tuple, vivos.values))
    nos_pets = {(int(r["CodigoCliente"]), p["Nome"]) for _, r in df.iterrows() for p in r["Pets"]}
    assert not (so_mortos & nos_pets), "pet falecido nunca entra"
    inc = repo._q(c, f"SELECT CodigoCliente FROM {repo.T_CONTATOS} WHERE Situacao = 'INCOBRAVEL'").to_dataframe()
    assert not set(inc["CodigoCliente"]) & set(df["CodigoCliente"]), "incobravel fica de fora"


def test_mensagens_crud_e_uma_inicial_so():
    c = _cliente()
    tabela = f"`{repo.PROJECT}.FisioVet_App.mensagens_teste`"   # copia descartavel: nunca mexe nos modelos reais
    repo._q(c, f"DROP TABLE IF EXISTS {tabela}")
    repo._q(c, f"CREATE TABLE {tabela} LIKE {repo.T_MENSAGENS}")
    try:
        repo.salvar_mensagem(c, "A", "texto A", eh_inicial=True, tabela=tabela)
        repo.salvar_mensagem(c, "B", "texto B", eh_inicial=False, tabela=tabela)
        df = repo.mensagens_df(c, tabela)
        assert len(df) == 2 and df[df["EhInicial"]]["Nome"].tolist() == ["A"]
        repo.salvar_mensagem(c, "B", "texto B novo", eh_inicial=True, tabela=tabela)
        df = repo.mensagens_df(c, tabela)
        assert len(df) == 2, "MERGE nao duplica"
        assert df[df["EhInicial"]]["Nome"].tolist() == ["B"], "marcar B como inicial desmarca A"
        assert df[df["Nome"] == "B"].iloc[0]["Texto"] == "texto B novo"
        repo.salvar_mensagem(c, "A", "texto A", ativo=False, tabela=tabela)
        assert bool(repo.mensagens_df(c, tabela).set_index("Nome").loc["A", "Ativo"]) is False
        repo.salvar_mensagem(c, "D", "texto D", tabela=tabela, tipo="OUTRA")
        df = repo.mensagens_df(c, tabela).set_index("Nome")
        assert df.loc["D", "Tipo"] == "OUTRA" and df.loc["A", "Tipo"] == "COBRANCA"
        try:
            repo.salvar_mensagem(c, "D", "texto D", eh_inicial=True, tabela=tabela, tipo="OUTRA")
        except ValueError:
            pass
        else:
            raise AssertionError("mensagem do tipo OUTRA nao pode ser a inicial")
        for nome, texto in (("", "x"), ("   ", "x"), ("C", ""), ("C", "   "), ("x" * 61, "x")):
            try:
                repo.salvar_mensagem(c, nome, texto, tabela=tabela)
            except ValueError:
                continue
            raise AssertionError(f"deveria rejeitar nome={nome!r} texto={texto!r}")
    finally:
        repo._q(c, f"DROP TABLE IF EXISTS {tabela}")


def test_mensagens_reais_para_a_fila():
    """So leitura, com o ciclo real: monta a mensagem de cada cliente da fila e confere consistencia."""
    c = _cliente()
    if not repo.ciclos_iniciados(c):
        print("  (pulado: nenhum ciclo iniciado)")
        return
    fila = repo.fila(c)
    if fila.empty:
        return
    todas = repo.sessoes_clientes(c, fila["CodigoCliente"].astype(int).tolist())
    modelo = "{nome_contato}|{nome_cliente}|{animais}|{mes}|{lista_sessoes}|{total}"
    for _, linha in fila.iterrows():
        s = todas[todas["CodigoCliente"] == linha["CodigoCliente"]]
        assert len(s) == int(linha["QtdSessoes"])
        assert abs(float(sum(s["Valor"])) - float(linha["TotalEmAberto"])) < 0.005, "soma das sessoes = total da fila"
        msg = repo.renderizar_mensagem(modelo, repo.montar_contexto(linha, s))
        assert "{" not in msg, f"marcador nao resolvido: {msg!r}"
        assert repo.brl(linha["TotalEmAberto"]) in msg
        assert msg.count(" - R$ ") == len(s), "uma linha por sessao"
        url, _ = repo.link_whatsapp(linha["TelefoneWhatsapp"] or "0", msg)
        assert url.startswith("https://web.whatsapp.com/send?phone=")
    for m in repo.mensagens_df(c).itertuples():
        assert repo.marcadores_desconhecidos(m.Texto) == [], f"modelo {m.Nome!r} tem marcador desconhecido"


def test_notas_fiscais_reais():
    """So leitura: invariantes da lista de NF (uma linha por pagamento que pediu NF), sem assumir nenhum
    pagamento especifico. A lista sai inteira de conciliacao_pagamentos: nunca inventa pagamento."""
    c = _cliente()
    nf = repo.notas_fiscais(c)
    if nf.empty:
        print("  (pulado: nenhum pagamento com NF)")
        return
    assert nf["PagamentoId"].is_unique
    assert set(nf["NotaFiscal"]) <= {"COM_CPF", "SEM_CPF"}
    assert (nf["Valor"].astype(float) > 0).all()
    pend = nf["NFEmitidaEm"].isna().tolist()
    assert pend == sorted(pend, reverse=True), "pendentes primeiro"
    com_nf = repo._q(c, f"SELECT COUNT(*) AS n FROM {repo.T_CONCILIACAO} WHERE NotaFiscal IS NOT NULL").to_dataframe()
    assert int(com_nf["n"].iloc[0]) == len(nf)


def test_iniciar_novo_ciclo_fotografa_antes_de_iniciar():
    """Ordem: fotografa o ciclo atual e SO ENTAO inicia o novo; se a foto falhar, o novo NAO inicia.
    Usa funcoes substitutas: nunca fotografa o ciclo real."""
    chamadas = []
    originais = (repo.ciclo_atual, repo.fechar_ciclo, repo.iniciar_ciclo)
    try:
        repo.ciclo_atual = lambda c: date(2026, 8, 1)
        repo.fechar_ciclo = lambda c, m: chamadas.append(("fechar", m)) or 5
        repo.iniciar_ciclo = lambda c, m: chamadas.append(("iniciar", m)) or True
        r = repo.iniciar_novo_ciclo(None, date(2026, 9, 1))
        assert chamadas == [("fechar", date(2026, 8, 1)), ("iniciar", date(2026, 9, 1))], chamadas
        assert r == {"fotografados": 5, "ciclo_fechado": date(2026, 8, 1), "criado": True}

        chamadas.clear()

        def falha(c, m):
            raise RuntimeError("foto falhou")
        repo.fechar_ciclo = falha
        try:
            repo.iniciar_novo_ciclo(None, date(2026, 9, 1))
        except RuntimeError:
            pass
        else:
            raise AssertionError("a falha da foto deveria subir")
        assert chamadas == [], "com a foto falhando, o ciclo novo NAO pode ser iniciado"

        repo.ciclo_atual = lambda c: None     # primeiro ciclo de todos: nada a fotografar
        repo.fechar_ciclo = lambda c, m: (_ for _ in ()).throw(AssertionError("nao devia fotografar"))
        r = repo.iniciar_novo_ciclo(None, date(2026, 9, 1))
        assert r["fotografados"] == 0 and r["ciclo_fechado"] is None and chamadas == [("iniciar", date(2026, 9, 1))]
    finally:
        repo.ciclo_atual, repo.fechar_ciclo, repo.iniciar_ciclo = originais


def test_fechar_ciclo_foto_do_historico():
    """Cliente de mentira (-1) e mes 1999-01: envios e 'nao cobrar' viram uma linha de historico que NAO muda
    depois (mesmo que o estado do contato mude no ciclo seguinte) e nao duplica. NF nao entra mais na foto
    (desde 04/11/2026 e por pagamento), mesmo com NF padrao configurada."""
    c = _cliente()
    mes = MES_TESTE
    try:
        assert repo.iniciar_ciclo(c, mes)
        repo.salvar_contato(c, SENTINELA, "Teste", None, None, revisado=False)
        repo.definir_nota_fiscal(c, SENTINELA, "SEM_CPF")
        repo.definir_nao_cobrar(c, SENTINELA, mes)
        repo.registrar_envio(c, SENTINELA, mes, "Inicial", "Maria", "5511999999999", 100.0, "t1")
        repo.registrar_envio(c, SENTINELA, mes, "Lembrete", "Maria", "5511999999999", 100.0, "t2")

        assert repo.fechar_ciclo(c, mes) == 1
        h = repo.historico_df(c, mes)
        linha = h[h["CodigoCliente"] == SENTINELA].iloc[0]
        assert int(linha["QtdEnvios"]) == 2 and linha["UltimaMensagem"] == "Lembrete"
        assert float(linha["ValorCobrado"]) == 100.0 and float(linha["EmAbertoNoFechamento"]) == 0.0
        assert linha["SituacaoFinal"] == "QUITADO"          # nao esta na fila (nao deve nada)
        assert pd.isna(linha["NotaFiscal"]) and pd.isna(linha["NFEmitida"]), "NF nao entra mais na foto"
        assert bool(linha["NaoCobrarNoCiclo"]) is True and bool(linha["Incobravel"]) is False
        assert not pd.isna(linha["PrimeiraCobrancaEm"]) and linha["PrimeiraCobrancaEm"] <= linha["UltimaCobrancaEm"]
        assert repo.fechar_ciclo(c, mes) == 0, "fotografar de novo nao duplica"
        assert mes in repo.ciclos_com_foto(c)
        fechado = list(repo._q(c, f"SELECT FechadoEm FROM {repo.T_CICLOS} WHERE MesReferencia = @m", m=("DATE", mes)))[0]["FechadoEm"]
        assert fechado is not None

        # ciclo seguinte: o usuario desfaz a pausa; a foto do ciclo anterior continua igual
        repo.definir_nao_cobrar(c, SENTINELA, None)
        h2 = repo.historico_df(c, mes)
        l2 = h2[h2["CodigoCliente"] == SENTINELA].iloc[0]
        assert bool(l2["NaoCobrarNoCiclo"]) is True, "a foto nao muda depois"

        e = repo.envios_do_ciclo(c, mes)
        assert (e["CodigoCliente"] == SENTINELA).sum() == 2 and e["EnviadoEm"].is_monotonic_increasing
    finally:
        _limpar(c)


def test_parametros_nao_sao_injecao():
    """Um nome com aspas e SQL dentro tem que ser gravado como texto, sem executar nada."""
    c = _cliente()
    try:
        perigoso = "x'); DELETE FROM x; --"
        repo.salvar_contato(c, SENTINELA, perigoso, None, None, revisado=False)
        r = repo._q(c, f"SELECT NomeContato FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", SENTINELA)).to_dataframe().iloc[0]
        assert r["NomeContato"] == perigoso
    finally:
        _limpar(c)


def test_contatos_trazem_animais():
    """So leitura: a aba Contatos mostra os animais do cliente numa linha, 'Mel / Thor', falecidos por ultimo com cruz."""
    df = repo.contatos_df(_cliente())
    assert "Animais" in df.columns
    assert df["Animais"].notna().mean() > 0.9, "quase todo contato tem animal cadastrado"
    com_varios = df["Animais"].dropna()[df["Animais"].dropna().str.contains(" / ", regex=False)]
    assert len(com_varios) > 0, "deveria haver cliente com 2 ou mais animais"
    for texto in df["Animais"].dropna():
        partes = texto.split(" / ")
        falecidos = [p.endswith(" †") for p in partes]
        assert falecidos == sorted(falecidos), f"falecidos devem ficar por ultimo: {texto!r}"


def test_garantir_contato_a_partir_do_cadastro():
    """definir_situacao num cliente SEM linha em contatos cria a linha a partir do cadastro do Simples Vet."""
    c = _cliente()
    codigo = list(repo._q(c, f"""
        SELECT CAST(Codigo AS INT64) AS Codigo FROM {repo.T_CLIENTS}
        WHERE CAST(Codigo AS INT64) NOT IN (SELECT CodigoCliente FROM {repo.T_CONTATOS}) LIMIT 1"""))[0]["Codigo"]
    try:
        repo.definir_situacao(c, codigo, "INCOBRAVEL")
        r = repo._q(c, f"SELECT * FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", codigo)).to_dataframe()
        assert len(r) == 1 and r.iloc[0]["Situacao"] == "INCOBRAVEL" and pd.isna(r.iloc[0]["RevisadoEm"])
        assert r.iloc[0]["NomeContato"], "deveria herdar o nome do cadastro"
    finally:
        repo._q(c, f"DELETE FROM {repo.T_CONTATOS} WHERE CodigoCliente = @k", k=("INT64", codigo))


def test_fila_com_ciclo():
    c = _cliente()
    if repo.ciclos_iniciados(c):
        print("  (pulado: ja existe ciclo real iniciado)")
        return
    vazia = repo.fila(c)
    assert vazia.empty, "sem ciclo iniciado a fila tem que estar vazia"
    real = date(2026, 8, 1)
    try:
        assert repo.iniciar_ciclo(c, real)
        df = repo.fila(c)
        assert len(df) > 0 and df["CodigoCliente"].is_unique
        assert set(df["EstadoFila"]) <= set(repo.ESTADOS)
        esperado = float(list(repo._q(c, f"""
            SELECT SUM(Liquido) AS t FROM `{repo.PROJECT}.FisioVet.sales`
            WHERE Status IN ('Aberto','Baixa parcial') AND DATE(DataHora) < DATE '2026-09-01'"""))[0]["t"])
        assert abs(float(df["TotalEmAberto"].sum()) - esperado) < 0.005, "total da fila difere do calculo direto no sales"
        codigo = int(df.iloc[0]["CodigoCliente"])
        s = repo.sessoes_cliente(c, codigo)
        assert len(s) == int(df.iloc[0]["QtdSessoes"])
    finally:
        repo._q(c, f"DELETE FROM {repo.T_CICLOS} WHERE MesReferencia = @m", m=("DATE", real))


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
