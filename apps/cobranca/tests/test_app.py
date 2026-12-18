"""Testes da tela (app.py) sem navegador, com o AppTest do Streamlit. Funcionam com pytest OU: python tests/test_app.py

Limites do AppTest: nao consegue clicar em linhas de st.dataframe nem editar st.data_editor; essas partes
ficam para conferencia manual. Os testes que iniciam ciclo usam dado REAL do BigQuery e apagam no finally;
se ja existir ciclo real iniciado, sao pulados.
"""
import os
import sys
from datetime import date

import pandas as pd
import streamlit as st
from streamlit.testing.v1 import AppTest

AQUI = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(AQUI, ".."))
import repo  # noqa: E402


def _app() -> AppTest:
    # o app guarda consultas em cache por 30 s (st.cache_data); sem limpar, um teste enxerga o estado do anterior
    st.cache_data.clear()
    return AppTest.from_file(os.path.join(AQUI, "..", "app.py"), default_timeout=120)


def _ir(at: AppTest, aba: str) -> AppTest:
    """Troca de aba como o usuario faria (so a aba escolhida e montada) e roda de novo."""
    at.session_state["aba"] = aba
    return at.run()


def _ha_ciclo_real(c) -> bool:
    if repo.ciclos_iniciados(c):
        print("  (pulado: ja existe ciclo real iniciado)")
        return True
    return False


def test_app_sem_ciclo():
    c = repo.get_client()
    if _ha_ciclo_real(c):
        return
    at = _app().run()
    assert not at.exception, at.exception
    assert any("Nenhum ciclo iniciado" in w.value for w in at.sidebar.warning)
    assert any("Iniciar cobrança de" in b.label for b in at.sidebar.button)
    assert any("Inicie a cobrança" in i.value for i in at.info), "fila deveria orientar a iniciar o ciclo"
    assert at.session_state["aba"] == "Fila de cobrança", "abre na Fila"


def test_app_inicia_ciclo_e_mostra_fila():
    c = repo.get_client()
    if _ha_ciclo_real(c):
        return
    sugerido = repo.mes_sugerido()
    at = _app().run()
    botao = next(b for b in at.sidebar.button if "Iniciar cobrança" in b.label)
    assert repo.nome_mes(sugerido) in botao.label
    try:
        botao.click().run()
        assert not at.exception, at.exception
        assert any("iniciada" in s.value for s in at.success), "deveria confirmar o inicio do ciclo"
        assert any(repo.nome_mes(sugerido) in s.value for s in at.sidebar.success)
        assert len(at.metric) == 4, "os 4 cartoes de estado"
        assert len(at.dataframe) >= 1, "tabela da fila"
        assert not any("Iniciar cobrança" in b.label for b in at.sidebar.button), "mes iniciado nao oferece iniciar de novo"
    finally:
        repo._q(c, f"DELETE FROM {repo.T_CICLOS} WHERE MesReferencia = @m", m=("DATE", sugerido))


def test_so_a_aba_escolhida_e_montada():
    """Cada aba roda sozinha (era o que deixava a tela lenta: o st.tabs montava as 6 a cada interacao)."""
    at = _app().run()
    assert not at.exception, at.exception
    for aba in ("Fila de cobrança", "Notas fiscais", "Conciliação", "Contatos", "Outras mensagens", "Mensagens",
                "Histórico"):
        _ir(at, aba)
        assert not at.exception, f"{aba}: {at.exception}"
        assert at.session_state["aba"] == aba
    _ir(at, "Contatos")
    assert any("contato(s)" in cap.value for cap in at.caption), "aba Contatos mostra o resumo"
    assert not any(b.label == "Registrar pagamento" for b in at.button), "a Conciliacao nao roda junto"


def test_aba_mensagens_previa_e_marcador_desconhecido():
    """So leitura: mostra o modelo, renderiza a previa sem marcador sobrando e avisa de marcador desconhecido."""
    at = _ir(_app().run(), "Mensagens")
    assert not at.exception, at.exception
    at.selectbox(key="msg_editar").select("Inicial").run()
    assert not at.exception, at.exception
    texto = at.text_area(key="m_texto_Inicial")
    # o texto e o modelo REAL do usuario: basta ter as sessoes e algum marcador de pet (em 07/12 {animais} virou {do_pet})
    assert "{lista_sessoes}" in texto.value and any(m in texto.value for m in ("{animais}", "{do_pet}", "{o_pet}"))
    previas = [c.value for c in at.code if "Bom dia" in c.value]
    assert previas and "{" not in previas[0], "a previa tem que ter todos os marcadores resolvidos"
    assert not any("não conhece" in w.value for w in at.warning), "modelo padrao nao tem marcador desconhecido"
    texto.input("Oi {nome_contato}, chave {pix} e {total}").run()   # nao salva: so digita
    assert not at.exception, at.exception
    assert any("pix" in w.value for w in at.warning), "deveria avisar do marcador {pix}, que nao existe mais"


def test_detalhe_do_cliente_da_fila():
    """O detalhe (sessoes em aberto + contato) so aparece com 1 linha selecionada, e o AppTest nao clica em linha de
    tabela: por isso aqui o detalhe e chamado direto, com um cliente REAL da fila (so leitura). Em 18/12/2026 ele
    quebrava ('Length mismatch') porque a consulta de sessoes ganhou a coluna Sexo e o renomear era por posicao."""
    c = repo.get_client()
    if not repo.ciclos_iniciados(c) or repo.fila(c).empty:
        print("  (pulado: sem ciclo ou fila vazia)")
        return
    script = f"""
import sys
sys.path.insert(0, {os.path.join(AQUI, "..")!r})
import streamlit as st
import repo
import app
c = repo.get_client()
fila = repo.fila(c)
app.detalhe_cliente(c, fila.iloc[0])
"""
    st.cache_data.clear()
    at = AppTest.from_string(script, default_timeout=180).run()
    assert not at.exception, at.exception
    assert any("Sessões em aberto" in m.value for m in at.markdown)


def test_selecao_de_tabela_apos_mudanca_dos_dados():
    """18/12/2026: dar baixa com 'Só baixa pendente' encolhia a tabela, mas a selecao (POSICOES de linha) continuava
    e o iloc estourava ('positional indexers are out-of-bounds'). Agora: (1) recarregar() troca a versao da chave
    das tabelas (selecao zerada); (2) posicao fora da tabela descarta a selecao com aviso, nunca age em outra linha.
    O AppTest nao clica em linha: a selecao e simulada com um objeto no formato do evento do st.dataframe."""
    script = f"""
import sys
from types import SimpleNamespace
sys.path.insert(0, {os.path.join(AQUI, "..")!r})
import pandas as pd
import streamlit as st
import app
df = pd.DataFrame({{"x": [1, 2]}})
st.session_state.setdefault("passo", 0)
st.session_state["passo"] += 1
if st.session_state["passo"] == 1:
    st.write(f"chave antes {{app.chave_tabela('t')}}")
    app.linhas_selecionadas(SimpleNamespace(selection=SimpleNamespace(rows=[5])), df)   # descarta e reroda
    st.write("NAO DEVIA CHEGAR AQUI")
else:
    st.write(f"chave depois {{app.chave_tabela('t')}}")
    st.write(f"validas {{app.linhas_selecionadas(SimpleNamespace(selection=SimpleNamespace(rows=[0, 1])), df)}}")
"""
    at = AppTest.from_string(script, default_timeout=60).run()
    assert not at.exception, at.exception
    textos = [m.value for m in at.markdown]
    assert not any("NAO DEVIA" in t for t in textos), textos
    assert at.session_state["sel_versao"] == 1
    assert "aviso" in at.session_state and "selecione" in at.session_state["aviso"]
    assert any(t.startswith("chave depois") and "t_s1" in t for t in textos), textos
    assert any(t.startswith("validas") and "[0, 1]" in t for t in textos), textos


def test_aba_outras_mensagens():
    """So leitura: a aba lista clientes para a mensagem do tipo OUTRA e os filtros rodam sem erro."""
    at = _ir(_app().run(), "Outras mensagens")
    assert not at.exception, at.exception
    if not at.selectbox:
        assert any("Nenhuma mensagem" in i.value for i in at.info)
        return
    at.number_input(key="av_meses").set_value(0).run()
    at.toggle(key="av_sem_aut").set_value(False).run()
    assert not at.exception, at.exception
    assert len(at.dataframe) == 1, "tabela de clientes"


def test_aba_notas_fiscais_lista_pagamento_com_nf():
    """Pagamento de mentira (cliente -1) com NF com CPF: aparece pendente na aba Notas fiscais, com o aviso de
    'sem CPF no cadastro'; desligando 'Só pendentes' e marcando emitida, sai dos pendentes."""
    c = repo.get_client()
    pid = repo.registrar_pagamento(c, repo.hoje(), 77.7, "Teste NF", "PIX", -1, nota_fiscal="COM_CPF")
    try:
        def linha_teste(at):
            tabelas = [d.value for d in at.dataframe if "Status NF" in d.value.columns]
            assert len(tabelas) <= 1, "no maximo uma tabela de NF"
            if not tabelas:   # nada com esses filtros: a aba mostra um aviso no lugar da tabela
                return pd.DataFrame(columns=["Status NF"])
            t = tabelas[0]
            # por baixo o valor e NUMERO e a data e DATA (so a exibicao e "R$ 77,70"/"dd/mm/aaaa"): assim o grid ordena certo
            assert pd.api.types.is_numeric_dtype(t["Valor"]), "Valor como numero (ordenar por valor)"
            assert pd.api.types.is_datetime64_any_dtype(t["Data do pagamento"]), "Data como data (ordenar por data)"
            return t[(t["Valor"] - 77.7).abs() < 0.001]

        at = _ir(_app().run(), "Notas fiscais")
        assert not at.exception, at.exception
        assert "NF pendente" in [m.label for m in at.metric]
        teste = linha_teste(at)
        assert len(teste) == 1 and teste.iloc[0]["Status NF"] == "Pendente"
        assert teste.iloc[0]["NF"] == "com CPF" and teste.iloc[0]["Avisos"] == "sem CPF no cadastro"

        repo.marcar_nf_emitida(c, pid, True)
        st.cache_data.clear()
        at.run()
        assert linha_teste(at).empty, "emitida sai da lista de pendentes"
        at.toggle(key="nf_so_pendentes").set_value(False).run()
        assert linha_teste(at).iloc[0]["Status NF"].startswith("Emitida em")
    finally:
        repo._q(c, f"DELETE FROM {repo.T_CONCILIACAO} WHERE PagamentoId = @id", id=("STRING", pid))


def _cc(at: AppTest, nome: str) -> str:
    """Chave atual de um campo do formulario de pagamento (o app troca a versao da chave para limpar o formulario)."""
    versao = at.session_state["cc_versao"] if "cc_versao" in at.session_state else 0
    return f"{nome}_v{versao}"


def test_aba_conciliacao_formulario():
    """Sem escolher nenhum cliente real (nunca cria contato sem querer): PIX ja vem escolhido, o valor vem em
    branco, sem cliente da erro e mantem o que foi digitado, e ao sair e voltar para a aba o formulario limpa."""
    at = _ir(_app().run(), "Conciliação")
    assert not at.exception, at.exception
    assert at.selectbox(key=_cc(at, "cc_forma")).value == "PIX", "PIX e a forma padrao"
    assert at.number_input(key=_cc(at, "cc_valor")).value is None, "valor comeca em branco (nada para apagar)"
    assert at.selectbox(key=_cc(at, "cc_nf_None")).value == repo.NF_SEM, "sem cliente, a NF vem 'sem NF'"

    at.number_input(key=_cc(at, "cc_valor")).set_value(50.0)
    at.text_input(key=_cc(at, "cc_nome_extrato")).input("Fulano de Tal")
    next(b for b in at.button if b.label == "Registrar pagamento").click().run()
    assert not at.exception, at.exception
    assert any("cliente" in e.value.lower() for e in at.error), "sem escolher cliente, tem que dar erro"
    assert at.text_input(key=_cc(at, "cc_nome_extrato")).value == "Fulano de Tal", "com erro, o que foi digitado fica"

    _ir(at, "Fila de cobrança")
    _ir(at, "Conciliação")
    assert not at.exception, at.exception
    assert at.text_input(key=_cc(at, "cc_nome_extrato")).value == "", "entrar na aba limpa o formulario"
    assert at.number_input(key=_cc(at, "cc_valor")).value is None


def test_conciliacao_limpa_o_formulario_depois_de_registrar():
    """Depois de registrar, o formulario volta em branco com CHAVES NOVAS (05/11/2026: so apagar as chaves deixava o
    navegador com os valores antigos e um pagamento saiu duplicado). Nao grava nada: troca registrar_pagamento por
    um falso — o AppTest roda o app.py no mesmo processo, entao o `repo` do app e este mesmo modulo."""
    registrados = []
    original = repo.registrar_pagamento
    repo.registrar_pagamento = lambda *args, **kw: registrados.append(args) or "id-falso"
    try:
        at = _ir(_app().run(), "Conciliação")
        codigo = int(repo.clientes_com_animais(repo.get_client())["CodigoCliente"].iloc[0])
        at.selectbox(key=_cc(at, "cc_cliente")).set_value(codigo).run()
        assert not at.exception, at.exception
        versao_antes = _cc(at, "cc_valor")
        at.number_input(key=_cc(at, "cc_valor")).set_value(840.0)
        at.selectbox(key=_cc(at, "cc_forma")).select("Dinheiro")
        at.text_input(key=_cc(at, "cc_nome_extrato")).input("Fulano de Tal")
        next(b for b in at.button if b.label == "Registrar pagamento").click().run()
        assert not at.exception, at.exception
        assert len(registrados) == 1, "registrou uma vez"
        assert _cc(at, "cc_valor") != versao_antes, "a versao das chaves mudou"
        assert at.number_input(key=_cc(at, "cc_valor")).value is None, "valor volta em branco"
        assert at.text_input(key=_cc(at, "cc_nome_extrato")).value == ""
        assert at.selectbox(key=_cc(at, "cc_forma")).value == "PIX", "forma volta para PIX"
        assert at.selectbox(key=_cc(at, "cc_cliente")).value is None, "cliente volta para '— selecione —'"
    finally:
        repo.registrar_pagamento = original


def test_aba_historico_ciclo_em_andamento():
    """So leitura: com um ciclo real ainda nao encerrado, a aba explica que a foto sai ao iniciar o proximo."""
    c = repo.get_client()
    if not repo.ciclos_iniciados(c) or repo.ciclos_com_foto(c):
        print("  (pulado: precisa de ciclo real iniciado e sem foto)")
        return
    at = _ir(_app().run(), "Histórico")
    assert not at.exception, at.exception
    assert any("em andamento" in i.value for i in at.info), "deveria explicar que o ciclo esta em andamento"
    assert any("Envios registrados" in m.value for m in at.markdown)


def test_aba_historico_mostra_ciclo_encerrado():
    """Grava um ciclo de mentira (1999-01, cliente -1) ja fotografado e confere que a aba mostra o resumo."""
    c = repo.get_client()
    mes = date(1999, 1, 1)
    try:
        repo.iniciar_ciclo(c, mes)
        repo.salvar_contato(c, -1, "Teste", None, None, revisado=False)
        repo.definir_nota_fiscal(c, -1, "COM_CPF")
        repo.registrar_envio(c, -1, mes, "Inicial", "Maria", "5511999999999", 50.0, "texto que foi enviado")
        assert repo.fechar_ciclo(c, mes) == 1
        at = _ir(_app().run(), "Histórico")
        at.selectbox(key="hist_ciclo").select(mes).run()
        assert not at.exception, at.exception
        rotulos = [m.label for m in at.metric]
        assert "Ainda deviam ao encerrar" in rotulos and "Quitaram" in rotulos
        assert "NF emitida" not in rotulos, "foto nova nao tem NF (NF e por pagamento desde 04/11/2026)"
        assert any("Foto gravada" in cap.value for cap in at.caption)
        assert any("Envios registrados" in m.value for m in at.markdown)
    finally:
        for tabela in (repo.T_HISTORICO, repo.T_ENVIOS, repo.T_CONTATOS):
            repo._q(c, f"DELETE FROM {tabela} WHERE CodigoCliente = @k", k=("INT64", -1))
        repo._q(c, f"DELETE FROM {repo.T_CICLOS} WHERE MesReferencia = @m", m=("DATE", mes))


def test_painel_de_envio_marca_e_desfaz():
    """Injeta mensagens prontas de um cliente de mentira (-1) e testa 'Marcar como enviado' e 'Desfazer'."""
    c = repo.get_client()
    if not repo.ciclos_iniciados(c):
        print("  (pulado: precisa de um ciclo real iniciado para a fila aparecer)")
        return
    item = {"codigo": -1, "cliente": "Cliente de Teste", "animais": "Mel", "contato": "Maria", "telefone": "5511999999999",
            "texto": "Bom dia, Maria!", "url": "https://web.whatsapp.com/send?phone=5511999999999&text=Bom%20dia", "texto_no_link": True,
            "total": 10.5, "ja_recebeu": False}
    sem_fone = dict(item, codigo=-2, telefone=None, url=None, texto_no_link=False)
    at = _app()
    at.session_state["preparados"] = {"mensagem": "Inicial", "ciclo": date(1999, 1, 1), "ignorados": 1, "itens": [item, sem_fone]}
    at.session_state["enviados"] = set()
    n = lambda: list(repo._q(c, f"SELECT COUNT(*) AS n FROM {repo.T_ENVIOS} WHERE CodigoCliente = -1"))[0]["n"]
    try:
        at.run()
        assert not at.exception, at.exception
        assert any("Mensagens prontas" in s.value for s in at.subheader)
        assert at.button(key="env_-2").disabled, "sem telefone valido nao pode marcar como enviado"
        assert n() == 0
        at.button(key="env_-1").click().run()
        assert not at.exception, at.exception
        assert n() == 1, "Marcar como enviado grava em envios"
        assert any("Enviado" in s.value for s in at.success)
        at.button(key="des_-1").click().run()
        assert not at.exception, at.exception
        assert n() == 0, "Desfazer apaga o envio"
    finally:
        repo._q(c, f"DELETE FROM {repo.T_ENVIOS} WHERE CodigoCliente = @k", k=("INT64", -1))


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
