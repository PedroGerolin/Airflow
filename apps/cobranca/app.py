"""App de cobranca FisioVet (Streamlit) - fila de cobranca, contatos, modelos de mensagem e envio por link wa.me.

Toda a logica de dados esta em repo.py; aqui fica so a tela. Desenho e regras de negocio: ROADMAP.md
(secao "Cobranca por WhatsApp"), nas anotacoes do usuario. Roda so em localhost (ver docker-compose.yaml).
"""
import io
import os
import zipfile
from pathlib import Path

import pandas as pd
import streamlit as st

import danfse
import nfse
import repo

st.set_page_config(page_title="Cobrança FisioVet", page_icon="💬", layout="wide")

ROTULO_ESTADO = {
    "A_COBRAR": "A cobrar",
    "COBRADO": "Cobrado",
    "NAO_COBRAR_NO_CICLO": "Devendo — não cobrar (este ciclo)",
    "INCOBRAVEL": "Incobrável",
}


@st.cache_resource
def cliente():
    return repo.get_client()


@st.cache_data(ttl=30, show_spinner=False)
def _ciclos(_c):
    return repo.ciclos_iniciados(_c)


@st.cache_data(ttl=30, show_spinner=False)
def _fila(_c):
    return repo.fila(_c)


@st.cache_data(ttl=30, show_spinner=False)
def _sessoes(_c, codigo):
    return repo.sessoes_cliente(_c, codigo)


@st.cache_data(ttl=30, show_spinner=False)
def _contatos(_c):
    return repo.contatos_df(_c)


@st.cache_data(ttl=30, show_spinner=False)
def _mensagens(_c):
    return repo.mensagens_df(_c)


@st.cache_data(ttl=30, show_spinner=False)
def _ciclos_foto(_c):
    return repo.ciclos_com_foto(_c)


@st.cache_data(ttl=30, show_spinner=False)
def _historico(_c, mes):
    return repo.historico_df(_c, mes)


@st.cache_data(ttl=30, show_spinner=False)
def _envios_ciclo(_c, mes):
    return repo.envios_do_ciclo(_c, mes)


@st.cache_data(ttl=30, show_spinner=False)
def _notas_fiscais(_c):
    return repo.notas_fiscais(_c)


@st.cache_data(ttl=30, show_spinner=False)
def _emissoes_nfse(_c, ambiente):
    return repo.emissoes_nfse(_c, ambiente)


@st.cache_data(ttl=300, show_spinner=False)
def _clientes_avulsas(_c, mensagem):
    return repo.clientes_para_avulsas(_c, mensagem)


@st.cache_data(ttl=60, show_spinner=False)
def _clientes_busca(_c):
    return repo.clientes_com_animais(_c)


@st.cache_data(ttl=15, show_spinner=False)
def _pagamentos(_c, so_pendentes):
    return repo.pagamentos_conciliacao(_c, so_pendentes)


def avisar(texto: str):
    """Guarda uma mensagem para aparecer depois do proximo rerun (st.rerun apaga o que foi mostrado antes)."""
    st.session_state["aviso"] = texto


def recarregar():
    """Relê os dados e limpa a seleção de todas as tabelas. A seleção guarda POSIÇÕES de linha (0, 3, 7…), não
    quais pagamentos/clientes eram: se a tabela muda (a baixa some de “Só baixa pendente”), a posição antiga aponta
    para outra linha ou para fora da tabela. Desde o Streamlit 1.68 a seleção sobrevive à troca dos dados (antes a
    tabela nova nascia sem seleção); por isso a chave de cada tabela leva uma versão, trocada aqui (18/12/2026)."""
    st.session_state["sel_versao"] = st.session_state.get("sel_versao", 0) + 1
    st.cache_data.clear()
    st.rerun()


def chave_tabela(nome: str) -> str:
    """Chave de uma tabela com seleção: muda a cada recarregar(), e a tabela volta sem nada selecionado."""
    return f"{nome}_s{st.session_state.get('sel_versao', 0)}"


def linhas_selecionadas(evento, df) -> list[int]:
    """Posições selecionadas, só se ainda existirem na tabela. Se alguma caiu fora (os dados mudaram sem passar
    por recarregar, ex.: cache expirado), descarta a seleção inteira em vez de agir sobre a linha errada."""
    linhas = list(evento.selection.rows)
    if any(i >= len(df) for i in linhas):
        st.session_state["sel_versao"] = st.session_state.get("sel_versao", 0) + 1
        avisar("A tabela mudou desde a seleção; selecione as linhas de novo.")
        st.rerun()
    return linhas


def estado_legivel(linha) -> str:
    if linha["EstadoFila"] == "COBRADO":
        dias = linha["DiasDesdeUltimaCobranca"]
        msg = linha["UltimaMensagemCiclo"] or "mensagem"
        return f"Cobrado há {int(dias)} dia(s) — {msg}" if pd.notna(dias) else "Cobrado"
    return ROTULO_ESTADO[linha["EstadoFila"]]


def avisos_da_linha(linha) -> str:
    itens = []
    if not linha["TelefoneValido"]:
        itens.append("sem telefone válido")
    if not linha["ContatoRevisado"]:
        itens.append("contato não conferido")
    if linha["TemBaixaParcial"]:
        itens.append("baixa parcial")
    if linha["NotaFiscal"] == "COM_CPF" and not linha["TemCPF"]:
        itens.append("NF padrão com CPF, mas sem CPF no cadastro")
    return ", ".join(itens)


def tipo_nf(valor) -> str:
    return {"COM_CPF": "com CPF", "SEM_CPF": "sem CPF"}.get(valor, "") if isinstance(valor, str) else ""


def montar_tabela(fila: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "Cliente": fila["NomeCliente"],
        "Animais": fila["Animais"].fillna("").str.replace(", ", " / ", regex=False),
        "Como chamar": fila["NomeContato"],
        "WhatsApp": fila["TelefoneWhatsapp"].map(repo.formatar_telefone),
        "Sessões": fila["QtdSessoes"],
        "Total em aberto": fila["TotalEmAberto"].astype(float),
        "Desde": pd.to_datetime(fila["MesMaisAntigo"]),
        "Estado": fila.apply(estado_legivel, axis=1),
        "Avisos": fila.apply(avisos_da_linha, axis=1),
    })


# ---------------------------------------------------------------- barra lateral

def barra_lateral(c, ciclo):
    with st.sidebar:
        st.header("Cobrança")
        if ciclo:
            st.success(f"Ciclo atual: **{repo.nome_mes(ciclo)}**")
            st.caption(f"Entram todas as sessões em aberto até {repo.fim_do_mes(ciclo):%d/%m/%Y}. "
                       "Nada do mês corrente.")
        else:
            st.warning("Nenhum ciclo iniciado. A fila fica vazia até você iniciar a cobrança de um mês.")

        sugerido = repo.mes_sugerido()
        if sugerido not in _ciclos(c):
            st.divider()
            st.caption("Novo ciclo")
            if st.button(f"Iniciar cobrança de {repo.nome_mes(sugerido)}", type="primary"):
                r = repo.iniciar_novo_ciclo(c, sugerido)
                msg = f"Cobrança de {repo.nome_mes(sugerido)} iniciada."
                if r["ciclo_fechado"]:
                    msg += (f" A foto do ciclo de {repo.nome_mes(r['ciclo_fechado'])} foi gravada "
                            f"({r['fotografados']} cliente(s)): veja na aba Histórico.")
                avisar(msg)
                recarregar()
            st.caption("Antes de começar, o app grava a **foto do ciclo atual** (quem foi cobrado, quem quitou) no "
                       "histórico. Depois o corte anda para o fim do novo mês, e o “não cobrar” do ciclo anterior "
                       "expira. Quem ainda deve meses antigos continua na fila.")
        st.divider()
        if st.button("Atualizar dados"):
            recarregar()


# ---------------------------------------------------------------- aba: fila

def aba_fila(c, ciclo):
    if not ciclo:
        st.info("Inicie a cobrança de um mês no menu à esquerda para ver a fila.")
        return

    fila = _fila(c)
    if fila.empty:
        st.success("Ninguém deve nada até o fim do ciclo atual. 🎉")
        return

    painel_envio(c, avulsa=False)

    st.caption(f"Vendas carregadas até {fila['DadosAteData'].iloc[0]:%d/%m/%Y}. "
               "Uma baixa dada agora no sistema só aparece aqui depois da próxima atualização diária.")

    resumo = repo.resumo_por_estado(fila)
    colunas = st.columns(4)
    for col, estado in zip(colunas, repo.ESTADOS):
        qtd, total = resumo[estado]
        col.metric(ROTULO_ESTADO[estado], f"{qtd} cliente(s)", repo.brl(total), delta_color="off")

    f1, f2, f3 = st.columns([3, 1, 1])
    padrao = ["A_COBRAR", "COBRADO", "NAO_COBRAR_NO_CICLO"]
    mostrar_inc = f2.toggle("Mostrar incobráveis", value=False)
    dias_min = int(f3.number_input("Cobrados há ≥ N dias", min_value=0, value=0, step=1,
                                   help="0 = sem filtro. Ex.: 7 mostra só quem foi cobrado há 7 dias ou mais e ainda deve."))
    escolhidos = f1.multiselect("Estados", repo.ESTADOS, default=padrao + (["INCOBRAVEL"] if mostrar_inc else []),
                                format_func=lambda e: ROTULO_ESTADO[e], key=f"estados_{mostrar_inc}")
    visiveis = fila[fila["EstadoFila"].isin(escolhidos)]
    if dias_min > 0:
        visiveis = visiveis[visiveis["DiasDesdeUltimaCobranca"] >= dias_min]
    visiveis = visiveis.reset_index(drop=True)
    if visiveis.empty:
        st.info("Nenhum cliente com esses filtros.")
        return

    evento = st.dataframe(formatada(montar_tabela(visiveis), dinheiro=["Total em aberto"], mes_ano=["Desde"]), hide_index=True, use_container_width=True,
                          on_select="rerun", selection_mode="multi-row",
                          key=chave_tabela(f"fila_{mostrar_inc}_{len(escolhidos)}_{dias_min}"))
    linhas = linhas_selecionadas(evento, visiveis)
    if not linhas:
        st.caption("Selecione uma ou mais linhas para agir sobre elas.")
        return

    sel = visiveis.iloc[linhas]
    codigos = sel["CodigoCliente"].astype(int).tolist()
    st.subheader(f"{len(codigos)} selecionado(s) — {repo.brl(sel['TotalEmAberto'].sum())}")

    b1, b2, b3, b4 = st.columns(4)
    if b1.button("Não cobrar neste ciclo", use_container_width=True):
        for cod in codigos:
            repo.definir_nao_cobrar(c, cod, ciclo)
        avisar(f"{len(codigos)} cliente(s) marcados como “devendo, não cobrar” em {repo.nome_mes(ciclo)}.")
        recarregar()
    if b2.button("Voltar a cobrar", use_container_width=True, help="Desfaz o “não cobrar” deste ciclo"):
        for cod in codigos:
            repo.definir_nao_cobrar(c, cod, None)
        avisar(f"{len(codigos)} cliente(s) voltaram para a fila de cobrança.")
        recarregar()
    with b3:
        confirmo = st.checkbox("Confirmo: incobrável sai da fila em todos os ciclos", key="conf_inc")
        if st.button("Marcar como incobrável", disabled=not confirmo, use_container_width=True):
            for cod in codigos:
                repo.definir_situacao(c, cod, "INCOBRAVEL")
            avisar(f"{len(codigos)} cliente(s) marcados como incobráveis.")
            recarregar()
    if b4.button("Reativar (deixa de ser incobrável)", use_container_width=True):
        for cod in codigos:
            repo.definir_situacao(c, cod, "ATIVO")
        avisar(f"{len(codigos)} cliente(s) reativados.")
        recarregar()

    secao_envio(c, ciclo, sel, codigos)

    if len(codigos) == 1:
        detalhe_cliente(c, sel.iloc[0])


# ---------------------------------------------------------------- envio de mensagens

def preparar(c, sel, ciclo, nome_msg, texto_msg):
    """Monta o texto e o link de cada cliente selecionado. Quem esta em 'nao cobrar' ou incobravel fica de fora."""
    de_fora = sel["EstadoFila"].isin(["NAO_COBRAR_NO_CICLO", "INCOBRAVEL"])
    alvo = sel[~de_fora]
    sessoes = repo.sessoes_clientes(c, alvo["CodigoCliente"].astype(int).tolist())
    itens = []
    for _, linha in alvo.iterrows():
        s = sessoes[sessoes["CodigoCliente"] == linha["CodigoCliente"]]
        contexto = repo.montar_contexto(linha, s)
        texto = repo.renderizar_mensagem(texto_msg, contexto)
        telefone = linha["TelefoneWhatsapp"] if linha["TelefoneValido"] else None
        url, texto_no_link = repo.link_whatsapp(telefone, texto) if telefone else (None, False)
        itens.append({
            "codigo": int(linha["CodigoCliente"]), "cliente": linha["NomeCliente"], "animais": contexto["animais"],
            "contato": linha["NomeContato"], "telefone": telefone, "texto": texto, "url": url,
            "texto_no_link": texto_no_link, "total": float(linha["TotalEmAberto"]),
            "ja_recebeu": bool(linha["QtdEnviosCiclo"] > 0 and linha["UltimaMensagemCiclo"] == nome_msg),
        })
    return {"mensagem": nome_msg, "ciclo": ciclo, "itens": itens, "ignorados": int(de_fora.sum())}


def secao_envio(c, ciclo, sel, codigos):
    st.divider()
    st.subheader("Enviar mensagem")
    ativas = _mensagens(c)
    # so mensagens de COBRANCA: um envio aqui conta como cobranca na fila (as do tipo "Outra" ficam na aba propria)
    ativas = ativas[ativas["Ativo"] & (ativas["Tipo"] != "OUTRA")]
    if ativas.empty:
        st.warning("Nenhuma mensagem de cobrança ativa. Crie ou ative uma na aba Mensagens.")
        return
    nomes = ativas["Nome"].tolist()
    iniciais = ativas[ativas["EhInicial"]]["Nome"].tolist()
    ninguem_cobrado = bool((sel["QtdEnviosCiclo"] == 0).all())
    sugerida = iniciais[0] if (ninguem_cobrado and iniciais) else next((n for n in nomes if n not in iniciais), nomes[0])
    escolha = st.selectbox("Mensagem", nomes, index=nomes.index(sugerida), key="msg_" + "_".join(map(str, codigos)),
                           help="Sugestão: a inicial para quem ainda não foi cobrado neste ciclo; para quem já foi, outra.")
    if st.button("Preparar mensagens dos selecionados", type="primary"):
        texto = ativas[ativas["Nome"] == escolha].iloc[0]["Texto"]
        st.session_state["preparados"] = preparar(c, sel, ciclo, escolha, texto)
        st.session_state["enviados"] = set()
        st.rerun()


def painel_envio(c, avulsa: bool):
    """Painel de envio (link do WhatsApp Web + "Marcar como enviado"). avulsa=True: mensagens que NAO sao cobranca
    (aba Outras mensagens), gravadas em envios_avulsos; False: cobranca da Fila, gravadas em envios."""
    prep = st.session_state.get("preparados")
    if not prep or bool(prep.get("avulsa")) != avulsa:
        return
    enviados = st.session_state.setdefault("enviados", set())
    with st.container(border=True):
        topo, fechar = st.columns([5, 1])
        topo.subheader(f"Mensagens prontas — “{prep['mensagem']}” ({len(prep['itens'])})")
        if fechar.button("Fechar painel"):
            st.session_state.pop("preparados", None)
            st.session_state.pop("enviados", None)
            st.rerun()
        st.caption("1) Clique em **Abrir WhatsApp Web** (abre a conversa no navegador, com o texto pronto; a conta precisa estar "
                   "logada nesse navegador) e envie lá. 2) Volte e clique em **Marcar como enviado**. "
                   "Abrir o link não registra nada: só o botão registra.")
        if prep["ignorados"]:
            st.caption(f"{prep['ignorados']} cliente(s) ficaram de fora (“não cobrar” neste ciclo ou incobrável).")
        for item in prep["itens"]:
            cod = item["codigo"]
            with st.container(border=True):
                fone = repo.formatar_telefone(item["telefone"]) or "sem telefone válido"
                valor = "" if avulsa else f" · {repo.brl(item['total'])}"
                st.markdown(f"**{item['cliente']}** · {item['animais']} · {item['contato']} · {fone}{valor}")
                if item["ja_recebeu"]:
                    st.warning("Este cliente já recebeu esta mensagem" + (" antes." if avulsa else " neste ciclo."))
                st.code(item["texto"], language=None)
                b1, b2, b3 = st.columns([1, 1, 2])
                if item["url"]:
                    b1.link_button("Abrir WhatsApp Web", item["url"])
                    if not item["texto_no_link"]:
                        b3.caption("Mensagem longa: o link abre a conversa sem texto. Copie o texto acima e cole.")
                else:
                    b1.warning("Sem telefone válido: edite o contato.")
                if cod in enviados:
                    b2.success("Enviado ✔")
                    if b3.button("Desfazer", key=f"des_{cod}"):
                        if avulsa:
                            repo.desfazer_ultimo_envio_avulso(c, cod, prep["mensagem"])
                        else:
                            repo.desfazer_ultimo_envio(c, cod, prep["ciclo"])
                        enviados.discard(cod)
                        recarregar()
                elif b2.button("Marcar como enviado", key=f"env_{cod}", disabled=not item["url"]):
                    if avulsa:
                        repo.registrar_envio_avulso(c, cod, prep["mensagem"], item["contato"], item["telefone"],
                                                    item["texto"])
                    else:
                        repo.registrar_envio(c, cod, prep["ciclo"], prep["mensagem"], item["contato"],
                                             item["telefone"], item["total"], item["texto"])
                    enviados.add(cod)
                    recarregar()


def detalhe_cliente(c, linha):
    codigo = int(linha["CodigoCliente"])
    st.divider()
    st.subheader(linha["NomeCliente"])
    esq, dir_ = st.columns([3, 2])

    with esq:
        st.markdown("**Sessões em aberto**")
        s = _sessoes(c, codigo).copy()
        s["Parcial"] = s["Parcial"].map(lambda p: "sim" if p else "")
        s["Valor"] = s["Valor"].astype(float)
        s["DataSessao"] = pd.to_datetime(s["DataSessao"])
        # pelo NOME, nao pela posicao: a consulta ganhou a coluna Sexo (07/12/2026) e o renomear por posicao quebrou
        s = s[["DataSessao", "NomeAnimal", "ProdutoServico", "Valor", "Parcial"]].rename(columns={
            "DataSessao": "Data", "NomeAnimal": "Animal", "ProdutoServico": "Serviço", "Parcial": "Baixa parcial"})
        st.dataframe(formatada(s, dinheiro=["Valor"], datas=["Data"]), hide_index=True, use_container_width=True)
        if linha["OrigemContato"] == "CADASTRO":
            st.caption("O contato abaixo ainda vem do cadastro do sistema. Salve para gravá-lo no app.")

    with dir_:
        st.markdown("**Contato de cobrança**")
        with st.form(f"contato_{codigo}"):
            nome = st.text_input("Como chamar na mensagem", value=linha["NomeContato"] or "",
                                 help="Só o primeiro nome, ou quem recebe a cobrança, como você diria no "
                                      "cumprimento (ex.: Maria, Sr. Carlos). Vira {nome_contato} na mensagem.")
            tel = st.text_input("WhatsApp (DDD + número)", value=repo.formatar_telefone(linha["TelefoneWhatsapp"]))
            obs = st.text_input("Observação", value=linha["Observacao"] or "")
            opcoes_nf = [repo.NF_SEM] + list(repo.NF_ROTULOS.values())
            nf_atual = repo.rotulo_nf(linha["NotaFiscal"]) or repo.NF_SEM
            nf_escolhida = st.selectbox("NF padrão", opcoes_nf, index=opcoes_nf.index(nf_atual),
                                        help="Só pré-preenche a NF quando você registra um pagamento deste cliente na "
                                             "Conciliação; lá você pode trocar a cada pagamento.")
            rev = st.checkbox("Marcar como conferido", value=True)
            if st.form_submit_button("Salvar contato", type="primary"):
                try:
                    repo.salvar_contato(c, codigo, nome, tel, obs, rev)
                    nf_nova = repo.nf_do_rotulo(nf_escolhida)
                    if nf_nova != (linha["NotaFiscal"] if isinstance(linha["NotaFiscal"], str) else None):
                        repo.definir_nota_fiscal(c, codigo, nf_nova)
                except ValueError as erro:
                    st.error(str(erro))
                else:
                    avisar(f"Contato de {linha['NomeCliente']} salvo.")
                    recarregar()


# ---------------------------------------------------------------- aba: contatos

def aba_contatos(c):
    df = _contatos(c)
    if df.empty:
        st.info("Nenhum contato cadastrado ainda.")
        return

    so_pendentes = st.toggle("Só os não conferidos", value=False)
    vis = df[~df["Revisado"]] if so_pendentes else df
    vis = vis.reset_index(drop=True)
    st.caption(f"{len(vis)} de {len(df)} contato(s). Edite direto na tabela e clique em Salvar. "
               "“Como chamar” é o nome usado no cumprimento da mensagem (só o primeiro nome, ou quem recebe). "
               "Telefone: DDD + número. Situação INCOBRAVEL tira o cliente da fila em todos os ciclos.")

    base = pd.DataFrame({
        "CodigoCliente": vis["CodigoCliente"],
        "Cliente": vis["NomeCliente"],
        "Animais": vis["Animais"].fillna(""),
        "Como chamar": vis["NomeContato"],
        "WhatsApp": vis["TelefoneWhatsapp"].map(repo.formatar_telefone),
        "Situacao": vis["Situacao"],
        "NF padrão": vis["NotaFiscal"].map(repo.rotulo_nf),
        "Observacao": vis["Observacao"],
        "Conferido": vis["Revisado"],
    })
    versao = st.session_state.setdefault("versao_editor", 0)
    chave = f"editor_contatos_{versao}_{so_pendentes}"
    st.data_editor(
        base, key=chave, hide_index=True, use_container_width=True, num_rows="fixed",
        disabled=["CodigoCliente", "Cliente", "Animais"],
        column_config={
            "CodigoCliente": st.column_config.NumberColumn("Código", format="%d"),
            "Animais": st.column_config.TextColumn("Animais", help="Todos os animais do cliente. † = falecido.",
                                                   width="medium"),
            "Situacao": st.column_config.SelectboxColumn("Situação", options=list(repo.SITUACOES), required=True),
            "NF padrão": st.column_config.SelectboxColumn(
                "NF padrão", options=[repo.NF_SEM] + list(repo.NF_ROTULOS.values()),
                help="Só pré-preenche a NF dos pagamentos deste cliente na Conciliação (lá dá para trocar a cada "
                     "pagamento). Escolha “— sem NF —” para desfazer."),
            "Observacao": "Observação",
            "Conferido": st.column_config.CheckboxColumn("Conferido"),
        },
    )

    if st.button("Salvar alterações", type="primary"):
        editadas = st.session_state.get(chave, {}).get("edited_rows", {})
        if not editadas:
            st.info("Nada foi alterado.")
            return
        salvos, erros = 0, []
        for idx, mudancas in editadas.items():
            linha = base.iloc[int(idx)].copy()
            for coluna, valor in mudancas.items():
                linha[coluna] = valor
            try:
                repo.salvar_contato(c, int(linha["CodigoCliente"]), linha["Como chamar"], linha["WhatsApp"],
                                    linha["Observacao"], bool(linha["Conferido"]))
                if "Situacao" in mudancas:
                    repo.definir_situacao(c, int(linha["CodigoCliente"]), linha["Situacao"])
                if "NF padrão" in mudancas:
                    repo.definir_nota_fiscal(c, int(linha["CodigoCliente"]), repo.nf_do_rotulo(linha["NF padrão"]))
                salvos += 1
            except ValueError as erro:
                erros.append(f"{linha['Cliente']}: {erro}")
        for e in erros:
            st.error(e)
        if salvos:
            st.session_state["versao_editor"] = versao + 1
            avisar(f"{salvos} contato(s) salvo(s)." + (f" {len(erros)} com erro." if erros else ""))
            recarregar()


# ---------------------------------------------------------------- aba: mensagens

DESCRICAO_MARCADORES = {
    "nome_contato": "como chamar a pessoa (aba Contatos), ex.: Maria",
    "nome_cliente": "nome do tutor no cadastro",
    "animais": "pets, ex.: Mel e Thor (na cobrança: os com sessão em aberto; nas outras mensagens: todos os vivos)",
    "do_pet": "os mesmos pets com “do/da” pelo sexo do cadastro, ex.: do Thor e da Mel (sem sexo: de Rex)",
    "o_pet": "os mesmos pets com “o/a”, ex.: o Thor e a Mel (sem sexo: Rex)",
    "mes": "mês do ciclo, ex.: agosto de 2026",
    "lista_sessoes": "uma linha por sessão (agrupada por mês, com subtotal, se houver mais de um mês)",
    "total": "valor total em aberto, ex.: R$ 1.234,50",
}


def exemplo_previa(c, ciclo):
    """(linha, sessoes) para a previa: o primeiro cliente REAL da fila; se nao houver, um exemplo inventado."""
    if ciclo:
        fila = _fila(c)
        if not fila.empty:
            linha = fila.iloc[0]
            return linha, _sessoes(c, int(linha["CodigoCliente"]))
    mes = repo.mes_sugerido()
    linha = {"NomeContato": "Maria", "NomeCliente": "Maria da Silva", "MesCiclo": mes, "TotalEmAberto": 270}
    sessoes = pd.DataFrame(
        [(mes.replace(day=5), "Thor", "Fisioterapia", 120, False, "Macho"),
         (mes.replace(day=12), "Mel", "Acupuntura", 150, False, "Fêmea")],
        columns=["DataSessao", "NomeAnimal", "ProdutoServico", "Valor", "Parcial", "Sexo"])
    return linha, sessoes


def aba_mensagens(c, ciclo):
    df = _mensagens(c)
    st.markdown("**Marcadores** que você pode usar no texto: "
                + " · ".join(f"`{{{m}}}`" for m in repo.MARCADORES))
    with st.expander("O que cada marcador vira"):
        for m in repo.MARCADORES:
            st.markdown(f"- `{{{m}}}` — {DESCRICAO_MARCADORES[m]}")

    NOVA = "➕ Nova mensagem"
    escolha = st.selectbox("Mensagem", [NOVA] + df["Nome"].tolist(), key="msg_editar")
    atual = None if escolha == NOVA else df[df["Nome"] == escolha].iloc[0]

    nome = st.text_input("Nome", value="" if atual is None else atual["Nome"], disabled=atual is not None,
                         key=f"m_nome_{escolha}",
                         help="O nome não muda depois de criado (o histórico de envios guarda esse nome). "
                              "Para trocar, crie outra mensagem e desative esta.")
    texto = st.text_area("Texto", value="" if atual is None else atual["Texto"], height=300, key=f"m_texto_{escolha}",
                         help="Use *texto* para negrito no WhatsApp. Aperte Ctrl+Enter (ou clique fora) para atualizar a prévia.")
    tipos = list(repo.TIPOS_MENSAGEM)
    tipo = st.radio("Tipo", tipos, index=tipos.index(atual["Tipo"]) if atual is not None else 0, horizontal=True,
                    format_func=repo.TIPOS_MENSAGEM.get, key=f"m_tipo_{escolha}",
                    help="Cobrança: aparece na Fila e o envio conta como cobrança do ciclo. Outra (ex.: pedido de "
                         "autorização de imagem): só na aba Outras mensagens, para qualquer cliente, devendo ou não; "
                         "o envio NÃO conta como cobrança.")
    col1, col2 = st.columns(2)
    ativa = col1.checkbox("Ativa (aparece na hora de enviar)", value=True if atual is None else bool(atual["Ativo"]),
                          key=f"m_ativa_{escolha}")
    inicial = col2.checkbox("É a mensagem inicial (padrão para quem ainda não foi cobrado)",
                            value=False if atual is None else bool(atual["EhInicial"]), key=f"m_ini_{escolha}",
                            disabled=tipo == "OUTRA")

    desconhecidos = repo.marcadores_desconhecidos(texto)
    if desconhecidos:
        st.warning("Marcador(es) que o app não conhece: " + ", ".join(f"`{{{m}}}`" for m in desconhecidos)
                   + ". Eles ficariam escritos assim na mensagem. Confira a digitação.")
    so_cobranca = [m for m in repo.MARCADORES_SO_COBRANCA if f"{{{m}}}" in (texto or "")]
    if tipo == "OUTRA" and so_cobranca:
        st.warning("Numa mensagem que não é cobrança não há valor nem sessões: " + ", ".join(f"`{{{m}}}`" for m in so_cobranca)
                   + " ficariam escritos assim.")

    st.markdown("**Prévia**")
    if tipo == "OUTRA":
        st.code(repo.renderizar_mensagem(texto, repo.contexto_avulso(
            "Maria", "Maria da Silva", [("Thor", "Macho"), ("Mel", "Fêmea")])), language=None)
        st.caption("Prévia com um exemplo inventado (Maria, tutora do Thor e da Mel).")
    else:
        linha, sessoes = exemplo_previa(c, ciclo)
        st.code(repo.renderizar_mensagem(texto, repo.montar_contexto(linha, sessoes)), language=None)
        st.caption("Prévia com o primeiro cliente da fila (ou um exemplo inventado, se a fila estiver vazia).")

    if st.button("Salvar mensagem", type="primary"):
        try:
            repo.salvar_mensagem(c, nome if atual is None else atual["Nome"], texto, ativa,
                                 inicial and tipo != "OUTRA", tipo=tipo)
        except ValueError as erro:
            st.error(str(erro))
        else:
            avisar(f"Mensagem “{(nome if atual is None else atual['Nome']).strip()}” salva.")
            recarregar()


# ---------------------------------------------------------------- aba: outras mensagens

def _pets(valor) -> list[tuple[str, str | None]]:
    """Coluna Pets (ARRAY<STRUCT<Nome, Sexo>> do BigQuery) -> [(nome, sexo)]."""
    if valor is None or isinstance(valor, float):  # float = NaN (sem pets)
        return []
    return [(p["Nome"], p["Sexo"]) for p in valor]


def aba_outras_mensagens(c, ciclo):
    st.caption("Mensagens que **não são cobrança** (ex.: pedido de autorização de uso de imagem), para qualquer "
               "cliente com pet vivo, **devendo ou não**. O envio fica registrado à parte: não conta como cobrança "
               "na Fila nem no histórico do ciclo. Pets falecidos nunca entram na mensagem.")
    painel_envio(c, avulsa=True)

    msgs = _mensagens(c)
    msgs = msgs[msgs["Ativo"] & (msgs["Tipo"] == "OUTRA")]
    if msgs.empty:
        st.info("Nenhuma mensagem do tipo “Outra” ativa. Na aba Mensagens, crie uma e escolha o tipo "
                "“Outra (não é cobrança)”.")
        return
    nome_msg = st.selectbox("Mensagem", msgs["Nome"].tolist(), key="av_msg")
    clientes = _clientes_avulsas(c, nome_msg)

    f1, f2, f3, f4 = st.columns(4)
    meses = int(f1.number_input("Atendidos nos últimos N meses", min_value=0, value=6, step=1, key="av_meses",
                                help="0 = todos os clientes com pet vivo, mesmo quem não vem há muito tempo."))
    rankings = f2.multiselect("Ranking ABC", ["A", "B", "C", "sem ranking"], key="av_rank",
                              help="Vazio = todos. O plano de marketing começa pelos A.")
    sem_autorizacao = f3.toggle("Só quem ainda não autorizou imagem", value=True, key="av_sem_aut",
                                help="Lê a tag AUTORIZA-IMAGEM do cadastro do Simples Vet.")
    nao_receberam = f4.toggle("Só quem ainda não recebeu esta mensagem", value=True, key="av_nao_rec")
    busca = st.text_input("Buscar cliente ou pet", key="av_busca")

    v = clientes
    if meses > 0:
        corte = repo.hoje() - pd.DateOffset(months=meses)
        v = v[v["UltimoAtendimento"].notna() & (pd.to_datetime(v["UltimoAtendimento"]) >= corte)]
    if rankings:
        v = v[v["RankingABC"].fillna("sem ranking").isin(rankings)]
    if sem_autorizacao:
        v = v[~v["AutorizouImagem"]]
    if nao_receberam:
        v = v[v["UltimoEnvioMensagem"].isna()]
    pets_txt = v["Pets"].map(lambda p: repo.juntar_lista(sorted({n for n, _ in _pets(p)})))
    if busca.strip():
        alvo = busca.strip().lower()
        manter = v["NomeCliente"].str.lower().str.contains(alvo, regex=False) | pets_txt.str.lower().str.contains(alvo, regex=False)
        v, pets_txt = v[manter], pets_txt[manter]
    v, pets_txt = v.reset_index(drop=True), pets_txt.reset_index(drop=True)
    if v.empty:
        st.info("Nenhum cliente com esses filtros.")
        return

    tabela = pd.DataFrame({
        "Cliente": v["NomeCliente"], "Pets": pets_txt, "Como chamar": v["NomeContato"],
        "WhatsApp": v["TelefoneWhatsapp"].map(repo.formatar_telefone),
        "Ranking": v["RankingABC"].fillna(""),
        "Último atendimento": pd.to_datetime(v["UltimoAtendimento"]),
        "Autorizou imagem": v["AutorizouImagem"].map(lambda b: "sim" if b else ""),
        "Recebeu esta mensagem": v["UltimoEnvioMensagem"],
    })
    st.caption(f"{len(v)} cliente(s)")
    evento = st.dataframe(formatada(tabela, datas=["Último atendimento"], data_hora=["Recebeu esta mensagem"]),
                          hide_index=True, use_container_width=True, on_select="rerun",
                          selection_mode="multi-row", key=chave_tabela(f"av_tab_{nome_msg}_{meses}_{rankings}_{sem_autorizacao}_{nao_receberam}_{busca}"))
    linhas = linhas_selecionadas(evento, v)
    if not linhas:
        st.caption("Selecione os clientes que vão receber a mensagem.")
        return
    sel = v.iloc[linhas]
    if st.button(f"Preparar “{nome_msg}” para {len(sel)} cliente(s)", type="primary", key="av_preparar"):
        texto_msg = msgs[msgs["Nome"] == nome_msg].iloc[0]["Texto"]
        itens = []
        for _, r in sel.iterrows():
            pets = _pets(r["Pets"])
            contexto = repo.contexto_avulso(r["NomeContato"], r["NomeCliente"], pets)
            texto = repo.renderizar_mensagem(texto_msg, contexto)
            try:
                telefone = repo.normalizar_telefone(r["TelefoneWhatsapp"])
            except ValueError:
                telefone = None
            url, no_link = repo.link_whatsapp(telefone, texto) if telefone else (None, False)
            itens.append({"codigo": int(r["CodigoCliente"]), "cliente": r["NomeCliente"], "animais": contexto["animais"],
                          "contato": r["NomeContato"], "telefone": telefone, "texto": texto, "url": url,
                          "texto_no_link": no_link, "total": 0.0, "ja_recebeu": pd.notna(r["UltimoEnvioMensagem"])})
        st.session_state["preparados"] = {"mensagem": nome_msg, "ciclo": None, "itens": itens, "ignorados": 0,
                                          "avulsa": True}
        st.session_state["enviados"] = set()
        st.rerun()


# ---------------------------------------------------------------- aba: historico

def fmt_dt(ts) -> str:
    if ts is None or pd.isna(ts):
        return ""
    return pd.Timestamp(ts).tz_convert(repo.TZ).strftime("%d/%m %H:%M")


def nf_historico(linha) -> str:
    nf = linha["NotaFiscal"]
    if not isinstance(nf, str) or not nf:
        return ""
    return f"{'com CPF' if nf == 'COM_CPF' else 'sem CPF'} — {'emitida' if linha['NFEmitida'] else 'NÃO emitida'}"


def fmt_data(d, formato: str = "%d/%m/%Y") -> str:
    return "" if d is None or pd.isna(d) else f"{d:{formato}}"


def formatada(df: pd.DataFrame, dinheiro=(), datas=(), data_hora=(), mes_ano=()):
    """Tabela com data e dinheiro ainda como DATA e NUMERO por baixo (a ordenacao ao clicar no cabecalho fica certa)
    e so a EXIBICAO no padrao brasileiro (05/12/2026, R$ 1.234,50), via Styler do pandas. Antes as colunas viravam texto
    (f"{d:%d/%m/%Y}", repo.brl) e o grid ordenava letra a letra: "05/12" antes de "28/11", "R$ 1.200" antes de "R$ 90".
    O column_config do Streamlit nao tem formato de real com virgula, por isso o Styler."""
    fmts = {col: repo.brl for col in dinheiro} | {col: fmt_data for col in datas} \
        | {col: fmt_dt for col in data_hora} | {col: (lambda d: fmt_data(d, "%m/%Y")) for col in mes_ano}
    return df.style.format({k: v for k, v in fmts.items() if k in df.columns}, na_rep="")


def status_nf(emitida_em) -> str:
    return f"Emitida em {fmt_dt(emitida_em)[:5]}" if pd.notna(emitida_em) else "Pendente"


def situacao_nfse(linha) -> str:
    """Coluna 'NFS-e pelo app': ultima tentativa de emissao pela API (vazio = nunca tentou pelo app)."""
    st_ = linha.get("Status")
    if not isinstance(st_, str):
        return ""
    if st_ == "EMITIDA":
        return f"✅ nº {int(linha['NumeroNFSe'])}" if pd.notna(linha.get("NumeroNFSe")) else "✅ emitida"
    if st_ == "REJEITADA":
        return f"❌ {str(linha.get('Erros') or '')[:80]}"
    return "⏳ verificar"  # PENDENTE / INCERTA


def em_nome_de(linha) -> str:
    """'' = NF no nome/CPF do cadastro; senao o tomador alternativo do pagamento (CPF mascarado)."""
    nome = linha.get("TomadorNome")
    if not isinstance(nome, str) or not nome:
        return ""
    doc = linha.get("TomadorDocMascarado")
    return f"{nome} · {doc}" if isinstance(doc, str) and doc else nome


def montar_tabela_nf(nf: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "Data do pagamento": pd.to_datetime(nf["Data"]),
        "Cliente": nf["NomeCliente"],
        "Animais": nf["Animais"].fillna("").str.replace(", ", " / ", regex=False),
        "Valor": nf["Valor"].astype(float),
        "Forma": nf["FormaPagamento"],
        "NF": nf["NotaFiscal"].map(tipo_nf),
        "NF em nome de": nf.apply(em_nome_de, axis=1),
        "Status NF": nf["NFEmitidaEm"].map(status_nf),
        "Avisos": nf.apply(lambda r: "sem CPF no cadastro" if r["NotaFiscal"] == "COM_CPF" and not r["TemCPF"] else "",
                           axis=1),
        "Observação": nf["Observacao"].fillna(""),
        "NFS-e pelo app": nf.apply(situacao_nfse, axis=1) if "Status" in nf else "",
    })


PASTA_DANFSE = Path("/danfse")  # pasta de NFS-e do usuario, montada pelo docker-compose (NFSE_PASTA_DANFSE)


def pasta_danfse() -> str | None:
    """Caminho (no Windows) da pasta de NFS-e, se configurada e montada. Nota de TESTE nunca vai para la."""
    host = os.environ.get("NFSE_PASTA_DANFSE", "").strip()
    return host if host and PASTA_DANFSE.is_dir() and nfse.ambiente() == "producao" else None


def salvar_danfse(c, chave: str, xml: str, cliente, animais) -> str:
    """Gera o PDF e grava na pasta como Cliente_Paciente_AAAAMMDD.pdf (_2, _3... se ja existir). Devolve o nome."""
    nome = danfse.salvar_na_pasta(PASTA_DANFSE, danfse.nome_padrao(cliente, animais, xml), danfse.gerar(xml))
    repo.marcar_danfse_salvo(c, chave, nome)
    return nome


def bloco_danfse(c, ids: list[str], amb: str, visivel: pd.DataFrame):
    """PDF (DANFSe) das selecionadas que ja foram emitidas pelo app. Gerado aqui a partir do XML (danfse.py): a API
    de PDF do governo foi suspensa pela NT 008/2026. Baixar (1 nota = PDF; varias = ZIP) ou salvar na pasta de NFS-e."""
    notas = repo.xmls_nfse(c, ids, amb)
    if not notas:
        return
    pasta = pasta_danfse()
    faltam = [n for n in notas if not n["DanfseArquivo"]]
    if pasta and faltam:
        if st.button(f"💾 Salvar DANFSe na pasta ({len(faltam)})", use_container_width=True, key="nf_danfse_pasta"):
            info = visivel.set_index("PagamentoId")
            nomes = [salvar_danfse(c, n["ChaveAcesso"], n["XmlNFSe"], info.at[n["PagamentoId"], "NomeCliente"],
                                   info.at[n["PagamentoId"], "Animais"]) for n in faltam]
            avisar(f"Salvo(s) em {pasta}:  \n" + "  \n".join(f"📁 {x}" for x in nomes))
            recarregar()
    elif pasta:
        st.caption("DANFSe já salvo na pasta: " + ", ".join(n["DanfseArquivo"] for n in notas))
    try:
        arquivos = [(danfse.nome_arquivo(n["XmlNFSe"]), danfse.gerar(n["XmlNFSe"])) for n in notas]
    except Exception as e:  # noqa: BLE001 - um XML estranho nao pode derrubar a aba
        st.error(f"Não consegui gerar o DANFSe: {type(e).__name__}: {e}")
        return
    if len(arquivos) == 1:
        nome, dados, mime = arquivos[0][0], arquivos[0][1], "application/pdf"
    else:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            for nome_pdf, pdf in arquivos:
                z.writestr(nome_pdf, pdf)
        nome, dados, mime = f"DANFSe_{len(arquivos)}_notas.zip", buf.getvalue(), "application/zip"
    st.download_button(f"📄 Baixar DANFSe ({len(arquivos)})", dados, file_name=nome, mime=mime,
                       use_container_width=True, key="nf_danfse")


def bloco_emissao_nfse(c, visivel: pd.DataFrame, ids: list[str]):
    """Emite as NFS-e selecionadas pela API do Emissor Nacional (nfse.py). Dois passos: pedir e confirmar."""
    pronto, motivo = nfse.configurado()
    if not pronto:
        st.caption(f"Emissão pelo app desligada: {motivo}.")
        return
    amb = nfse.ambiente()
    teste = amb == "restrita"
    bloco_danfse(c, ids, amb, visivel)
    rotulo = f"🧾 Emitir NFS-e ({len(ids)})" + (" — TESTE" if teste else "")
    if st.button(rotulo, use_container_width=True, key="nf_emitir"):
        st.session_state["nf_emitir_ids"] = ids
    if st.session_state.get("nf_emitir_ids") != ids:
        return
    sel = visivel[visivel["PagamentoId"].isin(ids)]
    if teste:
        st.info(f"**Ambiente de TESTE** (produção restrita do governo): {len(ids)} nota(s) de "
                f"{repo.brl(sel['Valor'].sum())} **sem valor fiscal**. Nada é marcado como emitido.")
    else:
        st.warning(f"Emitir **{len(ids)} NFS-e de verdade** ({repo.brl(sel['Valor'].sum())}) no Emissor Nacional. "
                   "Nota emitida só se desfaz por cancelamento.")
    k1, k2 = st.columns(2)
    if k1.button("Confirmar emissão", type="primary", use_container_width=True, key="nf_emitir_sim"):
        linhas = []
        with st.spinner("Emitindo..."):
            for _, p in sel.iterrows():
                r = nfse.emitir_pagamento(c, p["PagamentoId"])
                quem = f"{p['NomeCliente']} ({repo.brl(p['Valor'])})"
                if r.status == "EMITIDA":
                    linhas.append(f"✅ {quem}: NFS-e nº {r.numero_nfse}")
                    if pasta_danfse() and r.xml_nfse:
                        try:  # a nota ja saiu: falha ao salvar o PDF so vira aviso (da para salvar depois pelo botao)
                            linhas[-1] += f" · 📁 {salvar_danfse(c, r.chave, r.xml_nfse, p['NomeCliente'], p['Animais'])}"
                        except Exception as e:  # noqa: BLE001
                            linhas[-1] += f" · ⚠️ PDF não salvo na pasta ({type(e).__name__}): use “Salvar DANFSe na pasta”"
                elif r.status == "INCERTA":
                    linhas.append(f"⏳ {quem}: sem resposta do governo; use “Verificar pendentes” — {'; '.join(r.erros)}")
                else:
                    linhas.append(f"❌ {quem}: {'; '.join(r.erros)}")
        st.session_state.pop("nf_emitir_ids", None)
        avisar(("**TESTE (sem valor fiscal)**  \n" if teste else "") + "  \n".join(linhas))
        recarregar()
    if k2.button("Cancelar", use_container_width=True, key="nf_emitir_nao"):
        st.session_state.pop("nf_emitir_ids", None)
        st.rerun()


def aba_notas_fiscais(c):
    st.caption("Uma linha por **pagamento** que pediu nota fiscal. A NF é decidida na aba Conciliação, ao registrar "
               "o pagamento (vem preenchida com a NF padrão do cliente, mas você troca a cada pagamento): "
               "quem não pagou não aparece aqui.")
    nf = _notas_fiscais(c)
    if nf.empty:
        st.info("Nenhum pagamento com nota fiscal marcada. Escolha a NF ao registrar o pagamento na aba Conciliação "
                "(ou selecione um pagamento já registrado lá e use “Aplicar NF”).")
        return
    if nfse.configurado()[0]:
        amb = nfse.ambiente()
        emissoes = _emissoes_nfse(c, amb)
        nf = nf.merge(emissoes, on="PagamentoId", how="left")
        abertas = int(emissoes["Status"].isin(["PENDENTE", "INCERTA"]).sum()) if not emissoes.empty else 0
        st.caption("Emissão pelo app: " + ("**ambiente de TESTE** (notas sem valor fiscal)" if amb == "restrita"
                                          else "**PRODUÇÃO**") + f" · certificado válido até "
                   f"{nfse.validade_certificado():%d/%m/%Y}")
        if abertas and st.button(f"⏳ Verificar {abertas} emissão(ões) sem resposta", key="nf_resolver"):
            n = nfse.resolver_pendentes(c)
            avisar(f"{n} emissão(ões) confirmada(s) com o governo.")
            recarregar()

    pendentes = nf[nf["NFEmitidaEm"].isna()]
    cols = st.columns(3)
    cols[0].metric("NF pendente", len(pendentes), repo.brl(pendentes["Valor"].sum()), delta_color="off")
    cols[1].metric("NF emitida", int(nf["NFEmitidaEm"].notna().sum()))
    cols[2].metric("Pendentes com CPF, sem CPF no cadastro",
                   int(((pendentes["NotaFiscal"] == "COM_CPF") & ~pendentes["TemCPF"]).sum()),
                   help="Pediram NF com CPF, mas o cliente não tem CPF válido no Simples Vet: cadastre antes de emitir.")

    f1, f2 = st.columns(2)
    so_pendentes = f1.toggle("Só pendentes", value=True, key="nf_so_pendentes")
    meses = sorted({d.replace(day=1) for d in nf["Data"]}, reverse=True)
    mes = f2.selectbox("Mês do pagamento", [None] + meses, key="nf_mes",
                       format_func=lambda m: "Todos" if m is None else repo.nome_mes(m))

    visivel = pendentes if so_pendentes else nf
    if mes is not None:
        visivel = visivel[visivel["Data"].map(lambda d: d.replace(day=1) == mes)]
    visivel = visivel.reset_index(drop=True)
    if visivel.empty:
        st.success("Nenhuma NF pendente com esses filtros. 🎉" if so_pendentes else "Nenhum pagamento com esses filtros.")
        return

    evento = st.dataframe(formatada(montar_tabela_nf(visivel), dinheiro=["Valor"], datas=["Data do pagamento"]), hide_index=True, use_container_width=True,
                          on_select="rerun", selection_mode="multi-row", key=chave_tabela(f"nf_{so_pendentes}_{mes}"))
    linhas = linhas_selecionadas(evento, visivel)
    if not linhas:
        st.caption("Selecione uma ou mais linhas para marcar a NF.")
        return

    ids = visivel.iloc[linhas]["PagamentoId"].tolist()
    st.subheader(f"{len(ids)} selecionado(s)")
    b1, b2 = st.columns(2)
    if b1.button("Marcar NF emitida", type="primary", use_container_width=True, key="nf_marcar"):
        for pid in ids:
            repo.marcar_nf_emitida(c, pid, True)
        avisar(f"NF marcada como emitida em {len(ids)} pagamento(s).")
        recarregar()
    if b2.button("Desmarcar NF emitida", use_container_width=True, key="nf_desmarcar"):
        for pid in ids:
            repo.marcar_nf_emitida(c, pid, False)
        avisar(f"NF desmarcada em {len(ids)} pagamento(s).")
        recarregar()
    bloco_tomador(c, visivel, ids)
    bloco_emissao_nfse(c, visivel, ids)


def bloco_tomador(c, visivel: pd.DataFrame, ids: list[str]):
    """NF em nome de outra pessoa/empresa (CPF ou CNPJ diferente do cadastro), so para NF ainda nao emitida."""
    sel = visivel[visivel["PagamentoId"].isin(ids) & visivel["NFEmitidaEm"].isna()]
    if sel.empty:
        return
    with st.expander(f"✏️ Trocar tomador — NF em nome de outra pessoa ({len(sel)})"):
        st.caption("Quando a nota sai no CPF/CNPJ e nome de quem pagou, não do tutor cadastrado no Simples Vet. "
                   "Vale só para estes pagamentos (a NF vira “com CPF”); marque a caixa para virar o padrão do "
                   "cliente nos próximos pagamentos. Nota já emitida não muda.")
        # chave por selecao + versao: depois de salvar, os campos voltam vazios (ver limpar_conciliacao)
        k = f"{abs(hash(tuple(sorted(sel['PagamentoId']))))}_{st.session_state.get('nf_tom_versao', 0)}"
        with st.form(f"nf_tomador_{k}", border=False):
            t1, t2 = st.columns([1, 2])
            doc = t1.text_input("CPF ou CNPJ", placeholder="000.000.000-00", key=f"nf_tom_doc_{k}")
            nome = t2.text_input("Nome / razão social na NF", key=f"nf_tom_nome_{k}")
            padrao = st.checkbox("Usar também como padrão do(s) cliente(s)", key=f"nf_tom_padrao_{k}")
            k1, k2 = st.columns(2)
            salvar = k1.form_submit_button("Salvar tomador", type="primary", use_container_width=True)
            voltar = k2.form_submit_button("Voltar ao nome/CPF do cadastro", use_container_width=True)
        if salvar or voltar:
            d, n = (doc, nome) if salvar else (None, None)
            try:
                trocados = sum(repo.definir_tomador_pagamento(c, pid, d, n) for pid in sel["PagamentoId"])
                if padrao:
                    for cod in sel["CodigoCliente"].dropna().unique():
                        repo.definir_tomador_padrao(c, int(cod), d, n)
            except ValueError as erro:
                st.error(str(erro))
            else:
                st.session_state["nf_tom_versao"] = st.session_state.get("nf_tom_versao", 0) + 1
                avisar(f"Tomador de {trocados} NF(s): " + (n.strip() if salvar else "nome/CPF do cadastro")
                       + (" (e padrão do cliente)." if padrao else "."))
                recarregar()


# ---------------------------------------------------------------- aba: conciliação

def rotulo_cliente(linha) -> str:
    animais = f" — {linha['Animais']}" if isinstance(linha["Animais"], str) and linha["Animais"] else ""
    return f"{linha['Nome']} ({int(linha['CodigoCliente'])}){animais}"


OPCOES_NF = [repo.NF_SEM] + list(repo.NF_ROTULOS.values())


def limpar_conciliacao():
    """Faz o formulario de pagamento voltar em branco no proximo rerun, trocando a 'versao' que vai no fim da chave
    de cada campo: chave nova = campo novo, com o valor padrao. Apagar a chave do st.session_state NAO basta: o
    navegador continua mostrando (e reenviando) o valor antigo — foi assim que um pagamento saiu duplicado."""
    st.session_state["cc_versao"] = st.session_state.get("cc_versao", 0) + 1


def cc(nome: str) -> str:
    """Chave de um campo do formulario de pagamento, com a versao atual (ver limpar_conciliacao)."""
    return f"{nome}_v{st.session_state.get('cc_versao', 0)}"


def nf_pagamento(linha) -> str:
    tipo = tipo_nf(linha["NotaFiscal"])
    if not tipo:
        return ""
    quem = em_nome_de(linha)
    return f"{tipo} — {'emitida' if pd.notna(linha['NFEmitidaEm']) else 'pendente'}" + (f" · em nome de {quem}" if quem else "")


def aba_conciliacao(c):
    st.caption("Substitui a planilha de conciliação: dinheiro que caiu no extrato ou foi repassado por cartão "
               "na clínica, contra o que está no Simples Vet. **Sem vínculo a uma venda específica**: controla "
               "se a baixa foi dada e se este pagamento precisa de nota fiscal (que vai para a aba Notas fiscais).")

    with st.container(border=True):
        st.markdown("**➕ Registrar pagamento**")
        clientes = _clientes_busca(c).set_index("CodigoCliente", drop=False)
        opcoes = [None] + clientes["CodigoCliente"].tolist()
        rotulos = {None: "— selecione —"} | {int(cod): rotulo_cliente(r) for cod, r in clientes.iterrows()}
        # o cliente fica FORA do formulario: escolher o cliente e o unico campo que recarrega a tela, para trazer
        # a NF padrao dele; os outros campos so vao para o servidor ao clicar em "Registrar pagamento"
        codigo = st.selectbox("Cliente", opcoes, format_func=lambda cod: rotulos[cod], key=cc("cc_cliente"),
                              help="Busque pelo nome do cliente OU do animal: o nome no extrato quase nunca "
                                   "é igual ao do cadastro.")
        cli = clientes.loc[codigo] if codigo is not None else None
        nf_padrao = cli["NotaFiscal"] if cli is not None and isinstance(cli["NotaFiscal"], str) else None

        with st.form(cc("cc_form"), border=False):
            col1, col2, col3 = st.columns(3)
            data_pag = col1.date_input("Data", value=repo.hoje(), format="DD/MM/YYYY", key=cc("cc_data"))
            valor_pag = col2.number_input("Valor (R$)", value=None, min_value=0.0, step=1.0, format="%.2f",
                                          placeholder="0,00", key=cc("cc_valor"))
            forma_pag = col3.selectbox("Forma de pagamento", repo.FORMAS_PAGAMENTO,
                                       index=repo.FORMAS_PAGAMENTO.index(repo.FORMA_PADRAO), key=cc("cc_forma"))
            nome_extrato = st.text_input("Nome como aparece no extrato/comprovante", key=cc("cc_nome_extrato"))
            observacao = st.text_input("Observação (opcional)", key=cc("cc_observacao"))

            col_nf, col_padrao = st.columns(2)
            # a chave muda com o cliente: assim a NF volta para a padrao dele sempre que outro cliente e escolhido
            nf_rotulo = col_nf.selectbox(
                "Nota fiscal deste pagamento", OPCOES_NF, key=cc(f"cc_nf_{codigo}"),
                index=OPCOES_NF.index(repo.rotulo_nf(nf_padrao) or repo.NF_SEM),
                help="Vem com a NF padrão do cliente; troque se neste pagamento for diferente. Com NF, o pagamento "
                     "aparece na aba Notas fiscais como pendente.")
            novo = cli is not None and not bool(cli["TemContato"])
            salvar_padrao = col_padrao.checkbox(
                "Usar como NF padrão deste cliente", key=cc("cc_nf_padrao"),
                help="Grava esta escolha no cadastro do cliente (aba Contatos) para vir preenchida nos próximos "
                     "pagamentos." + (" Este cliente ainda não tem contato: o contato é criado." if novo else ""))
            col_padrao.caption("NF padrão hoje: " + (repo.rotulo_nf(nf_padrao) or "sem NF") if cli is not None else "")

            # NF em nome de outra pessoa (filha, marido, empresa): o padrao do cliente ou digitado aqui
            tom_padrao = cli["TomadorPadraoNome"] if cli is not None and isinstance(cli["TomadorPadraoNome"], str) else None
            usar_tom_padrao = False
            if tom_padrao:
                usar_tom_padrao = st.checkbox(
                    f"NF em nome de **{tom_padrao}** ({cli['TomadorPadraoDocMascarado']}), o padrão deste cliente",
                    value=True, key=cc(f"cc_tom_usar_{codigo}"),
                    help="Só vale com “Fazer NF com CPF”. Desmarque para a NF sair no nome/CPF do cadastro.")
            with st.expander("NF em nome de outra pessoa (CPF/CNPJ diferente do cadastro)"):
                t1, t2 = st.columns([1, 2])
                tom_doc = t1.text_input("CPF ou CNPJ", placeholder="000.000.000-00", key=cc("cc_tom_doc"))
                tom_nome = t2.text_input("Nome / razão social na NF", key=cc("cc_tom_nome"))
                tom_salvar = st.checkbox("Usar como padrão deste cliente", key=cc("cc_tom_padrao"))
            enviar = st.form_submit_button("Registrar pagamento", type="primary")

        if enviar:
            try:
                nf = repo.nf_do_rotulo(nf_rotulo)
                repo.registrar_pagamento(c, data_pag, valor_pag, nome_extrato, forma_pag, codigo, observacao, nf,
                                         tomador_doc=tom_doc, tomador_nome=tom_nome,
                                         usar_tomador_padrao=usar_tom_padrao)
                if tom_salvar and (tom_doc.strip() or tom_nome.strip()):  # caixa marcada sem dados nao apaga o padrao
                    repo.definir_tomador_padrao(c, codigo, tom_doc, tom_nome)
            except ValueError as erro:
                st.error(str(erro))
            else:
                if salvar_padrao and nf != nf_padrao:
                    repo.definir_nota_fiscal(c, codigo, nf)
                avisar(f"Pagamento de {repo.brl(valor_pag)} registrado."
                       + (" NF pendente na aba Notas fiscais." if nf else ""))
                limpar_conciliacao()
                recarregar()

    so_pendentes = st.toggle("Só baixa pendente", value=True, key="cc_so_pendentes")
    pagtos = _pagamentos(c, so_pendentes)
    if pagtos.empty:
        st.success("Nada pendente de baixa. 🎉" if so_pendentes else "Nenhum pagamento registrado ainda.")
        return

    tabela = pd.DataFrame({
        "Data": pd.to_datetime(pagtos["Data"]), "Valor": pagtos["Valor"].astype(float),
        "Nome no extrato": pagtos["NomeNoExtrato"], "Forma": pagtos["FormaPagamento"], "Cliente": pagtos["NomeCliente"],
        "Animais": pagtos["Animais"].fillna(""), "Observação": pagtos["Observacao"].fillna(""),
        "Baixa": pagtos["BaixaConfirmadaEm"].map(lambda v: "Confirmada" if pd.notna(v) else "Pendente"),
        "NF": pagtos.apply(nf_pagamento, axis=1),
    })
    evento = st.dataframe(formatada(tabela, dinheiro=["Valor"], datas=["Data"]), hide_index=True, use_container_width=True,
                          on_select="rerun", selection_mode="multi-row", key=chave_tabela(f"cc_tabela_{so_pendentes}"))
    linhas = linhas_selecionadas(evento, pagtos)
    if not linhas:
        st.session_state.pop("cc_excluir_ids", None)   # sem selecao, nao sobra pedido de exclusao pendurado
        st.caption("Selecione uma ou mais linhas para marcar a baixa, mudar a NF ou excluir"
                   + (" (desligue “Só baixa pendente” para ver os já baixados)." if so_pendentes else "."))
        return

    ids = pagtos.iloc[linhas]["PagamentoId"].tolist()
    b1, b2 = st.columns(2)
    if b1.button(f"Marcar baixa confirmada ({len(ids)})", type="primary", use_container_width=True):
        for pid in ids:
            repo.confirmar_baixa_pagamento(c, pid, True)
        avisar(f"Baixa confirmada em {len(ids)} pagamento(s).")
        recarregar()
    if b2.button(f"Desmarcar ({len(ids)})", use_container_width=True):
        for pid in ids:
            repo.confirmar_baixa_pagamento(c, pid, False)
        avisar(f"Baixa desmarcada em {len(ids)} pagamento(s).")
        recarregar()

    n1, n2 = st.columns(2)
    nf_lote = n1.selectbox("Nota fiscal dos selecionados", OPCOES_NF, key="cc_nf_lote",
                           help="Para corrigir ou marcar a NF de pagamentos já registrados. “— sem NF —” tira a NF "
                                "(e a marca de emitida).")
    n2.write("")  # alinha o botao com a caixa ao lado
    if n2.button(f"Aplicar NF ({len(ids)})", use_container_width=True):
        nf = repo.nf_do_rotulo(nf_lote)
        for pid in ids:
            repo.definir_nf_pagamento(c, pid, nf)
        avisar(f"NF de {len(ids)} pagamento(s): {repo.rotulo_nf(nf) or 'sem NF'}.")
        recarregar()

    # excluir e em dois passos (pedir -> confirmar), porque apaga a linha de vez (inclusive a NF dela)
    if st.button(f"🗑️ Excluir ({len(ids)})", key="cc_excluir"):
        st.session_state["cc_excluir_ids"] = ids
    if st.session_state.get("cc_excluir_ids") == ids:
        escolhidos = tabela.iloc[linhas]
        with st.container(border=True):
            st.warning(f"Excluir {len(ids)} pagamento(s)? Use para registro duplicado ou feito por engano. "
                       "Some da conciliação e da aba Notas fiscais.")
            st.dataframe(formatada(escolhidos[["Data", "Valor", "Cliente", "Animais", "Forma", "NF"]], dinheiro=["Valor"],
                                   datas=["Data"]), hide_index=True,
                         use_container_width=True)
            e1, e2 = st.columns(2)
            if e1.button("Confirmar exclusão", type="primary", use_container_width=True, key="cc_excluir_sim"):
                apagados = sum(repo.excluir_pagamento(c, pid) for pid in ids)
                st.session_state.pop("cc_excluir_ids", None)
                avisar(f"{apagados} pagamento(s) excluído(s).")
                recarregar()
            if e2.button("Cancelar", use_container_width=True, key="cc_excluir_nao"):
                st.session_state.pop("cc_excluir_ids", None)
                st.rerun()


def aba_historico(c, ciclo):
    todos = sorted(set(_ciclos(c)), reverse=True)
    if not todos:
        st.info("Nenhum ciclo iniciado ainda.")
        return
    fotos = _ciclos_foto(c)

    def rotulo(mes):
        return repo.nome_mes(mes) + (" — em andamento" if mes == ciclo else "") + (" — encerrado" if mes in fotos else "")

    mes = st.selectbox("Ciclo", todos, format_func=rotulo, key="hist_ciclo")

    if mes in fotos:
        h = _historico(c, mes)
        aberto = h[h["SituacaoFinal"] == "EM_ABERTO"]
        # NF por ciclo so existe nas fotos de antes de 04/11/2026; depois, o historico de NF fica na aba Notas fiscais
        precisam_nf = h[h["NotaFiscal"].notna()]
        cols = st.columns(5 if len(precisam_nf) else 4)
        cols[0].metric("Clientes no ciclo", len(h))
        cols[1].metric("Cobrados", int((h["QtdEnvios"] > 0).sum()), f"{int(h['QtdEnvios'].sum())} envio(s)", delta_color="off")
        cols[2].metric("Ainda deviam ao encerrar", len(aberto), repo.brl(aberto["EmAbertoNoFechamento"].sum()), delta_color="off")
        cols[3].metric("Quitaram", int((h["SituacaoFinal"] == "QUITADO").sum()))
        if len(precisam_nf):
            cols[4].metric("NF emitida", f"{int(precisam_nf['NFEmitida'].sum())} de {len(precisam_nf)}")
        tabela = pd.DataFrame({
            "Cliente": h["NomeCliente"],
            "Envios": h["QtdEnvios"],
            "1ª cobrança": h["PrimeiraCobrancaEm"],
            "Última": h["UltimaCobrancaEm"],
            "Última mensagem": h["UltimaMensagem"].fillna(""),
            "Valor cobrado": h["ValorCobrado"].astype(float),
            "Devia ao encerrar": h["EmAbertoNoFechamento"].astype(float),
            "Resultado": h["SituacaoFinal"].map({"QUITADO": "Quitou", "EM_ABERTO": "Ainda devia"}),
            "NF": h.apply(nf_historico, axis=1),
            "Marcações": h.apply(lambda r: ", ".join(x for x, ativo in (("não cobrar no ciclo", r["NaoCobrarNoCiclo"]),
                                                                        ("incobrável", r["Incobravel"])) if ativo), axis=1),
        })
        if not len(precisam_nf):
            tabela = tabela.drop(columns="NF")
        st.dataframe(formatada(tabela, dinheiro=["Valor cobrado", "Devia ao encerrar"], data_hora=["1ª cobrança", "Última"]),
                     hide_index=True, use_container_width=True)
        st.caption(f"Foto gravada ao iniciar o ciclo seguinte ({fmt_dt(h['FechadoEm'].iloc[0])}). "
                   "Ela não muda depois: é o retrato de como o ciclo terminou.")
    elif mes == ciclo:
        st.info("Este ciclo está em andamento: o estado atual está na aba **Fila**. A foto do ciclo (quem foi cobrado, "
                "quem quitou) é gravada automaticamente quando você iniciar o ciclo seguinte.")
    else:
        st.info("Este ciclo não tem foto (foi encerrado antes do histórico existir). Os envios registrados aparecem abaixo.")

    env = _envios_ciclo(c, mes)
    st.markdown(f"**Envios registrados em {repo.nome_mes(mes)}** — {len(env)}")
    if env.empty:
        st.caption("Nenhum envio registrado neste ciclo.")
        return
    st.dataframe(formatada(pd.DataFrame({
        "Quando": env["EnviadoEm"], "Cliente": env["NomeCliente"], "Mensagem": env["MensagemNome"],
        "Valor": env["ValorNoEnvio"].astype(float)}), dinheiro=["Valor"], data_hora=["Quando"]),
        hide_index=True, use_container_width=True)
    with st.expander("Ver os textos enviados"):
        for _, e in env.iterrows():
            st.markdown(f"**{e['NomeCliente']}** · {e['MensagemNome']} · {fmt_dt(e['EnviadoEm'])}")
            st.code(e["TextoEnviado"], language=None)


# ---------------------------------------------------------------- principal

ABAS = {
    "Fila de cobrança": aba_fila,
    "Notas fiscais": lambda c, ciclo: aba_notas_fiscais(c),
    "Conciliação": lambda c, ciclo: aba_conciliacao(c),
    "Contatos": lambda c, ciclo: aba_contatos(c),
    "Outras mensagens": aba_outras_mensagens,
    "Mensagens": aba_mensagens,
    "Histórico": aba_historico,
}


def main():
    c = cliente()
    ciclo = max(_ciclos(c)) if _ciclos(c) else None

    aviso = st.session_state.pop("aviso", None)
    st.title("💬 Cobrança FisioVet")
    if aviso:
        st.success(aviso)

    barra_lateral(c, ciclo)
    # Abas escolhidas NO SERVIDOR (e nao st.tabs): o st.tabs monta as 6 abas a cada interacao (cada campo
    # preenchido refazia as consultas de todas) e volta para a primeira quando algo acima dele muda. Aqui so a
    # aba escolhida roda, a escolha fica guardada e da para saber quando se ENTRA numa aba.
    aba = st.radio("Aba", list(ABAS), horizontal=True, key="aba", label_visibility="collapsed")
    if aba == "Conciliação" and st.session_state.get("aba_anterior") != "Conciliação":
        limpar_conciliacao()   # entrou na Conciliacao: formulario em branco
    st.session_state["aba_anterior"] = aba
    ABAS[aba](c, ciclo)


if __name__ == "__main__":   # o Streamlit roda o arquivo como __main__; os testes importam sem montar a tela
    main()
