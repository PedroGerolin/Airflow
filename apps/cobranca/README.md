# App de cobrança (Streamlit)

Fila de cobrança mensal + cadastro de contatos, sobre tabelas do BigQuery (`FisioVet_App`, escritas pelo
app) e as views do dbt (`cobranca_pendencias`, `cobranca_sessoes`). Desenho e regras de negócio: `ROADMAP.md`
nas anotações do usuário (fora do repo). **Nenhum dado de cliente fica neste repositório**, só código.

## Rodar
```bash
cd apps/cobranca
docker compose up -d --build      # http://localhost:8501  (só neste computador: 127.0.0.1)
docker compose logs -f cobranca   # ver erros
docker compose down
```
Pré-requisito: a chave `credential/cobranca-app.json` (gerada em `gcp_setup/README.md`, seção 4).

## Testes
```bash
docker compose run --rm cobranca python tests/test_repo.py   # camada de dados (BigQuery real, dados de mentira)
docker compose run --rm cobranca python tests/test_app.py    # tela sem navegador (AppTest)
```
```bash
docker compose run --rm cobranca python tests/test_nfse.py   # NFS-e: offline (cert de mentira) + 1 nota na produção restrita
docker compose run --rm cobranca python tests/test_danfse.py # DANFSe: offline, nota fictícia
```
Os testes de integração criam dados de mentira (cliente `-1`, mês `1999-01`) e apagam no fim; os que
precisam de um ciclo real só rodam se ainda **não** houver ciclo iniciado.

## Estrutura
- `repo.py`: toda a conversa com o BigQuery (queries parametrizadas; só DML, nunca streaming insert).
- `app.py`: só a tela. Abas **Fila de cobrança** (ações em massa, envio), **Notas fiscais** (uma linha por
  pagamento que pediu NF; marcar emitida), **Conciliação** (dinheiro recebido no extrato/cartão × Simples Vet, sem
  vínculo a venda específica: "já dei baixa?" e a NF deste pagamento), **Contatos** (edição em tabela, NF padrão),
  **Mensagens** (modelos + prévia) e **Histórico** (foto de cada ciclo encerrado + envios). Ao iniciar o ciclo
  seguinte o app grava a foto do anterior em `ciclos_historico`.
- **Abas escolhidas no servidor** (`st.radio` horizontal, chave `aba`), não `st.tabs`: o `st.tabs` montava as 6 abas
  a cada interação e voltava para a primeira. Só a aba escolhida roda; entrar na Conciliação limpa o formulário.
  Nos testes, trocar de aba com `at.session_state["aba"] = "..."` (o AppTest 1.40 não opera `st.segmented_control`).
- **Formulário da Conciliação em `st.form`**: os campos não recarregam a tela a cada mudança. Só o **Cliente** fica
  fora do formulário, porque escolher o cliente traz a NF padrão dele para o campo "NF deste pagamento".
  Depois de registrar (e ao entrar na aba) o formulário volta em branco trocando a **versão da chave** dos campos
  (`cc_versao`): apagar a chave do `st.session_state` não basta, o navegador continua mostrando o valor antigo.
- **Excluir pagamento** (registro duplicado/engano): selecionar as linhas → "🗑️ Excluir" → "Confirmar exclusão".
  Apaga a linha de vez (com a NF dela); só volta por time travel do BigQuery (7 dias) ou pelo backup diário.
- **NF por pagamento** (desde 04/11/2026): `contatos.NotaFiscal` é só a **NF padrão** (pré-preenche); quem decide é
  `conciliacao_pagamentos.NotaFiscal`/`NFEmitidaEm`. Quem não pagou não gera NF.
- **Emissão de NFS-e** (`nfse.py`, desde 06/12/2026): na aba Notas fiscais, selecionar → "🧾 Emitir NFS-e" → confirmar.
  Monta a DPS, valida no XSD oficial (`nfse_xsd/`), assina com o e-CNPJ A1 e envia à API do Emissor Nacional (mTLS).
  Cada tentativa vai para `nfse_emissoes` antes do envio (número da DPS nunca repete; resposta perdida → "Verificar").
  **Padrão: ambiente de TESTE** (`NFSE_AMBIENTE=restrita`, sem valor fiscal); nota real só com `NFSE_AMBIENTE=producao`.
  Pré-requisitos em `credential/` e variáveis: `gcp_setup/README.md`, seção 7.
  **Subir/recriar o app com `scripts/subir_cobranca.ps1`**, que lê as variáveis do registro do Windows.
- **DANFSe** (`danfse.py`, desde 07/12/2026): PDF gerado pelo próprio app a partir do XML, no modelo da NT 008/2026
  (a API de PDF do governo foi suspensa). Selecionar notas emitidas → "📄 Baixar DANFSe" (PDF ou ZIP). Em produção,
  o PDF também é gravado sozinho na pasta de `NFSE_PASTA_DANFSE` como `Cliente_Paciente_AAAAMMDD.pdf` (nunca sobrescreve).
- **NF em nome de outra pessoa/empresa** (CPF ou CNPJ, desde 07/12/2026): no registro do pagamento (Conciliação, "NF em nome
  de outra pessoa") ou depois, em Notas fiscais → "✏️ Trocar tomador". Pode virar o **tomador padrão** do cliente. Só NF
  ainda não emitida; CPF aparece mascarado.
- Versão do Streamlit **fixada** em `requirements.txt` (a API de tabelas com seleção muda entre versões).

## Fluxo de envio (WhatsApp Web por link, custo zero)
1. Na **Fila**, selecione clientes → escolha a mensagem (sugerida: a inicial para quem ainda não foi cobrado) → **Preparar**.
2. O painel mostra, por cliente, o texto pronto e **Abrir WhatsApp Web** (`web.whatsapp.com/send`, abre no navegador com a conta logada); envie lá e volte para **Marcar como enviado** (só esse botão
   registra em `envios`; **Desfazer** corrige um engano).
3. Cliente em "não cobrar" ou incobrável fica de fora; sem telefone válido não dá para marcar. Filtro **Cobrados há ≥ N dias** para os lembretes.
Marcadores: `{nome_contato} {nome_cliente} {animais} {do_pet} {o_pet} {mes} {lista_sessoes} {total}`. Modelos editáveis na aba **Mensagens** (com prévia).

## Outras mensagens (não é cobrança)
Mensagem do tipo **Outra** (aba Mensagens), ex.: pedido de autorização de imagem. Não aparece na Fila: o envio lá contaria
como cobrança. Aba **Outras mensagens**: qualquer cliente com pet vivo, devendo ou não; filtros (último atendimento, Ranking
ABC, já autorizou, já recebeu) → selecionar → Preparar → mesmo painel. Envios em `envios_avulsos`.
