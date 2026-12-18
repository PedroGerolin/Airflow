# Airflow — pipelines FisioVet e WeatherAPI

Projeto Airflow (CeleryExecutor, `apache/airflow:2.10.3-python3.12`) que roda dois pipelines
independentes na mesma instância: **FisioVet** (CSVs exportados **à mão** no Simples Vet; o scraping via Selenium
foi removido em 27/11/2026) e **WeatherAPI** (consumo de API pública). Ambos seguem o padrão
CSV/API → CSV local → GCS → dbt → warehouse.
FisioVet materializa em **BigQuery e Snowflake em paralelo, a cada execução** (não é mais um
target alternativo — os dois bancos ficam sempre espelhados). WeatherAPI usa só BigQuery.

## Combinados com o usuário (obrigatórios em toda sessão)

O usuário está usando este projeto **pra aprender** (Snowflake, dbt, GCP, Docker, etc.) e pode ter
que refazer a infraestrutura em outra conta (o Snowflake é trial). Portanto:

1. **Explicar de forma didática, na resposta, tudo que for feito** — em qualquer lugar (Snowflake,
   GCP, Docker, Windows, Git…): o que foi feito, **quais comandos** foram executados, **por quê** e o
   **conceito** por trás. Não basta resumir o resultado.
2. **Registrar toda mudança de infra de forma reproduzível**: SQL do Snowflake em
   `dags/FisioVet/.dbt/snowflake_setup/` (script numerado), comandos do GCP em
   `gcp_setup/README.md`, automação em `scripts/`. Nunca só "executar e esquecer".
3. **As anotações de estudo do usuário ficam FORA do repositório**, na pasta do OneDrive dele
   `%USERPROFILE%\OneDrive\Estudos\Airflow_FisioVet\` (antes era `docs/`, que continua no
   `.gitignore` como rede de segurança — **nunca** criar/commitar anotações dentro do repo).
   **Atualizar `DIARIO_DE_BORDO.md` lá** ao fim de cada sessão (modelo no fim do arquivo) e,
   se surgir conceito novo, o guia correspondente em `guias/`. Índice e combinados em
   `README.md`; pendências em `ROADMAP.md`; refazer o Snowflake do zero em
   `RECRIAR_SNOWFLAKE.md` (manter atualizado se os scripts mudarem).
4. **Rodar sempre pelo caminho real e checar paridade** BigQuery × Snowflake (`COUNT(*)`,
   `MIN/MAX(date)` **e `SUM()` de valores**, inclusive depois de um run **incremental**), não só
   "terminou sem erro" nem só `MAX(date)` — dois bugs de 20/09/2026 passaram por esse critério fraco.

## Estrutura do repositório

```
dags/
  FisioVet/
    fisiovet_dag.py       # DAG principal (produção) — TaskFlow API
    fisiovet_test.py      # skeleton para testar o `dbt run` isolado
    .dbt/                 # projeto dbt do FisioVet — profile único 'fiosiovet' com dois
                           # targets (prod_bigquery, dev_snowflake)
    .dbt/snowflake_setup/ # scripts DDL versionados p/ recriar a infra Snowflake do zero
  WeatherAPI/
    weather_dag.py         # DAG principal — estilo `with DAG()` clássico + alguns @task
    .dbt/                  # projeto dbt do WeatherAPI (profile: bigquery apenas)
plugins/
  common/     # código reaproveitável entre pipelines: transfer.py, converter.py,
              # exporter.py, file_transformer.py
  fisiovet/   # código específico do FisioVet: arquivos_manuais.py (confere os CSVs exportados à mão)
  weather/    # código específico do WeatherAPI: weather_hook.py, weather_operator.py
apps/
  cobranca/   # app Streamlit de cobrança (compose próprio, porta 8501 só em localhost) — ver seção Cobrança
              # (nfse.py + nfse_xsd/: emissão de NFS-e pela API do Emissor Nacional)
config/requirements.txt   # dependências pip (UTF-8 desde 18/12/2026; era UTF-16 e o Dependabot não o lia)
credential/                # segredos em arquivo (gitignored): service account GCP, API key
files/                     # landing zone local de CSV/ORC (gitignored)
dev/                       # scripts soltos de teste/scratch, não usados por nenhuma DAG (gitignored)
```

Airflow adiciona `plugins/` ao `sys.path`, então os subpacotes são importados como
`from common.transfer import TransferFile`, `from fisiovet.arquivos_manuais import ...`,
`from weather.weather_hook import ...` — não usar caminho relativo a `plugins/`.

## Fluxo FisioVet (`fisiovet_dag.py`)

1. `verificar_arquivos` — **não há mais download automático** (desde 27/11/2026). O Simples Vet passou a exigir
   captcha da Cloudflare no login (10/11/2026; no fim, em todas as tentativas) e vai exigir MFA. **Não reintroduzir
   robô nem tentar burlar o captcha.** O usuário exporta os CSVs no navegador e o atalho "Atualizar dados agora"
   (ver abaixo) os põe em `files/FisioVet/`. A task usa `arquivo_manual()` (`plugins/fisiovet/arquivos_manuais.py`):
   - **`Vendas.csv` é obrigatório** (falta = `FileNotFoundError` com instrução).
   - **`clientes.csv` é opcional.** Sem ele, o `clients_animals_full.csv` que já está no GCS continua valendo;
     transformação e envio pulam arquivo ausente.
   - Arquivo com mais de 24 h é recusado.
   - O `Vendas.csv` precisa cobrir a janela inteira (dia 1 de 4 meses atrás → hoje). O atalho confere a 1ª data e
     avisa. Em 11/11/2026, uma exportação a partir de 01/10 deixou de fora a baixa de uma venda de 24/09, e a cliente
     continuou na fila.
   - A Airflow Connection `fisioVet` (login do Simples Vet) não tem mais uso.
   - Chromium e `selenium` saíram da imagem: de 3,6 para 2,68 GB.
2. `file_transformation` — `FileTransformer` normaliza encoding/cabeçalho e separa por data.
3. `file_transfer` — `TransferFile` sobe os CSVs para o bucket GCS `gerolin_etl`.
4. `dbt_run_bigquery` e `dbt_run_snowflake` (dois `BashOperator`, **em paralelo** — ambos saem
   de `file_transfer` e convergem em `end_task`) — materializam camadas `native` (clients,
   animals, sales, debts) e `analytics` (faturamento por cliente/funcionário, resultado
   operacional) em cada warehouse. Por serem independentes (os dois leem do mesmo GCS, não um
   do outro), uma falha num não impede a tentativa no outro.
5. `dbt test` / `dbt source freshness` / `dbt docs generate` estão comentados no código —
   não rodam em produção hoje.

### dbt multi-warehouse (BigQuery + Snowflake)

`profiles.yml` tem **um profile só** (`fiosiovet`, batendo com `profile:` do `dbt_project.yml`)
com dois outputs: `prod_bigquery` (default) e `dev_snowflake`. A DAG passa `--target` explícito
em cada task. Os modelos usam `{% if target.name == 'prod_bigquery' %} ... {% else %} ... {% endif %}`
para alternar sintaxe (`FORMAT_DATE` vs `TO_CHAR`, `FLOAT64` vs `FLOAT`, `SAFE_CAST(...FORMAT...)`
vs `TRY_TO_DATE`/`TO_DATE`).

**As tabelas externas de BigQuery e Snowflake sobre os mesmos CSVs do GCS não são
estruturalmente idênticas em tipagem** — isso já causou bugs reais (setembro/2026):
- BigQuery tipa alguns campos como numérico direto na definição da external table
  (`sales.Venda/Codigo`, `debts.Valor/Desconto/Multa/Juros/Valorpago`); ao recriar o
  equivalente no Snowflake (`dags/FisioVet/.dbt/snowflake_setup/04_external_tables.sql`),
  replicamos essa tipagem — **exceto** `sales.Numero`, que o BigQuery declara `INTEGER` mas
  contém valores como `"SN"` (sem número); mantido `VARCHAR` no Snowflake (não é usado em
  nenhum model dbt de qualquer forma).
- BigQuery converte string vazia em `NULL` automaticamente ao carregar CSV num campo
  numérico; Snowflake **não** — dá erro (`Failed to cast variant value "" to REAL`). Por isso
  os campos numéricos da external table do Snowflake usam `NULLIF(value:cN,'')` antes do cast,
  direto na definição da tabela (não é workaround no dbt).
- **As external tables do Snowflake precisam de `REFRESH` pra enxergar arquivos novos**
  (`AUTO_REFRESH = false`; o BigQuery lista o bucket a cada consulta). Os hooks `on-run-start`
  do `dbt_project.yml` fazem isso só em `target.type == 'snowflake'`. Sem eles o Snowflake ficou
  2 dias atrasado sem erro (achado em 19/09/2026). Pra conferir paridade: comparar `COUNT(*)`,
  `MIN/MAX(date)` e `SUM(Liquido)` de `sales` nos dois bancos, não só o status do run.
  (Consulta no Snowflake sem MCP: `dbt show --inline "SELECT ... {{ ref('sales') }}" --target dev_snowflake` no container.)
- Se algum dia recriar essas external tables do zero, siga a ordem numerada em
  `dags/FisioVet/.dbt/snowflake_setup/README.md` — inclui o passo manual de conceder acesso
  GCS à service account que o Snowflake gera (muda a cada conta/trial).

- **`CAST(... AS NUMERIC)` no Snowflake é `NUMBER(38,0)` — arredonda os centavos** (no BigQuery guarda
  9 casas). `sales.sql` usa `{{ money }}` = `NUMERIC(18,2)` no Snowflake (achado e corrigido em 20/09/2026,
  ao comparar somas; contagens batiam, valores não). Ao tipar dinheiro em model novo, usar o mesmo padrão.

- **`incremental_strategy='insert_overwrite'` não é por partição no Snowflake**: o `dbt-snowflake` a converte em
  `INSERT OVERWRITE INTO`, que **esvazia a tabela inteira**. Como `sales` só relê 120 dias, cada execução
  incremental deixava o Snowflake só com esse período (achado em 20/09/2026; nenhum check de `MAX(date)` pega
  isso). `sales.sql` agora usa `delete+insert` com `unique_key='date'` no Snowflake (equivale a trocar as
  partições do lote) e mantém `insert_overwrite` no BigQuery. **Depois de qualquer run incremental, conferir
  `COUNT(*)` e `SUM()`, não só `MAX(date)`.**

### Janela da exportação de vendas e recarga completa

O `Vendas.csv` exportado à mão deve ir **do dia 1 de 4 meses atrás até hoje** (`MESES_JANELA_VENDAS = 4` em
`arquivos_manuais.py` e `$MesesJanela` no atalho, ≥ 120 dias em qualquer dia do ano; era só 1 mês até 21/09/2026), e cada partição
`FisioVet/sales/date=AAAA-MM-DD/` só é regravada enquanto está nessa janela — depois vira uma
**fotografia congelada**. Baixas dadas depois (cliente que paga a cobrança de julho só em setembro)
não chegam ao warehouse; em 20/09/2026 isso fazia Julho/2026 aparecer com 55 clientes/R$ 42,9 mil
"em aberto" que já estavam pagos. O `dbt` (`sales` incremental) reprocessa 120 dias, mas isso é sobre o
que já está no bucket, não sobre o que a exportação baixa. Em 21/09/2026 a janela foi ampliada para 4 meses
porque a fila de cobrança carrega dívidas antigas: uma baixa fora da janela faria cobrar quem já pagou.
Pagamento de sessão com mais de 4 meses ainda exige recarga completa.

**Recarga completa** (feita em 20/09/2026 pelo robô, 01/08/2023 → hoje, 965 partições, ~17 min):
1. Backup opcional: `gcloud storage cp -r gs://gerolin_etl/FisioVet/sales gs://gerolin_etl/_backup/FisioVet_sales_<data>/`
2. Exportar no Simples Vet as vendas de **01/08/2023 até hoje** e rodar o atalho "Atualizar dados agora". A
   checagem de período do atalho só reclama de início *tardio*.
3. `docker compose up -d` e `dbt run --full-refresh` nos **dois** targets (`docker compose exec -T airflow-webserver dbt run
   --full-refresh --target ...`), depois `docker compose down`. Sem isso o `sales` incremental não relê partições antigas
   (o `REFRESH` do Snowflake, no `on-run-start`, já enxerga arquivos regravados: validado).
4. Conferir paridade: linhas, `SUM(Liquido)`, valor em aberto e `MAX(date)` iguais nos dois bancos.

**Pendência (baixa prioridade)**: a deduplicação de `sales` (`QUALIFY ROW_NUMBER() ... ORDER BY Venda`) é
não determinística e descarta 68 das 12.190 linhas do arquivo (62 grupos idênticos + 1 com valores
diferentes, ~R$ 170); nenhuma das descartadas está em aberto (não afeta cobrança), mas gera ~R$ 11 de
diferença na soma histórica entre BigQuery e Snowflake. Revisar chave/critério de desempate.

**Gap conhecido**: `fisioVetDownloader.enter_debts_page()` existe mas nenhuma task chama —
o arquivo `contas-a-pagar.csv` que a DAG transforma/transfere precisa ser obtido manualmente.

## Fluxo WeatherAPI (`weather_dag.py`)

`WeatherOperator` busca dados de clima (São Paulo, Calgary, Assis) via `WeatherHook`
(subclasse de `HttpHook`, conexão `weather_api`) → `Converter` converte CSV→ORC →
`TransferFile` sobe pro GCS → dbt cria tabela externa sobre o ORC e agrega em
`weather_summary` → `Exporter` reexporta o resultado do BigQuery pra GCS em parquet.
Schedule semanal (`0 0 * * 1`) com `catchup=True`.

## Cobrança por WhatsApp (em construção desde 21/09/2026)

App de cobrança (Streamlit, `apps/cobranca/`, **v1 no ar** em `http://localhost:8501`) sobre tabelas no **BigQuery** (dataset `FisioVet_App`,
escrito só pelo app; o dbt não escreve lá): `contatos`, `ciclos`, `mensagens`, `envios`,
`configuracoes` — DDL e seeds em `gcp_setup/sql/`, SA `cobranca-app` e IAM em `gcp_setup/README.md`
(seção 4). O desenho completo e as regras de negócio estão nas anotações do usuário (`ROADMAP.md`,
seção "Cobrança por WhatsApp"). **Dados de clientes (telefones, nomes, valores) nunca entram no repo**;
só SQL/código.

O dbt tem `models/cobranca/`: `cobranca_sessoes` (sessões `Aberto`/`Baixa parcial` até o corte do
ciclo atual = mês do último `ciclos.MesReferencia`; sem ciclo iniciado a view fica vazia) e
`cobranca_pendencias` (fila: uma linha por cliente, `EstadoFila` derivado). São **views só do BigQuery**
(`enabled=(target.type == 'bigquery')` no `config`): as tabelas do app não existem no Snowflake, então
esses modelos ficam de fora do `dbt_run_snowflake` — exceção consciente à regra de paridade.
Rodar o dbt local no BigQuery sem o container: perfil temporário com `keyfile` no caminho do Windows +
`--target-path`/`--log-path` fora do projeto (senão o cache `target/` quebra o container).
Validar mudanças de estado (ciclo, envio, "não cobrar") dentro de `BEGIN TRANSACTION ... ROLLBACK` para não
sujar as tabelas do usuário.

**App (`apps/cobranca/`)**: `repo.py` (toda a conversa com o BigQuery: queries parametrizadas, só DML — **nunca
`insert_rows_json`**, o streaming buffer bloqueia UPDATE/DELETE por ~90 min) e `app.py` (só a tela; abas
abaixo). Compose próprio (como o Metabase), porta publicada só em `127.0.0.1`, chave `credential/cobranca-app.json`
montada só-leitura, `restart: unless-stopped`. Subir: `cd apps/cobranca && docker compose up -d --build`. Testes:
`docker compose run --rm cobranca python tests/test_repo.py` e `.../test_app.py` (AppTest; mexem só em dado de
mentira, limpam no `finally` e pulam se já existir ciclo real). Versão do Streamlit fixada em `requirements.txt`.
Abas: **Fila** (ações em massa, envio), **Notas fiscais**, **Conciliação**, **Contatos** (edição em tabela, com animais e NF padrão),
**Outras mensagens** (envio do que não é cobrança, para qualquer cliente; ver abaixo), **Mensagens** (modelos editáveis + prévia), **Histórico**. **As abas são um `st.radio` horizontal (chave `aba`), não `st.tabs`** (04/11/2026):
o `st.tabs` executava as 6 abas a cada interação (lento: cada campo refazia as consultas de todas) e voltava para a primeira quando algo
acima mudava. Só a aba escolhida roda, e entrar na Conciliação ou registrar um pagamento limpa o formulário: `limpar_conciliacao`
incrementa `cc_versao`, que vai no fim da chave de cada campo (`cc("cc_valor")` → `cc_valor_v3`). **Apagar a chave do `session_state`
não limpa o campo na tela** (o navegador mantém e reenvia o valor antigo; em 05/11/2026 isso gerou um pagamento duplicado) — chave
nova = widget novo. Nos testes, `_cc(at, "cc_valor")` dá a chave atual. Nos testes: `at.session_state["aba"] = "..."`; o AppTest 1.40 **não opera `st.segmented_control`**
(trata o valor como lista e quebra a string letra por letra) — por isso não é segmented_control.
**Envio (v2, no ar desde 21/09/2026)**: selecionar clientes na fila → escolher a mensagem → "Preparar" → painel com o texto, o link do **WhatsApp Web** (`web.whatsapp.com/send?phone=…&text=…`; o `wa.me` tentava abrir o app de computador antes e o usuário usa a conta Business no navegador) e
"Marcar como enviado" (**só esse botão grava em `envios`**; abrir o link não grava). "Desfazer" apaga o último envio do cliente no ciclo —
única exceção a "envios só recebe inserção". Marcadores: `{nome_contato} {nome_cliente} {animais} {do_pet} {o_pet} {mes} {lista_sessoes} {total}`
(`{do_pet}` = "do Thor e da Mel", `{o_pet}` = "o Thor e a Mel", pelo `animals.Sexo`; sem sexo: "de Rex"/"Rex") (**sem `{pix}`**:
decisão do usuário, ele manda a chave pelo WhatsApp; `configuracoes` existe e está sem uso). URL do link acima de ~1800 caracteres vai sem
texto (o app mostra o texto para copiar). Testes de gravação usam cliente `-1`, mês `1999-01` e uma cópia descartável de `mensagens`.
**Mensagens que não são cobrança** (07/12/2026, `gcp_setup/sql/13_outras_mensagens.sql`): `mensagens.Tipo` = `COBRANCA` (NULL) ou `OUTRA`.
**Nunca mandar mensagem que não é cobrança pela Fila**: a view `cobranca_pendencias` conta QUALQUER envio do ciclo como cobrança (o cliente
vira `COBRADO`) e ele entra na foto do ciclo. As do tipo `OUTRA` não aparecem na Fila; saem pela aba **Outras mensagens**: todo cliente do
cadastro com pet **vivo** (devendo ou não, menos incobráveis), filtros último atendimento (padrão 6 meses), Ranking ABC, "ainda não autorizou
imagem" (tag) e "ainda não recebeu esta mensagem"; mesmo painel de envio. Envios vão para `envios_avulsos` (nunca `envios`; "Desfazer" apaga o
último). Nelas `{animais}`/`{do_pet}` = todos os pets vivos (falecidos nunca entram); `{mes}`/`{lista_sessoes}`/`{total}` não existem.
**Conciliação de pagamentos** (`conciliacao_pagamentos`, aba "Conciliação", desde 05/10/2026): substitui a
planilha onde o usuário batia o extrato bancário e os comprovantes de cartão repassados na clínica contra o
Simples Vet. **Sem vínculo a venda específica** — um pagamento pode cobrir várias sessões/animais; controla
`BaixaConfirmadaEm` (NULL = pendente) e a NF do pagamento (abaixo). `repo.clientes_com_animais()` alimenta a busca
manual do cliente (nome do extrato quase nunca bate com o cadastro — às vezes é outra pessoa pagando; buscar pelo
nome do animal ajuda) e traz a NF padrão + `TemContato`. Entrada 100% manual por decisão do usuário (sem importar
CSV do banco por enquanto). Formulário em `st.form` (sem rerun por campo); só o **Cliente** fica fora, para trazer a
NF padrão dele. PIX é a forma padrão (`repo.FORMA_PADRAO`); o valor começa em branco. **Excluir** (desde 05/11/2026):
selecionar linhas → "🗑️ Excluir" → confirmar (dois passos; `repo.excluir_pagamento`, `DELETE` da linha, NF junto). Recuperação só
por time travel (7 dias) ou backup diário.
**Nota fiscal é POR PAGAMENTO desde 04/11/2026** (`gcp_setup/sql/09_nf_por_pagamento.sql`): `conciliacao_pagamentos.NotaFiscal`
(`COM_CPF`/`SEM_CPF`/NULL) + `NFEmitidaEm` (NULL = pendente). Quem não pagou não gera NF; quem só às vezes pede NF é marcado
só naquele pagamento. `contatos.NotaFiscal` virou só a **NF padrão** (pré-preenche o campo; caixa "Usar como NF padrão deste
cliente" grava de volta e cria o contato se faltar). `contatos.NFEmitidaNoCiclo` está **descontinuada** (não apagada: fotos
antigas). Aba **Notas fiscais** = uma linha por pagamento com NF (`repo.notas_fiscais()`, direto nas tabelas do app, `TemCPF`
só sim/não — o CPF nunca sai), filtros "Só pendentes" e mês, `repo.marcar_nf_emitida`. Na Conciliação, "Aplicar NF" muda a
NF de pagamentos já registrados (`repo.definir_nf_pagamento`; tirar a NF apaga a marca de emitida). A view
`cobranca_notas_fiscais` (modelo antigo, por cliente e mês-calendário do ciclo) foi **apagada** do dbt e do BigQuery;
`cobranca_pendencias` perdeu `NFStatus` (manteve `NotaFiscal` = padrão e `TemCPF`, para o aviso da Fila). A NF saiu da Fila.
Nada foi migrado: os 30 pagamentos de 03–04/11/2026 ficaram sem NF e as 13 NFs pendentes de outubro (modelo antigo) foram
abandonadas; o usuário marca à mão na tela nova.
**Emissão de NFS-e pela API (desde 06/12/2026, `apps/cobranca/nfse.py`)**: aba Notas fiscais → selecionar → "🧾 Emitir NFS-e"
→ confirmar. O app monta a DPS, valida no XSD oficial (`nfse_xsd/<ambiente>/`), assina (XML-DSig RSA-SHA256, C14N) com o e-CNPJ A1
e envia gzip+base64 em `POST {sefin}/SefinNacional/nfse` com mTLS (o mesmo certificado autentica a conexão). Cada tentativa fica em
`FisioVet_App.nfse_emissoes` (DDL `gcp_setup/sql/10_nfse_emissoes.sql`), gravada `PENDENTE` **antes** de enviar: número da DPS =
maior usado + 1 (nunca repete, inclusive rejeitados); resposta perdida → `INCERTA` → `GET /dps/{IdDPS}` decide ("Verificar
pendentes"). Nunca emite 2× o mesmo pagamento no mesmo ambiente. Segredos em `credential/` (`nfse_certificado.pfx`,
`nfse_prestador.json` com CNPJ/IM/códigos) + variável `NFSE_PFX_PASSWORD`; ver `gcp_setup/README.md` seção 7.
- **`NFSE_AMBIENTE` padrão = `restrita`** (produção restrita do governo, sem valor fiscal; não marca `NFEmitidaEm`). Nota real só
  com `NFSE_AMBIENTE=producao` como variável do Windows + `docker compose up -d`. Os testes online (`tests/test_nfse.py`) só rodam
  em `restrita`.
- **Os dois ambientes têm leiautes diferentes** (06/12/2026): produção = v1.01 original (igual às notas do Emissor Web);
  restrita = v1.01 da reforma tributária (`finNFSe`, `indDest`, `cNBS` antes de `xDescServ`) e recusa a `IM` (E0120). Quando a
  produção migrar, a emissão falha com E1235: `NFSE_LEIAUTE_PRODUCAO=rtc` + copiar o XSD novo para `nfse_xsd/producao/`.
- `nfse_xsd/producao/tiposSimples_v1.01.xsd` tem **um ajuste local** (série: o governo escreveu `^…$`, que em XSD é literal).
- A DPS de produção do app foi conferida campo a campo contra 2 notas reais do site: idêntica (fora `dhEmi`/`verAplic`).
- Código de serviço `080201`/`003` ("instrução/treinamento") **confirmado pelo usuário em 06/12/2026**: é esse mesmo.
- **EM PRODUÇÃO desde 07/12/2026**: testes na restrita ok (sem CPF e com CPF), depois `NFSE_AMBIENTE=producao` gravado como
  variável do Windows e container recriado. **1ª nota real: NFS-e nº 51** (série 1, DPS 1, `cStat 100`), marcada emitida sozinha.
  Com a produção ligada, o teste online de `tests/test_nfse.py` é pulado (só roda em restrita). Voltar ao teste: apagar a
  variável (`SetEnvironmentVariable("NFSE_AMBIENTE", $null, "User")`) e `docker compose up -d`.
- **Subir/recriar o app SEMPRE com `scripts/subir_cobranca.ps1`** (`-Build` reconstrói): ele lê `NFSE_AMBIENTE` e
  `NFSE_PFX_PASSWORD` do registro. `docker compose up -d` num terminal aberto antes das variáveis existirem sobe sem
  elas e **volta para o modo teste** (aconteceu em 07/12/2026).
- **DANFSe (PDF) gerado pelo app** (`danfse.py`, desde 07/12/2026): a API do governo (`adn.nfse.gov.br/danfse`) foi
  **suspensa em 03/08/2026 pela NT SE/CGNFS-e 008/2026 v1.02** (responde 503); desde então o emissor gera o PDF a partir
  do XML, no modelo do Anexo I da NT. Aba Notas fiscais → selecionar notas emitidas pelo app → "📄 Baixar DANFSe" (1 = PDF,
  várias = ZIP). Só imprime o que está no XML (`nfse_emissoes.XmlNFSe`); notas emitidas pelo site não têm XML no app.
  Desvios conscientes: Helvetica no lugar de Arial/MS Sans Serif, sem canhoto (opcional), sem marca d'água CANCELADA (o app
  não cancela). Logo oficial em `danfse_logo.png`. Desde 18/12/2026: Streamlit 1.68.0, reportlab 5.1.3 e `pillow>=13,<14`
  fixado no `requirements.txt` (o Streamlit 1.40.2 prendia o pillow abaixo do 12, com ~40 falhas conhecidas). Testes: `tests/test_danfse.py` (offline, nota fictícia; `gerar(..., comprimir=False)` deixa o texto
  legível nos bytes).
- **DANFSe salvo direto na pasta do usuário** (07/12/2026): ao emitir em **produção**, o app grava o PDF na pasta da
  variável do Windows `NFSE_PASTA_DANFSE` (montada em `/danfse`, leitura e escrita; o caminho não fica no repo público)
  com o padrão que o usuário já usava: `Cliente_Paciente_AAAAMMDD.pdf` (primeiro nome do tutor e do animal, sem acento,
  Capitalizado, vários animais com hífen, data de emissão). **Nunca sobrescreve** (`_2`, `_3`...).
  `nfse_emissoes.DanfseArquivo` (`gcp_setup/sql/11_danfse_arquivo.sql`) lembra o que já foi salvo. Botão "💾 Salvar DANFSe na
  pasta" para notas já emitidas. Nota de teste nunca vai para a pasta. Falha ao salvar não desfaz a emissão (vira aviso).
- **NF em nome de outra pessoa/empresa** (07/12/2026, `gcp_setup/sql/12_tomador_alternativo.sql`): quando a nota sai no
  CPF/CNPJ de quem pagou e não do tutor. `conciliacao_pagamentos.TomadorDoc`/`TomadorNome` vale na emissão (NULL = cadastro);
  `contatos.TomadorPadraoDoc`/`Nome` é o **tomador padrão** (pré-preenche, como a NF padrão; copiado no próprio `INSERT`, o
  documento não passa pelo app). Na tela: expander no formulário da Conciliação e "✏️ Trocar tomador" na aba Notas fiscais
  (só NF não emitida; "Voltar ao nome/CPF do cadastro" desfaz). CPF **e CNPJ**, com dígito verificador
  (`nfse.documento_valido`); na tela o CPF aparece mascarado no SQL (`***.982.247-**`), o CNPJ inteiro. Não se corrige no
  Simples Vet (o cadastro é do tutor). O nome do DANFSe na pasta continua sendo o do **tutor** do cadastro.
**Backup das tabelas do app**: tarefa `backup_tabelas_do_app` da DAG (ramo paralelo) exporta `FisioVet_App` em Parquet para
`gs://gerolin_etl/_backup/FisioVet_App/AAAA-MM-DD/` a cada execução (retenção 90 dias por regra de ciclo de vida; restauração testada —
ver `gcp_setup/README.md`, seção 5). Essas tabelas são o trabalho do usuário e não são refeitas pelo pipeline. A lista é fixa
(`backup.TABELAS`): **tabela nova do app precisa entrar nela** — `conciliacao_pagamentos` ficou de fora de 05/10 a 04/11/2026.
**Excluir venda no sistema não a apaga sozinha do warehouse**: (1) o dia sem nenhuma outra venda deixa o arquivo do GCS/partição antigos;
(2) `faturamento_*` incrementais fazem upsert e NÃO apagam chave que deixou de existir → rodar `dbt run --full-refresh` nos dois targets;
(3) apagar `envios`/`contatos` do cliente no app. Provar a limpeza procurando nº da venda e código do cliente em GCS, BQ, SF, faturamento e app
(feito em 21/09/2026 com a venda de teste 11441).
**Histórico de ciclos**: `contatos.NaoCobrarNoCiclo` só guarda o último ciclo, então ao **iniciar o ciclo seguinte** o app
grava a "foto" do ciclo anterior em `ciclos_historico` (uma linha por cliente que devia, foi cobrado ou teve pausa: nº de envios, valor
cobrado, quanto ainda devia, marcações; **só inserção**; `NotaFiscal`/`NFEmitida` só têm valor nas fotos de antes de 04/11/2026 — o
histórico de NF agora é a própria `conciliacao_pagamentos`) e marca `ciclos.FechadoEm`. `repo.iniciar_novo_ciclo` fotografa PRIMEIRO e só depois
inicia (se a foto falhar, o ciclo novo não começa). `envios` já guarda tudo dos envios e nunca é limpo. Aba **Histórico** mostra a foto e os
envios de cada ciclo. Nunca chamar `fechar_ciclo` no ciclo real em testes (o "em aberto" vem da view da fila, que só vale para o ciclo mais recente).
**Atributos do cliente (nome, telefone) vêm do cadastro (`clients`), nunca das vendas**: `sales` só reexporta a janela
recente, então as vendas antigas guardam o nome congelado (em 21/09/2026 a fila mostrava em maiúsculas um nome já corrigido
no sistema). `cobranca_pendencias.NomeCliente` usa `clients.Nome` com fallback para o das vendas.
**Status de venda existentes em `sales`**: `Baixado`, `Aberto`, `Baixa parcial`, `Em atendimento` (novo, visto em
21/09/2026: venda do dia ainda aberta no sistema). As views de cobrança olham só `Aberto`/`Baixa parcial`; se um
`Em atendimento` de mês fechado aparecer, ele ficaria fora da fila — vigiar. `faturamento_cliente.ValorEmAberto`
também só soma `Aberto` (ignora `Baixa parcial`; pendente de ajuste).

## Marketing / Instagram (desde 07/12/2026)

O Instagram da clínica (`@mvdeboraturini`) é tocado **fora deste repo** (calendário, textos e artes ficam numa
planilha do Claude); aqui entra só o que depende dos dados. **Autorização de uso de imagem e @ do tutor ficam
em `clients.Tags`** — campo livre do Simples Vet, quase vazio (5 usos em 3.121 clientes), marcado à mão no
sistema e lido daqui:

- `AUTORIZA-IMAGEM` (maiúsculo, sem acento) = o tutor autorizou publicar foto/vídeo do animal dele. Revogou →
  **tirar a tag**.
- `IG:@usuario` = @ do tutor, para marcar nos posts. Sem espaço depois dos dois-pontos.
- Campo multivalorado por vírgula: `AUTORIZA-IMAGEM,IG:@mariasilva`.
- Leitura: `REGEXP_CONTAINS(UPPER(Tags), r'AUTORIZA-IMAGEM')` e
  `REGEXP_EXTRACT(Tags, r'(?i)IG:\s*@?([A-Za-z0-9._]+)')`.
- **Nunca usar `animals.Tags`** para isso: lá já convivem pacote de sessões, condição clínica, alergia, raça,
  convênio e nome de profissional, tudo separado por vírgula — e é informação clínica.
- A tag **não guarda data nem revogação**. A prova do consentimento é a **conversa do WhatsApp exportada**
  (LGPD art. 8º: o ônus de provar é de quem publica; autorização genérica é nula, §4º; revogável a qualquer
  tempo, §5º). A tag é só o filtro de quem pode aparecer.
- Pedido de autorização sai pelo **mesmo número de cobrança**, pelo modelo `Autorização de imagem` (tipo `OUTRA`)
  na aba **Outras mensagens** do app — **nunca pela Fila** (lá o envio contaria como cobrança; ver seção Cobrança).
  Mensagem separada da cobrança (misturado, o "autorizo" fica ambíguo). Usa `{do_pet}` ("do Thor e da Mel").

**Aniversário do pet**: `animals.DataNascimento` (STRING `dd/mm/aaaa`, preenchida em 3.309 de 3.473). Corrigir
**no Simples Vet**, nunca em planilha — só chega ao BigQuery na próxima exportação manual + run da DAG.
Cuidados ao usar: filtrar `animals.VivoMorto = 'Vivo'` (existe `Óbito`) e lembrar que **muita data é estimada**
— concentra no dia 1 (6 em 01/06, 4 em 01/08, 4 em 01/01, 3 em 01/02), então dia 1 não é aniversário confiável
para post individual. Entre os clientes `Situacao = 'ATIVO'` de `contatos` são ~99 pacientes vivos com data, ou
~8 por mês: **aniversário vai a stories no dia, e ao feed só um post mensal agrupando os do mês**.

**Quem priorizar**: `clients.RankingABC` já vem preenchido (47 `A`, 45 `B`, 64 `C`). Os pedidos de autorização
começam pelos `A`, não por todos.

## Convenções e pontos de atenção

- **Estilo de DAG inconsistente**: FisioVet usa TaskFlow API (`@dag`/`@task`/`@task_group`);
  WeatherAPI usa `with DAG()` clássico misturado com `@task`. Ao mexer em uma DAG, manter o
  estilo já usado nela em vez de misturar mais.
- **`TransferFile.transfer_file_gcs()` e `Exporter.export()` chamam `.execute(context=...)`
  diretamente** no operator em vez de retorná-lo como task — bypassa retries/XCom/logging
  nativos do Airflow. Um refactor futuro deveria trocar isso por hooks diretos ou por
  operators de fato encadeados na DAG.
- **Snowflake autentica por chave (key-pair), não por senha** — desde a fase 3 da Snowflake
  (ago–out/2026) login só com senha está sendo bloqueado (o banner da conta avisou 22/09/2026).
  `profiles.yml` usa `private_key_path` (padrão `/opt/airflow/credential/snowflake_rsa_key.p8`,
  gitignorada; sobrescrevível por `SNOWFLAKE_PRIVATE_KEY_PATH` pra rodar `dbt` local no Windows)
  e `private_key_passphrase: {{ env_var('SNOWFLAKE_PRIVATE_KEY_PASSPHRASE') }}`. A passphrase é
  variável de usuário do Windows e o `docker-compose.yaml` a repassa aos containers
  (`SNOWFLAKE_PRIVATE_KEY_PASSPHRASE: ${SNOWFLAKE_PRIVATE_KEY_PASSPHRASE:-}` — sem isso
  `dbt_run_snowflake` falha na DAG; `run_pipeline.ps1` a carrega do registro por segurança).
  Como gerar/registrar chaves: `dags/FisioVet/.dbt/snowflake_setup/README.md`. Conta/usuário/
  warehouse/role no `profiles.yml` não são segredo. Não hardcodar segredos em novos arquivos —
  usar Airflow Connections (como já é feito para `fisioVet` e `weather_api`) ou `env_var()` do dbt.
- **PENDÊNCIA — MCP `toolbox-snowflake` só suporta usuário+senha** (Toolbox v1.11/1.12). Ele ainda
  usa `PEDROGEROLIN` + `SNOWFLAKE_PASSWORD` (variável do host, não vai mais pros containers) e
  vai parar de conectar quando a Snowflake exigir MFA/chave pra esse usuário. Ver opções no
  `snowflake_setup/README.md`. O MCP `toolbox-bigquery` não é afetado.
- **IAM do GCP e Snowflake documentados em** `gcp_setup/README.md` e
  `dags/FisioVet/.dbt/snowflake_setup/` — todo comando novo de permissão/infra deve ser
  registrado lá (o usuário pediu isso explicitamente, pra poder refazer se trocar de conta).
- **Portas do Airflow só em `127.0.0.1`** (`127.0.0.1:8080`, `127.0.0.1:5555`, desde 18/12/2026): antes, enquanto a
  atualização rodava, qualquer aparelho do mesmo Wi-Fi abria a tela do Airflow com `airflow`/`airflow`. Manter assim.
- **Dependências e vulnerabilidades** (avaliado em 18/12/2026 com `pip-audit` num container descartável): o app de cobrança
  ficou limpo com a atualização acima; o **Airflow 2.10.5 e providers têm dezenas de falhas conhecidas**, quase todas
  corrigidas só no Airflow 3 (algumas na 2.11.1) — migração planejada como projeto à parte. O Dependabot só passou a ver
  o `config/requirements.txt` depois da conversão para UTF-8. Reauditar: `pip-audit -r <arquivo> --no-deps --disable-pip`.
- **Metabase** (`metabase/docker-compose.yaml`, `http://localhost:3000`) roda num compose
  **separado** do Airflow de propósito (o Airflow sobe/desce a cada atualização; o Metabase fica no ar).
  Conecta com credenciais **só-leitura**: BigQuery via SA `metabase-reader` (chave
  `credential/metabase-reader.json`) e Snowflake via usuário `METABASE` (`TYPE=SERVICE`, chave
  `credential/metabase_snowflake_rsa_key.p8`, role `METABASE_READER`).
- **PENDÊNCIA CONHECIDA — `AIRFLOW__CORE__FERNET_KEY` está vazio** no `docker-compose.yaml`.
  Essa chave é o que o Airflow usa pra criptografar senha de Connection/Variable antes de
  guardar no Postgres — com ela vazia, **nada é criptografado**: as senhas de `fisioVet` e
  `weather_api` (cadastradas manualmente pela UI, sem seed no repo) estão em texto puro dentro
  do banco. A `fisioVet` (senha do Simples Vet) não tem mais uso desde 27/11/2026: apagá-la resolve a parte mais
  sensível; precisa de confirmação do usuário. Corrigir: gerar uma Fernet key real (`Fernet.generate_key()`), passar via variável
  de ambiente (mesmo padrão do `SNOWFLAKE_PASSWORD`, nunca hardcoded no `docker-compose.yaml`
  que é público), e depois reabrir/salvar as Connections existentes na UI pra elas passarem a
  ser criptografadas de fato (trocar a chave sozinho não recriptografa o que já está salvo).
- **`dags/FisioVet/.dbt/profiles.yml` já foi apagado sem querer uma vez** por um
  `git filter-repo` (ele não é rastreado pelo git — é gitignored — e o filter-repo reseta a
  working tree). Se o arquivo sumir do disco, recriar com o conteúdo documentado acima; não é
  um bug do dbt.
- **Testes de dbt praticamente desligados**: só `clients.yml` (FisioVet) tem testes
  `unique`/`not_null` configurados e `dbt test` está comentado na DAG principal.
- Ambos os projetos dbt commitam `profiles.yml` fora do controle de versão
  (`.gitignore`) e não commitam `target/` (build artifact) — manter essa convenção em
  qualquer novo pipeline/projeto dbt adicionado ao repo.

## Atualização dos dados (manual, sem manter o Docker ligado o dia todo)

**Não há mais execução agendada** (removida em 27/11/2026, junto com o Selenium): sem login automático, não existe
atualização sem o usuário. O fluxo é:
1. O usuário exporta `Vendas.csv` (e, se o cadastro mudou, `clientes.csv`) no navegador.
2. Clica no atalho **"Atualizar dados agora"** (`scripts/atualizar_agora.ps1`, criado por
   `scripts/create_desktop_shortcut.ps1`). O atalho:
   - pega em `Downloads` o `Vendas*.csv` (obrigatório) e o `clientes*.csv` (opcional) mais novos das últimas 12 h;
   - confere a 1ª data das vendas contra o início da janela; se começar depois, avisa e pergunta (`-AceitarPeriodo`
     pula a pergunta);
   - move os arquivos para `files\FisioVet\Vendas.csv` / `clientes.csv`;
   - roda `scripts/run_pipeline.ps1` na mesma janela.
3. O `run_pipeline.ps1` sobe o Docker, dispara a DAG com `run_id` `atualizacao__<timestamp>`, espera terminar (via
   `airflow tasks states-for-dag-run`, timeout de 30 min) e derruba os containers. Log em `logs/pipeline.log`.

Leva uns 3 a 5 minutos. `logs/pipeline.lock` (com o PID) impede duas atualizações ao mesmo tempo. `-NoPause` serve
para uso não interativo.

**Histórico**: até 27/11/2026 existia a tarefa agendada `Airflow_FisioVet_Daily`, às 06:00, com
`scripts/run_daily_pipeline.ps1` e log em `logs/daily_pipeline.log`, que continua no disco.
- Foi criada por `create_scheduled_task.ps1`, removido do repo (fica no git log).
- Remover a tarefa exigiu PowerShell de administrador (`Unregister-ScheduledTask`), porque ela foi criada como
  admin.
- Os temporizadores de ativação ligados para ela (`powercfg`, `SUB_SLEEP RTCWAKE`) continuam ligados, sem efeito
  prático.

**Cuidado ao editar `run_pipeline.ps1`**: nunca usar `2>&1` ou `2>$null` em chamadas
a `docker`/`docker compose` — no PowerShell 5.1, isso embrulha a saída num `ErrorRecord` e,
com `$ErrorActionPreference = "Stop"`, interrompe o script mesmo quando o comando teve
sucesso (foi exatamente o que quebrou no primeiro teste: o aviso inofensivo
`AIRFLOW_UID not set` do `docker compose up` foi tratado como erro fatal).

**Toda chamada ao docker nesse script passa por `Invoke-Docker` (com limite de tempo).** Em
21/09/2026 o motor do Docker travou depois do notebook acordar (processos do Docker Desktop vivos, mas
`docker version` nunca respondia): o script antigo ficou pendurado sem escrever nada no log, e até o
`docker compose down` do `finally` teria pendurado. `Invoke-Docker` usa `Start-Process` com stdout/stderr
em arquivos temporários (sem `2>&1`), mata a árvore de processos se estourar o tempo e deixa o código de
saída em `$script:DockerExit` (`-1` = timeout). Não chamar `docker` "cru" no script; argumentos sem espaços;
manter o arquivo em ASCII. Se o log mostrar "motor nao responde": reiniciar o Docker Desktop. Se ele estiver aberto
há dias, pode travar (09/11/2026). Os processos rodam como admin, então reiniciar o Windows é o mais simples.

## Ambiente de desenvolvimento

- `docker-compose up` sobe Postgres + Redis + webserver + scheduler + worker + triggerer
  (usuário/senha padrão `airflow`/`airflow`, sem `.env` no repo).
- **`SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` precisa estar definida como variável de usuário do
  Windows** antes de subir o compose (`up`/`up -d`), senão `dbt_run_snowflake` falha na DAG.
  Definir com `[System.Environment]::SetEnvironmentVariable("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "...", "User")`.
  Processos já abertos não a enxergam até reabrir o terminal/VS Code; pra ler na hora a partir
  de uma sessão antiga: `[Environment]::GetEnvironmentVariable('SNOWFLAKE_PRIVATE_KEY_PASSPHRASE','User')`.
  (`SNOWFLAKE_PASSWORD` continua existindo só pro MCP do Snowflake, no host.)
- Rebuild da imagem custom (`dockerfile` + `config/requirements.txt`; sem Chromium/Selenium desde 27/11/2026):
  `docker compose build`.
- Não há `airflow.cfg` no repo — configuração via variáveis de ambiente no
  `docker-compose.yaml`.
- Testar `dbt run` fora da DAG: local via `.venv` (`--profiles-dir`/`--project-dir` apontando
  pra `dags/FisioVet/.dbt`, `--target dev_snowflake` funciona direto do Windows) ou dentro do
  container pro BigQuery (o `keyfile` do `profiles.yml` é um caminho `/opt/airflow/...` que só
  existe lá): `docker compose exec airflow-webserver dbt run --profiles-dir /opt/airflow/dags/FisioVet/.dbt --project-dir /opt/airflow/dags/FisioVet/.dbt`.
  No Git Bash, prefixar com `MSYS_NO_PATHCONV=1` pra esses caminhos `/opt/...` não serem
  reescritos como caminho do Windows.
- Se trocar de target/profile entre execuções locais, `rm -rf dags/FisioVet/.dbt/target` antes
  — o cache de partial-parse do dbt não invalida sozinho e gera erro tipo
  `KeyError: 'dbt_bigquery://macros/adapters.sql'`.
