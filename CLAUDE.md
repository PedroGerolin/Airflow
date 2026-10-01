# Airflow — pipelines FisioVet e WeatherAPI

Projeto Airflow (CeleryExecutor, `apache/airflow:2.10.3-python3.12`) que roda dois pipelines
independentes na mesma instância: **FisioVet** (scraping via Selenium) e **WeatherAPI**
(consumo de API pública). Ambos seguem o padrão Selenium/API → CSV local → GCS → dbt → warehouse.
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
    fisiovet_export.py    # variante reduzida, só download (teste manual)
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
  fisiovet/   # código específico do FisioVet: fisiovet_downloader.py (Selenium)
  weather/    # código específico do WeatherAPI: weather_hook.py, weather_operator.py
apps/
  cobranca/   # app Streamlit de cobrança (compose próprio, porta 8501 só em localhost) — ver seção Cobrança
config/requirements.txt   # dependências pip (UTF-16, cuidado ao editar)
credential/                # segredos em arquivo (gitignored): service account GCP, API key
files/                     # landing zone local de CSV/ORC (gitignored)
dev/                       # scripts soltos de teste/scratch, não usados por nenhuma DAG (gitignored)
```

Airflow adiciona `plugins/` ao `sys.path`, então os subpacotes são importados como
`from common.transfer import TransferFile`, `from fisiovet.fisiovet_downloader import ...`,
`from weather.weather_hook import ...` — não usar caminho relativo a `plugins/`.

## Fluxo FisioVet (`fisiovet_dag.py`)

1. `fisiovet_downloader` (task_group) — Selenium loga em `app.simples.vet` (credenciais via
   Airflow Connection `fisioVet`, não hardcoded) e baixa `clientes.csv` e `Vendas.csv`.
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

`export_sales()` baixa **do dia 1 de 4 meses atrás até hoje** (`MESES_JANELA_VENDAS = 4`, ≥ 120 dias em qualquer dia do ano; era só 1 mês até 21/09/2026) e cada partição
`FisioVet/sales/date=AAAA-MM-DD/` só é regravada enquanto está nessa janela — depois vira uma
**fotografia congelada**. Baixas dadas depois (cliente que paga a cobrança de julho só em setembro)
não chegam ao warehouse; em 20/09/2026 isso fazia Julho/2026 aparecer com 55 clientes/R$ 42,9 mil
"em aberto" que já estavam pagos. O `dbt` (`sales` incremental) reprocessa 120 dias, mas isso é sobre o
que já está no bucket, não sobre o que a exportação baixa. Em 21/09/2026 a janela foi ampliada para 4 meses
porque a fila de cobrança carrega dívidas antigas: uma baixa fora da janela faria cobrar quem já pagou.
Pagamento de sessão com mais de 4 meses ainda exige baixa manual/recarga completa. O download espera o CSV
terminar (`wait_for_download`) em toda execução.

**Recarga completa** (foi feita em 20/09/2026, 01/08/2023 → hoje, 965 partições, ~17 min):
1. Backup opcional: `gcloud storage cp -r gs://gerolin_etl/FisioVet/sales gs://gerolin_etl/_backup/FisioVet_sales_<data>/`
2. `airflow dags trigger fisiovet -r full_reload_<data> --conf '{"sales_start_date": "01/08/2023"}'`
   (dentro do container: `docker compose exec -T airflow-webserver ...`; a DAG espera o CSV terminar de baixar).
3. `dbt run --full-refresh` nos **dois** targets — sem isso o `sales` incremental não relê partições antigas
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
`insert_rows_json`**, o streaming buffer bloqueia UPDATE/DELETE por ~90 min) e `app.py` (só a tela: abas Fila e
Contatos). Compose próprio (como o Metabase), porta publicada só em `127.0.0.1`, chave `credential/cobranca-app.json`
montada só-leitura, `restart: unless-stopped`. Subir: `cd apps/cobranca && docker compose up -d --build`. Testes:
`docker compose run --rm cobranca python tests/test_repo.py` e `.../test_app.py` (AppTest; mexem só em dado de
mentira, limpam no `finally` e pulam se já existir ciclo real). Versão do Streamlit fixada em `requirements.txt`.
Abas: **Fila** (ações em massa, NF, envio), **Contatos** (edição em tabela, com animais e NF), **Mensagens** (modelos editáveis + prévia).
**Envio (v2, no ar desde 21/09/2026)**: selecionar clientes na fila → escolher a mensagem → "Preparar" → painel com o texto, o link do **WhatsApp Web** (`web.whatsapp.com/send?phone=…&text=…`; o `wa.me` tentava abrir o app de computador antes e o usuário usa a conta Business no navegador) e
"Marcar como enviado" (**só esse botão grava em `envios`**; abrir o link não grava). "Desfazer" apaga o último envio do cliente no ciclo —
única exceção a "envios só recebe inserção". Marcadores: `{nome_contato} {nome_cliente} {animais} {mes} {lista_sessoes} {total}` (**sem `{pix}`**:
decisão do usuário, ele manda a chave pelo WhatsApp; `configuracoes` existe e está sem uso). URL do link acima de ~1800 caracteres vai sem
texto (o app mostra o texto para copiar). Testes de gravação usam cliente `-1`, mês `1999-01` e uma cópia descartável de `mensagens`.
**Nota fiscal** (`contatos.NotaFiscal` = `COM_CPF`/`SEM_CPF`/vazio, permanente; `contatos.NFEmitidaNoCiclo` = mês do ciclo em que a NF foi
emitida, **expira sozinha** no ciclo seguinte, como `NaoCobrarNoCiclo`). A view expõe `NotaFiscal`, `NFStatus` (NULL|PENDENTE|EMITIDA) e
`TemCPF` (só sim/não — **o CPF não sai na view**, o Metabase lê esse dataset). Marcar "emitida" em quem não tem NF configurada é ignorado.
**Conciliação de pagamentos** (`conciliacao_pagamentos`, aba "Conciliação", desde 05/10/2026): substitui a
planilha onde o usuário batia o extrato bancário e os comprovantes de cartão repassados na clínica contra o
Simples Vet. **Sem vínculo a venda específica** — um pagamento pode cobrir várias sessões/animais; o único
controle é `BaixaConfirmadaEm` (NULL = pendente). A NF **não** é duplicada aqui: reaproveita
`contatos.NotaFiscal`, e esta tela só oferece configurar a NF **uma vez**, ao identificar um cliente que ainda
não tem linha em `contatos` (fecha a lacuna de quem nunca deve nada e por isso nunca era criado — só quem tinha
débito no seed original ganhava `contatos`). `repo.clientes_com_animais()` alimenta a busca manual do cliente
(nome do extrato quase nunca bate com o cadastro — às vezes é outra pessoa pagando; buscar pelo nome do animal
ajuda). Entrada 100% manual por decisão do usuário (sem importar CSV do banco por enquanto).
**Bug achado no primeiro uso real (01/10/2026)**: quem paga a sessão na hora some de `cobranca_pendencias`
(não deve mais nada) e por isso sumia da tela antes de a NF ser marcada — 6 dos 16 clientes com NF configurada
já tinham quitado Setembro e ficaram invisíveis. Corrigido com uma view **independente da dívida**:
`cobranca_notas_fiscais` (aba "Notas fiscais" no app) lista todo cliente com `NotaFiscal` configurada que teve
sessão no **mês-calendário do ciclo** (qualquer `Status` — pago, aberto, parcial), não só quem ainda deve. Ao
contrário de `cobranca_pendencias`/`cobranca_sessoes`, o escopo aqui **não é cumulativo** (não junta meses
anteriores em aberto): NF é sobre serviço prestado naquele mês, não sobre dívida acumulada. `repo.notas_fiscais()`
e os mesmos `definir_nf_emitida`/ciclo atual de sempre. A aba tem filtro de **Situação** (Todos/Só pago/Só
ainda deve) além do "Só pendentes".
**Backup das tabelas do app**: tarefa `backup_tabelas_do_app` da DAG (ramo paralelo) exporta `FisioVet_App` em Parquet para
`gs://gerolin_etl/_backup/FisioVet_App/AAAA-MM-DD/` a cada execução (retenção 90 dias por regra de ciclo de vida; restauração testada —
ver `gcp_setup/README.md`, seção 5). Essas tabelas são o trabalho do usuário e não são refeitas pelo pipeline.
**Excluir venda no sistema não a apaga sozinha do warehouse**: (1) o dia sem nenhuma outra venda deixa o arquivo do GCS/partição antigos;
(2) `faturamento_*` incrementais fazem upsert e NÃO apagam chave que deixou de existir → rodar `dbt run --full-refresh` nos dois targets;
(3) apagar `envios`/`contatos` do cliente no app. Provar a limpeza procurando nº da venda e código do cliente em GCS, BQ, SF, faturamento e app
(feito em 21/09/2026 com a venda de teste 11441).
**Histórico de ciclos**: `contatos.NFEmitidaNoCiclo`/`NaoCobrarNoCiclo` só guardam o último ciclo, então ao **iniciar o ciclo seguinte** o app
grava a "foto" do ciclo anterior em `ciclos_historico` (uma linha por cliente que devia, foi cobrado ou teve NF/pausa: nº de envios, valor
cobrado, quanto ainda devia, NF, marcações; **só inserção**) e marca `ciclos.FechadoEm`. `repo.iniciar_novo_ciclo` fotografa PRIMEIRO e só depois
inicia (se a foto falhar, o ciclo novo não começa). `envios` já guarda tudo dos envios e nunca é limpo. Aba **Histórico** mostra a foto e os
envios de cada ciclo. Nunca chamar `fechar_ciclo` no ciclo real em testes (o "em aberto" vem da view da fila, que só vale para o ciclo mais recente).
**Atributos do cliente (nome, telefone) vêm do cadastro (`clients`), nunca das vendas**: `sales` só reexporta a janela
recente, então as vendas antigas guardam o nome congelado (em 21/09/2026 a fila mostrava em maiúsculas um nome já corrigido
no sistema). `cobranca_pendencias.NomeCliente` usa `clients.Nome` com fallback para o das vendas.
**Status de venda existentes em `sales`**: `Baixado`, `Aberto`, `Baixa parcial`, `Em atendimento` (novo, visto em
21/09/2026: venda do dia ainda aberta no sistema). As views de cobrança olham só `Aberto`/`Baixa parcial`; se um
`Em atendimento` de mês fechado aparecer, ele ficaria fora da fila — vigiar. `faturamento_cliente.ValorEmAberto`
também só soma `Aberto` (ignora `Baixa parcial`; pendente de ajuste).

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
  `dbt_run_snowflake` falha na DAG; `run_daily_pipeline.ps1` a carrega do registro por segurança).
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
- **Metabase** (`metabase/docker-compose.yaml`, `http://localhost:3000`) roda num compose
  **separado** do Airflow de propósito (o Airflow sobe/desce todo dia; o Metabase fica no ar).
  Conecta com credenciais **só-leitura**: BigQuery via SA `metabase-reader` (chave
  `credential/metabase-reader.json`) e Snowflake via usuário `METABASE` (`TYPE=SERVICE`, chave
  `credential/metabase_snowflake_rsa_key.p8`, role `METABASE_READER`).
- **PENDÊNCIA CONHECIDA — `AIRFLOW__CORE__FERNET_KEY` está vazio** no `docker-compose.yaml`.
  Essa chave é o que o Airflow usa pra criptografar senha de Connection/Variable antes de
  guardar no Postgres — com ela vazia, **nada é criptografado**: as senhas de `fisioVet` e
  `weather_api` (cadastradas manualmente pela UI, sem seed no repo) estão em texto puro dentro
  do banco. Corrigir: gerar uma Fernet key real (`Fernet.generate_key()`), passar via variável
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

## Execução diária automática (sem manter o Docker ligado o dia todo)

Existe uma tarefa agendada do Windows, `Airflow_FisioVet_Daily` (criada via
`scripts/create_scheduled_task.ps1`, precisa rodar como Administrador), que todo dia às
06:00: sobe o `docker-compose`, dispara a DAG `fisiovet` com um `run_id` previsível
(`scheduled_daily__<timestamp>`), espera terminar (via `airflow tasks states-for-dag-run`,
timeout de 30 min) e derruba os containers de novo — `scripts/run_daily_pipeline.ps1` é
quem faz isso, com log em `logs/daily_pipeline.log`.

A tarefa tem `WakeToRun` habilitado, e os "temporizadores de ativação" do Windows foram
ligados via `powercfg` (`SUB_SLEEP RTCWAKE`, AC e DC) — juntos, isso permite que o
Agendador **acorde o notebook da suspensão** só pra rodar a tarefa. Só funciona a partir de
suspensão (sleep), não de desligado por completo.

**Nem sempre roda às 06:00 em ponto**: o notebook usa Modern Standby e o temporizador de
ativação não acorda a máquina de verdade (nos logs de energia, a saída da suspensão vem sempre
com motivo `Lid` — tampa aberta). Na prática a tarefa roda via `StartWhenAvailable` assim que
o notebook fica disponível (ex: 08:47, 08:52). Aceito pelo usuário. **A tarefa precisa permitir
execução na bateria** (`-AllowStartIfOnBatteries -DontStopIfGoingOnBatteries` no
`create_scheduled_task.ps1`): o padrão do `New-ScheduledTaskSettingsSet` é
`DisallowStartIfOnBatteries=True`, e quando o notebook acordou na bateria (19/09/2026) a
execução foi contada como perdida, sem catch-up, e a próxima só ficou pra 24h depois. Se
mexer nisso, conferir com `(Get-ScheduledTask -TaskName Airflow_FisioVet_Daily).Settings`.

**Cuidado ao editar `run_daily_pipeline.ps1`**: nunca usar `2>&1` ou `2>$null` em chamadas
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
manter o arquivo em ASCII. Se o log da execução do dia mostrar "motor nao responde": reiniciar o Docker Desktop.

**"Atualizar dados agora"**: `scripts/atualizar_agora.ps1` (atalho na área de trabalho, criado por `scripts/create_desktop_shortcut.ps1`)
dispara a MESMA tarefa agendada, acompanha o log e mostra o resultado (~4,5 min); se já houver uma execução em curso, só acompanha.
`-NoPause` para uso não interativo.

## Ambiente de desenvolvimento

- `docker-compose up` sobe Postgres + Redis + webserver + scheduler + worker + triggerer
  (usuário/senha padrão `airflow`/`airflow`, sem `.env` no repo).
- **`SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` precisa estar definida como variável de usuário do
  Windows** antes de subir o compose (`up`/`up -d`), senão `dbt_run_snowflake` falha na DAG.
  Definir com `[System.Environment]::SetEnvironmentVariable("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "...", "User")`.
  Processos já abertos não a enxergam até reabrir o terminal/VS Code; pra ler na hora a partir
  de uma sessão antiga: `[Environment]::GetEnvironmentVariable('SNOWFLAKE_PRIVATE_KEY_PASSPHRASE','User')`.
  (`SNOWFLAKE_PASSWORD` continua existindo só pro MCP do Snowflake, no host.)
- Rebuild da imagem custom (Chromium para Selenium + `config/requirements.txt`):
  `docker-compose build`.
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
