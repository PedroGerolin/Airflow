-- NF por pagamento (04/11/2026). Roda depois de 01..08; idempotente.
-- Antes: a NF era POR CLIENTE (contatos.NotaFiscal permanente + contatos.NFEmitidaNoCiclo = "emitida neste ciclo"),
-- e a aba Notas fiscais listava quem tinha NF configurada e sessao no mes do ciclo (view cobranca_notas_fiscais).
-- Agora (decisao do usuario): a decisao de emitir NF e tomada a cada PAGAMENTO, na conciliacao. Quem nao pagou nao
-- gera NF; quem so as vezes pede NF e marcado so naquele pagamento.
--   - contatos.NotaFiscal continua existindo, mas so como NF PADRAO do cliente: o app usa para pre-preencher o
--     campo "NF deste pagamento" (que o usuario pode trocar na hora).
--   - contatos.NFEmitidaNoCiclo fica DESCONTINUADA (nao e apagada: as fotos antigas de ciclos_historico vieram dela).
--   - conciliacao_pagamentos ganha a NF pedida e quando ela foi emitida. Nunca e sobrescrita por ciclo: o historico
--     de NF fica todo aqui.
-- ALTER TABLE ... ADD COLUMN IF NOT EXISTS e so metadado: as linhas que ja existem ficam com NULL (= sem NF).
ALTER TABLE `gerolingcp.FisioVet_App.conciliacao_pagamentos`
  ADD COLUMN IF NOT EXISTS NotaFiscal STRING OPTIONS(description='NF pedida neste pagamento: COM_CPF | SEM_CPF | NULL = nao emitir'),
  ADD COLUMN IF NOT EXISTS NFEmitidaEm TIMESTAMP OPTIONS(description='Quando a NF deste pagamento foi marcada como emitida. NULL = pendente (se NotaFiscal preenchido)');

ALTER TABLE `gerolingcp.FisioVet_App.contatos`
  ALTER COLUMN NotaFiscal SET OPTIONS(description='NF PADRAO do cliente (COM_CPF | SEM_CPF | vazio): so pre-preenche a NF de cada pagamento na conciliacao');
ALTER TABLE `gerolingcp.FisioVet_App.contatos`
  ALTER COLUMN NFEmitidaNoCiclo SET OPTIONS(description='DESCONTINUADA em 04/11/2026 (a NF passou a ser por pagamento: conciliacao_pagamentos.NFEmitidaEm). Mantida so por historico');

-- A view do modelo antigo saiu do projeto dbt (models/cobranca/cobranca_notas_fiscais.sql apagado); o dbt nao apaga
-- sozinho uma view cujo model deixou de existir, entao ela e removida aqui.
DROP VIEW IF EXISTS `gerolingcp.FisioVet_Analytics.cobranca_notas_fiscais`;
