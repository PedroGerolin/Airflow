-- NF em nome de outra pessoa (07/12/2026). Roda depois de 11; idempotente.
-- As vezes a nota sai no CPF/CNPJ e nome de quem pagou (filha, marido, empresa), nao no do tutor cadastrado no
-- Simples Vet. Nao se corrige no Simples Vet (o cadastro e do tutor): o app guarda o "tomador" alternativo.
--
-- 1) POR PAGAMENTO: e o que vale na emissao. NULL = usa o nome/CPF do cadastro (como antes).
--    Documento so com digitos: 11 = CPF, 14 = CNPJ (dígitos verificadores conferidos pelo app).
ALTER TABLE `gerolingcp.FisioVet_App.conciliacao_pagamentos`
  ADD COLUMN IF NOT EXISTS TomadorDoc STRING OPTIONS(description='CPF (11) ou CNPJ (14) da NF, se diferente do cadastro; NULL = cadastro'),
  ADD COLUMN IF NOT EXISTS TomadorNome STRING OPTIONS(description='nome/razao social da NF quando TomadorDoc esta preenchido');

-- 2) PADRAO DO CLIENTE: so pre-preenche os proximos pagamentos (como contatos.NotaFiscal = NF padrao).
ALTER TABLE `gerolingcp.FisioVet_App.contatos`
  ADD COLUMN IF NOT EXISTS TomadorPadraoDoc STRING OPTIONS(description='CPF/CNPJ padrao das NFs deste cliente, se nao for o do cadastro'),
  ADD COLUMN IF NOT EXISTS TomadorPadraoNome STRING OPTIONS(description='nome padrao das NFs deste cliente, junto com TomadorPadraoDoc');
