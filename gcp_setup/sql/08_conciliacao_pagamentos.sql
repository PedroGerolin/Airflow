-- Conciliacao de pagamentos (05/10/2026). Roda depois de 01..07; idempotente.
-- Substitui a planilha onde o usuario anotava: dinheiro recebido (extrato bancario) ou repassado
-- (comprovante de cartao na clinica) contra o que esta no Simples Vet. Decisao do usuario: SEM vinculo a
-- uma venda especifica (um pagamento pode cobrir varias sessoes/animais; o controle que importa e so
-- "ja dei baixa no Simples Vet?"). NF nao e rastreada aqui: reaproveita contatos.NotaFiscal/cobranca_notas_fiscais
-- (a tela de conciliacao oferece configurar a NF do cliente na hora, se ele ainda nao tiver contato).
CREATE TABLE IF NOT EXISTS `gerolingcp.FisioVet_App.conciliacao_pagamentos` (
  PagamentoId STRING NOT NULL OPTIONS(description='PK logica (uuid)'),
  Data DATE NOT NULL OPTIONS(description='Data em que o pagamento foi recebido (extrato ou repasse de cartao)'),
  Valor NUMERIC NOT NULL,
  NomeNoExtrato STRING NOT NULL OPTIONS(description='Texto cru, como aparece no extrato ou no comprovante'),
  FormaPagamento STRING NOT NULL OPTIONS(description='Mesma lista de formas de pagamento do Simples Vet'),
  CodigoCliente INT64 OPTIONS(description='Cliente a quem o pagamento pertence (escolhido manualmente)'),
  Observacao STRING,
  BaixaConfirmadaEm TIMESTAMP OPTIONS(description='Quando o usuario confirmou a baixa da venda correspondente no Simples Vet. NULL = pendente'),
  CriadoEm TIMESTAMP NOT NULL,
  AtualizadoEm TIMESTAMP
) OPTIONS(description='Conciliacao manual de pagamentos recebidos (extrato/cartao) contra o Simples Vet. Sem vinculo a venda especifica (decisao do usuario, 05/10/2026).');
