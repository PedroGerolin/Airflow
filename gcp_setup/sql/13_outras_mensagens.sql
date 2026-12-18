-- Mensagens que NAO sao cobranca (ex.: pedido de autorizacao de uso de imagem), 07/12/2026. Roda depois de 12; idempotente.
--
-- Por que separar: a fila (cobranca_pendencias) considera COBRADO quem tem QUALQUER envio no ciclo. Um pedido de
-- autorizacao mandado pela Fila tiraria o cliente de "A cobrar" sem ele ter sido cobrado, e entraria na foto do
-- ciclo (ciclos_historico). Por isso essas mensagens tem tipo proprio e seus envios vao para OUTRA tabela.

-- 1) Tipo da mensagem: NULL ou 'COBRANCA' = aparece na Fila; 'OUTRA' = so na aba "Outras mensagens".
ALTER TABLE `gerolingcp.FisioVet_App.mensagens`
  ADD COLUMN IF NOT EXISTS Tipo STRING OPTIONS(description="COBRANCA (padrao, NULL) ou OUTRA (nao e cobranca: aba Outras mensagens)");

-- 2) Envios dessas mensagens. So insercao (o "Desfazer" do app apaga o ultimo, como em envios). Sem ciclo: nao e cobranca.
--    Serve tambem de registro de QUANDO o pedido de autorizacao foi enviado (a prova do "autorizo" e a conversa exportada).
CREATE TABLE IF NOT EXISTS `gerolingcp.FisioVet_App.envios_avulsos` (
  EnvioId STRING NOT NULL,
  CodigoCliente INT64 NOT NULL,
  MensagemNome STRING NOT NULL,
  EnviadoEm TIMESTAMP NOT NULL,
  NomeContato STRING,
  TelefoneWhatsapp STRING,
  TextoEnviado STRING
)
OPTIONS(description="Envios de mensagens que nao sao cobranca (mensagens.Tipo = 'OUTRA'). Escrita so pelo app de cobranca.");

-- 3) A mensagem de autorizacao de imagem ja cadastrada pelo usuario vira OUTRA (sai da Fila).
UPDATE `gerolingcp.FisioVet_App.mensagens` SET Tipo = 'OUTRA', AtualizadoEm = CURRENT_TIMESTAMP()
WHERE Nome = 'Autorização de imagem' AND Tipo IS NULL;
