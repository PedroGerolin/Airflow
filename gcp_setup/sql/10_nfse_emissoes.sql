-- Emissao de NFS-e pela API do Emissor Nacional (06/12/2026). Roda depois de 01..09; idempotente.
-- Uma linha por TENTATIVA de emissao (nunca por pagamento): o app insere a linha como PENDENTE antes de enviar a nota
-- (isso reserva o numero da DPS) e atualiza com o resultado. Assim:
--   - o numero da DPS nunca se repete (proximo = maior numero ja usado no ambiente/serie + 1, inclusive os rejeitados);
--   - se o app cair no meio do envio, a linha fica PENDENTE/INCERTA e o app consulta o governo antes de reenviar
--     (GET /dps/{IdDPS}), em vez de correr o risco de emitir duas notas para o mesmo pagamento.
-- Ambiente 'restrita' = producao restrita do governo (testes, sem valor fiscal); 'producao' = nota de verdade.
-- XmlNFSe guarda a nota devolvida pelo governo (tem nome e CPF do tomador: como o resto do FisioVet_App, so o app e
-- o backup leem esta tabela).
CREATE TABLE IF NOT EXISTS `gerolingcp.FisioVet_App.nfse_emissoes` (
  EmissaoId    STRING    NOT NULL OPTIONS(description='uuid da tentativa'),
  PagamentoId  STRING    NOT NULL OPTIONS(description='conciliacao_pagamentos.PagamentoId (testes: prefixo teste-)'),
  Ambiente     STRING    NOT NULL OPTIONS(description='producao | restrita'),
  Serie        INT64     NOT NULL OPTIONS(description='serie da DPS usada pelo app (o Emissor Web usa 70000)'),
  NumeroDPS    INT64     NOT NULL OPTIONS(description='numero da DPS, sequencial por Ambiente+Serie'),
  IdDPS        STRING    NOT NULL OPTIONS(description='DPS + municipio + tipo inscricao + CNPJ + serie + numero (45 posicoes)'),
  Status       STRING    NOT NULL OPTIONS(description='PENDENTE | EMITIDA | REJEITADA | INCERTA'),
  TipoNF       STRING             OPTIONS(description='COM_CPF | SEM_CPF, como estava no pagamento'),
  Valor        NUMERIC            OPTIONS(description='valor do servico na nota'),
  ChaveAcesso  STRING             OPTIONS(description='chave de acesso da NFS-e (50 posicoes) quando EMITIDA'),
  NumeroNFSe   INT64              OPTIONS(description='numero da NFS-e (nNFSe) quando EMITIDA'),
  Erros        STRING             OPTIONS(description='codigo e descricao devolvidos pelo governo, ou o erro de rede'),
  XmlNFSe      STRING             OPTIONS(description='XML da NFS-e devolvida pelo governo'),
  CriadoEm     TIMESTAMP NOT NULL,
  AtualizadoEm TIMESTAMP
)
OPTIONS(description='Tentativas de emissao de NFS-e pelo app de cobranca (API Sefin Nacional). So insercao + atualizacao do resultado.');
