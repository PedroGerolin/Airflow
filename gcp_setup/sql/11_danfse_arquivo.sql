-- DANFSe salvo na pasta do usuario (07/12/2026). Roda depois de 10; idempotente.
-- Nome do arquivo (Cliente_Paciente_AAAAMMDD[_n].pdf) que o app gravou na pasta de NFS-e para esta emissao. Serve para
-- nao gravar o mesmo PDF de novo (com sufixo _2) quando o usuario clica "Salvar na pasta" outra vez.
ALTER TABLE `gerolingcp.FisioVet_App.nfse_emissoes`
  ADD COLUMN IF NOT EXISTS DanfseArquivo STRING OPTIONS(description='nome do PDF salvo na pasta de NFS-e (NULL = ainda nao salvo)');
