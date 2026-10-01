{{
    config(
        materialized='view',
        schema='Analytics',
        enabled=(target.type == 'bigquery')
    )
}}
{# NOTAS FISCAIS do ciclo atual: todo cliente com NotaFiscal configurada (contatos.NotaFiscal = COM_CPF | SEM_CPF)
   que teve ALGUMA sessao no MES-CALENDARIO do ciclo (qualquer Status — paga, em aberto, parcial, em
   atendimento), nao so quem ainda deve. Resolve o caso achado em 01/10/2026: cliente paga a sessao na hora,
   sai de cobranca_pendencias (nao deve mais nada) mas ainda precisa de NF, e a fila nao tinha como mostrar isso.

   Diferente de cobranca_sessoes/cobranca_pendencias, o escopo aqui NAO e cumulativo (nao junta meses
   anteriores em aberto) — e so o mes-calendario do ciclo, porque NF e sobre servico prestado naquele mes,
   nao sobre divida acumulada. Sem ciclo iniciado, a view fica vazia (mesmo comportamento de cobranca_sessoes).

   NomeCliente/contato/TemCPF seguem a MESMA logica de cobranca_pendencias (cadastro antes das vendas, por causa
   do nome congelado em vendas antigas; o CPF em si nao sai aqui — so TemCPF sim/nao). NFStatus: NFEmitidaNoCiclo
   igual ao ciclo atual => EMITIDA; senao PENDENTE — expira sozinho quando o ciclo seguinte comeca, como em
   cobranca_pendencias. Quitado = nao tem nenhuma sessao do mes ainda em Aberto/Baixa parcial. #}
WITH ciclo AS (
    SELECT MAX(MesReferencia) AS MesCiclo
    FROM {{ source('FisioVet_App', 'ciclos') }}
),
sessoes_do_mes AS (
    SELECT
        S.CodigoCliente,
        ANY_VALUE(S.NomeCliente) AS NomeCliente,
        ANY_VALUE(C.MesCiclo) AS MesCiclo,
        STRING_AGG(DISTINCT S.NomeAnimal, ', ' ORDER BY S.NomeAnimal) AS Animais,
        COUNT(*) AS QtdSessoes,
        SUM(S.Liquido) AS ValorTotal,
        COUNTIF(S.Status IN ('Aberto', 'Baixa parcial')) AS QtdEmAberto,
        SUM(IF(S.Status IN ('Aberto', 'Baixa parcial'), S.Liquido, 0)) AS ValorEmAberto
    FROM {{ ref('sales') }} S
    CROSS JOIN ciclo C
    WHERE C.MesCiclo IS NOT NULL
      AND DATE(S.DataHora) >= C.MesCiclo
      AND DATE(S.DataHora) < DATE_ADD(C.MesCiclo, INTERVAL 1 MONTH)
    GROUP BY S.CodigoCliente
),
cadastro AS (
    SELECT
        CAST(Codigo AS INT64) AS CodigoCliente,
        Nome,
        COALESCE(REGEXP_CONTAINS(CPF, r'^\d{11}$'), FALSE) AS TemCPF,
        CONCAT('55', REGEXP_REPLACE(REGEXP_EXTRACT(Telefone, r'(\(\d{2}\)\s*9\d{4}-?\d{4})'), r'\D', '')) AS TelefoneCadastro
    FROM {{ ref('clients') }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY Codigo ORDER BY Nome) = 1
)
SELECT
    T.CodigoCliente,
    COALESCE(K.Nome, M.NomeCliente) AS NomeCliente,
    M.MesCiclo,
    M.Animais,
    M.QtdSessoes,
    M.ValorTotal,
    M.QtdEmAberto,
    M.ValorEmAberto,
    M.QtdEmAberto = 0 AS Quitado,
    COALESCE(T.NomeContato, INITCAP(SPLIT(TRIM(COALESCE(K.Nome, M.NomeCliente)), ' ')[SAFE_OFFSET(0)])) AS NomeContato,
    COALESCE(T.TelefoneWhatsapp, K.TelefoneCadastro) AS TelefoneWhatsapp,
    COALESCE(REGEXP_CONTAINS(COALESCE(T.TelefoneWhatsapp, K.TelefoneCadastro), r'^55\d{10,11}$'), FALSE) AS TelefoneValido,
    T.NotaFiscal,
    IF(T.NFEmitidaNoCiclo = M.MesCiclo, 'EMITIDA', 'PENDENTE') AS NFStatus,
    COALESCE(K.TemCPF, FALSE) AS TemCPF
FROM {{ source('FisioVet_App', 'contatos') }} T
JOIN sessoes_do_mes M ON M.CodigoCliente = T.CodigoCliente
LEFT JOIN cadastro K ON K.CodigoCliente = T.CodigoCliente
WHERE T.NotaFiscal IS NOT NULL
