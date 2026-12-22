-- ==============================================================================
-- Consultas SQL na Camada Gold (compatível com PostgreSQL/Supabase e DuckDB)
-- Tabelas consultadas:
--   - gold.fato_acidentes_infraestrutura
--   - gold.resumo_localidade_fatalidade
--   - gold.resumo_rodovia_uf
-- ==============================================================================

-- [Q1] Onde os acidentes são mais fatais por Região e UF?
SELECT
    regiao,
    uf,
    total_acidentes,
    acidentes_fatais,
    total_mortos,
    taxa_fatalidade_pct,
    mortos_por_100_acidentes,
    pct_acidentes_menor_infra,
    pct_malha_menor_infra_snv,
    pct_malha_duplicada_snv
FROM gold.resumo_localidade_fatalidade
ORDER BY taxa_fatalidade_pct DESC, total_mortos DESC;

-- [Q2] Quais rodovias federais por estado (BR/UF) têm maior taxa de fatalidade? (mínimo 500 acidentes)
SELECT
    rodovia_uf,
    regiao,
    total_acidentes,
    acidentes_fatais,
    total_mortos,
    taxa_fatalidade_pct,
    mortos_por_100_acidentes,
    pct_acidentes_menor_infra,
    pct_malha_duplicada_snv,
    extensao_total_snv_km
FROM gold.resumo_rodovia_uf
WHERE total_acidentes >= 500
ORDER BY taxa_fatalidade_pct DESC, total_mortos DESC
LIMIT 15;

-- [Q3] Comparação de fatalidade por categoria de infraestrutura da pista (PRF + SNV)
SELECT
    categoria_infraestrutura,
    COUNT(*) AS total_acidentes,
    SUM(CASE WHEN teve_obito THEN 1 ELSE 0 END) AS acidentes_fatais,
    SUM(qtd_mortos) AS total_mortos,
    ROUND(CAST(100.0 * SUM(CASE WHEN teve_obito THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0) AS NUMERIC), 2) AS taxa_fatalidade_pct,
    ROUND(CAST(100.0 * SUM(qtd_mortos) / NULLIF(COUNT(*), 0) AS NUMERIC), 2) AS mortos_por_100_acidentes,
    ROUND(CAST(AVG(indice_severidade) AS NUMERIC), 2) AS media_indice_severidade
FROM gold.fato_acidentes_infraestrutura
GROUP BY categoria_infraestrutura
ORDER BY taxa_fatalidade_pct DESC;

-- [Q4] Correlação estatística (Pearson) entre menor infraestrutura e taxa de fatalidade
SELECT
    'UFs (27): % acidentes em menor infra vs taxa fatalidade' AS analise_correlacao,
    COUNT(*) AS n_unidades,
    ROUND(CAST(CORR(pct_acidentes_menor_infra, taxa_fatalidade_pct) AS NUMERIC), 4) AS corr_pearson
FROM gold.resumo_localidade_fatalidade
UNION ALL
SELECT
    'UFs (27): % malha não-duplicada (SNV) vs taxa fatalidade' AS analise_correlacao,
    COUNT(*) AS n_unidades,
    ROUND(CAST(CORR(pct_malha_menor_infra_snv, taxa_fatalidade_pct) AS NUMERIC), 4) AS corr_pearson
FROM gold.resumo_localidade_fatalidade
WHERE pct_malha_menor_infra_snv IS NOT NULL
UNION ALL
SELECT
    'Rodovias BR/UF (>=200 acid.): % acidentes menor infra vs taxa fatalidade' AS analise_correlacao,
    COUNT(*) AS n_unidades,
    ROUND(CAST(CORR(pct_acidentes_menor_infra, taxa_fatalidade_pct) AS NUMERIC), 4) AS corr_pearson
FROM gold.resumo_rodovia_uf
WHERE total_acidentes >= 200
UNION ALL
SELECT
    'Rodovias BR/UF (>=200 acid.): % malha não-duplicada (SNV) vs taxa fatalidade' AS analise_correlacao,
    COUNT(*) AS n_unidades,
    ROUND(CAST(CORR(pct_malha_menor_infra_snv, taxa_fatalidade_pct) AS NUMERIC), 4) AS corr_pearson
FROM gold.resumo_rodovia_uf
WHERE total_acidentes >= 200 AND pct_malha_menor_infra_snv IS NOT NULL;

-- [Q5] Efeito combinado de infraestrutura da pista, período do dia e concessão federal na fatalidade
SELECT
    pista_menor_infraestrutura,
    periodo_dia,
    em_concessao_snv,
    COUNT(*) AS total_acidentes,
    SUM(CASE WHEN teve_obito THEN 1 ELSE 0 END) AS acidentes_fatais,
    SUM(qtd_mortos) AS total_mortos,
    ROUND(CAST(100.0 * SUM(CASE WHEN teve_obito THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0) AS NUMERIC), 2) AS taxa_fatalidade_pct,
    ROUND(CAST(100.0 * SUM(qtd_mortos) / NULLIF(COUNT(*), 0) AS NUMERIC), 2) AS mortos_por_100_acidentes
FROM gold.fato_acidentes_infraestrutura
WHERE periodo_dia IN ('Dia', 'Noite / Transição')
GROUP BY pista_menor_infraestrutura, periodo_dia, em_concessao_snv
ORDER BY taxa_fatalidade_pct DESC;
