"""Camada Gold (Pronta): modelagem analítica respondendo fatalidade e infraestrutura viária."""

from __future__ import annotations

import argparse

import duckdb
import pandas as pd

from src.config import DUCKDB_PATH, GOLD_DIR, ensure_directories, is_supabase_db_configured
from src.metadata import MetadataTracker, compute_sha256, new_run_id
from src.storage import get_pg_connection, load_dataframe_to_postgres


def _build_fato_acidentes_infraestrutura(
    con: duckdb.DuckDBPyConnection,
    tracker: MetadataTracker,
    run_id: str,
) -> pd.DataFrame:
    """Cruza acidentes únicos (PRF) com o trecho vigente do SNV/DNIT (1 linha por acidente)."""
    rec = tracker.start_load(
        run_id=run_id,
        fonte="Silver_PRF_SNV",
        camada="gold",
        tabela_destino="gold.fato_acidentes_infraestrutura",
        arquivo_origem="silver.acidentes + silver.snv_trechos",
    )

    try:
        total_silver_acc = con.execute("SELECT COUNT(*) FROM silver.acidentes").fetchone()[0]
        con.execute("CREATE SCHEMA IF NOT EXISTS gold;")
        con.execute(
            """
            CREATE OR REPLACE TABLE gold.fato_acidentes_infraestrutura AS
            WITH snv_versoes AS (
                SELECT DISTINCT versao_snv
                FROM silver.snv_trechos
            ),
            acidentes_com_versao AS (
                SELECT
                    a.*,
                    COALESCE(
                        (SELECT MAX(v.versao_snv) FROM snv_versoes v WHERE v.versao_snv <= a.ano_mes_ocorrencia),
                        (SELECT MIN(v.versao_snv) FROM snv_versoes v)
                    ) AS versao_snv_alvo
                FROM silver.acidentes a
            ),
            acidentes_snv_match AS (
                SELECT
                    a.*,
                    s.versao_snv AS snv_versao_encontrada,
                    s.versao_snv_label AS snv_versao_label,
                    s.codigo_snv,
                    s.tipo_trecho AS tipo_trecho_snv,
                    s.local_inicio AS local_inicio_snv,
                    s.local_fim AS local_fim_snv,
                    s.km_inicial AS km_inicial_snv,
                    s.km_final AS km_final_snv,
                    s.extensao_km AS extensao_trecho_snv_km,
                    s.superficie_federal AS superficie_federal_snv,
                    s.superficie AS superficie_snv,
                    s.obras AS codigo_obras_snv,
                    COALESCE(s.em_obras, FALSE) AS em_obras_snv,
                    s.jurisdicao AS jurisdicao_snv,
                    s.administracao AS administracao_snv,
                    ROW_NUMBER() OVER (
                        PARTITION BY a.acidente_id
                        ORDER BY
                            CASE WHEN s.codigo_snv IS NOT NULL THEN 0 ELSE 1 END,
                            CASE WHEN s.tipo_trecho = 'Eixo Principal' THEN 0 ELSE 1 END,
                            CASE WHEN a.km > s.km_inicial AND a.km < s.km_final THEN 0 ELSE 1 END,
                            CASE
                                WHEN s.superficie_federal = 'DUP' THEN 0
                                WHEN s.superficie_federal = 'PAV' THEN 1
                                ELSE 2
                            END,
                            s.extensao_km DESC NULLS LAST,
                            s.codigo_snv ASC NULLS LAST
                    ) AS _rn
                FROM acidentes_com_versao a
                LEFT JOIN silver.snv_trechos s
                    ON s.versao_snv = a.versao_snv_alvo
                   AND s.uf = a.uf
                   AND s.br = a.br
                   AND a.km >= s.km_inicial
                   AND a.km <= s.km_final
            )
            SELECT
                acidente_id,
                data_ocorrencia,
                ano_ocorrencia AS ano,
                mes_ocorrencia AS mes,
                dia_semana,
                horario,
                fase_dia,
                CASE
                    WHEN fase_dia = 'Pleno dia' THEN 'Dia'
                    WHEN fase_dia IN ('Plena Noite', 'Amanhecer', 'Anoitecer') THEN 'Noite / Transição'
                    ELSE 'Não Informado'
                END AS periodo_dia,
                regiao,
                uf,
                municipio,
                br,
                km,
                latitude,
                longitude,
                uso_solo,
                causa_acidente,
                tipo_acidente,
                classificacao_acidente,
                teve_obito,
                qtd_mortos,
                qtd_feridos_graves,
                qtd_feridos_leves,
                qtd_feridos AS qtd_feridos_total,
                qtd_ilesos,
                qtd_pessoas,
                qtd_veiculos,
                CASE
                    WHEN qtd_mortos > 0 THEN 'Fatal'
                    WHEN qtd_feridos_graves > 0 THEN 'Com Feridos Graves'
                    WHEN qtd_feridos_leves > 0 THEN 'Com Feridos Leves'
                    ELSE 'Sem Vítimas'
                END AS gravidade_acidente,
                (qtd_mortos * 10 + qtd_feridos_graves * 3 + qtd_feridos_leves) AS indice_severidade,
                tipo_pista AS tipo_pista_prf,
                tracado_via,
                condicao_meteorologica,
                (codigo_snv IS NOT NULL) AS snv_encontrado,
                snv_versao_encontrada AS versao_snv,
                snv_versao_label AS versao_snv_label,
                codigo_snv,
                tipo_trecho_snv,
                superficie_federal_snv,
                superficie_snv,
                em_obras_snv,
                codigo_obras_snv,
                jurisdicao_snv,
                administracao_snv,
                COALESCE(administracao_snv LIKE 'Concessão%', FALSE) AS em_concessao_snv,
                CASE
                    WHEN superficie_snv = 'N_PAV' OR superficie_federal_snv IN ('IMP', 'LEN', 'TRV', 'PLA')
                        THEN '1 - Não Pavimentada / Implantação (SNV)'
                    WHEN tipo_pista = 'Simples' THEN '2 - Pista Simples'
                    WHEN tipo_pista = 'Dupla' THEN '3 - Pista Dupla'
                    WHEN tipo_pista = 'Múltipla' THEN '4 - Pista Múltipla'
                    ELSE '9 - Não Informado'
                END AS categoria_infraestrutura,
                CASE
                    WHEN superficie_snv = 'N_PAV' OR superficie_federal_snv IN ('IMP', 'LEN', 'TRV', 'PLA') THEN 1
                    WHEN tipo_pista = 'Simples' THEN 2
                    WHEN tipo_pista = 'Dupla' THEN 3
                    WHEN tipo_pista = 'Múltipla' THEN 4
                    ELSE NULL
                END AS nivel_infraestrutura_num,
                (
                    COALESCE(tipo_pista = 'Simples', FALSE)
                    OR COALESCE(superficie_snv = 'N_PAV', FALSE)
                    OR COALESCE(superficie_federal_snv IN ('IMP', 'LEN', 'TRV', 'PLA'), FALSE)
                ) AS pista_menor_infraestrutura,
                arquivo_origem,
                CURRENT_TIMESTAMP AS data_carga_gold
            FROM acidentes_snv_match
            WHERE _rn = 1;
            """
        )

        out_parquet = GOLD_DIR / "fato_acidentes_infraestrutura.parquet"
        con.execute(
            f"COPY gold.fato_acidentes_infraestrutura TO '{out_parquet.as_posix()}' (FORMAT PARQUET, COMPRESSION SNAPPY);"
        )
        df_gold = con.execute("SELECT * FROM gold.fato_acidentes_infraestrutura").df()

        tracker.finish_load(
            rec,
            status="SUCCESS",
            num_linhas_lidas=total_silver_acc,
            num_linhas_gravadas=len(df_gold),
            tamanho_bytes=out_parquet.stat().st_size,
            sha256=compute_sha256(out_parquet),
            mensagem=f"Fato Gold gerada (1 linha = 1 acidente único): {len(df_gold)} registros",
        )
        return df_gold
    except Exception as exc:
        tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
        raise


def _build_resumo_localidade_fatalidade(
    con: duckdb.DuckDBPyConnection,
    tracker: MetadataTracker,
    run_id: str,
) -> pd.DataFrame:
    """Agrega fatalidade e infraestrutura da malha SNV no grão único de UF (unidade federativa)."""
    rec = tracker.start_load(
        run_id=run_id,
        fonte="Gold_Fato_Silver_SNV",
        camada="gold",
        tabela_destino="gold.resumo_localidade_fatalidade",
        arquivo_origem="gold.fato_acidentes_infraestrutura + silver.snv_trechos",
    )

    try:
        con.execute(
            """
            CREATE OR REPLACE TABLE gold.resumo_localidade_fatalidade AS
            WITH snv_mais_recente AS (
                SELECT
                    uf,
                    SUM(extensao_km) AS extensao_total_snv_km,
                    SUM(CASE WHEN superficie_federal = 'DUP' THEN extensao_km ELSE 0 END) AS extensao_duplicada_snv_km,
                    SUM(CASE WHEN superficie_federal = 'PAV' THEN extensao_km ELSE 0 END) AS extensao_simples_pav_snv_km,
                    SUM(CASE WHEN superficie = 'N_PAV' OR superficie_federal IN ('IMP', 'LEN', 'TRV', 'PLA') THEN extensao_km ELSE 0 END) AS extensao_nao_pav_snv_km
                FROM silver.snv_trechos
                WHERE versao_snv = (SELECT MAX(versao_snv) FROM silver.snv_trechos)
                  AND tipo_trecho = 'Eixo Principal'
                GROUP BY uf
            ),
            acidentes_por_uf AS (
                SELECT
                    regiao,
                    uf,
                    COUNT(*) AS total_acidentes,
                    SUM(CASE WHEN teve_obito THEN 1 ELSE 0 END) AS acidentes_fatais,
                    SUM(qtd_mortos) AS total_mortos,
                    SUM(qtd_feridos_graves) AS total_feridos_graves,
                    SUM(qtd_feridos_total) AS total_feridos,
                    SUM(CASE WHEN tipo_pista_prf = 'Simples' THEN 1 ELSE 0 END) AS acidentes_pista_simples,
                    SUM(CASE WHEN tipo_pista_prf = 'Dupla' THEN 1 ELSE 0 END) AS acidentes_pista_dupla,
                    SUM(CASE WHEN tipo_pista_prf = 'Múltipla' THEN 1 ELSE 0 END) AS acidentes_pista_multipla,
                    SUM(CASE WHEN pista_menor_infraestrutura THEN 1 ELSE 0 END) AS acidentes_menor_infra
                FROM gold.fato_acidentes_infraestrutura
                GROUP BY regiao, uf
            )
            SELECT
                a.regiao,
                a.uf,
                a.total_acidentes,
                a.acidentes_fatais,
                a.total_mortos,
                a.total_feridos_graves,
                a.total_feridos,
                ROUND(100.0 * a.acidentes_fatais / NULLIF(a.total_acidentes, 0), 2) AS taxa_fatalidade_pct,
                ROUND(100.0 * a.total_mortos / NULLIF(a.total_acidentes, 0), 2) AS mortos_por_100_acidentes,
                a.acidentes_pista_simples,
                a.acidentes_pista_dupla,
                a.acidentes_pista_multipla,
                a.acidentes_menor_infra,
                ROUND(100.0 * a.acidentes_menor_infra / NULLIF(a.total_acidentes, 0), 2) AS pct_acidentes_menor_infra,
                ROUND(s.extensao_total_snv_km, 2) AS extensao_total_snv_km,
                ROUND(s.extensao_duplicada_snv_km, 2) AS extensao_duplicada_snv_km,
                ROUND(s.extensao_simples_pav_snv_km, 2) AS extensao_simples_pav_snv_km,
                ROUND(s.extensao_nao_pav_snv_km, 2) AS extensao_nao_pav_snv_km,
                ROUND(100.0 * s.extensao_duplicada_snv_km / NULLIF(s.extensao_total_snv_km, 0), 2) AS pct_malha_duplicada_snv,
                ROUND(
                    100.0 * (s.extensao_simples_pav_snv_km + s.extensao_nao_pav_snv_km) / NULLIF(s.extensao_total_snv_km, 0),
                    2
                ) AS pct_malha_menor_infra_snv,
                CURRENT_TIMESTAMP AS data_carga_gold
            FROM acidentes_por_uf a
            LEFT JOIN snv_mais_recente s ON a.uf = s.uf
            ORDER BY taxa_fatalidade_pct DESC;
            """
        )

        out_parquet = GOLD_DIR / "resumo_localidade_fatalidade.parquet"
        con.execute(
            f"COPY gold.resumo_localidade_fatalidade TO '{out_parquet.as_posix()}' (FORMAT PARQUET, COMPRESSION SNAPPY);"
        )
        df_resumo = con.execute("SELECT * FROM gold.resumo_localidade_fatalidade").df()

        tracker.finish_load(
            rec,
            status="SUCCESS",
            num_linhas_lidas=con.execute("SELECT COUNT(*) FROM gold.fato_acidentes_infraestrutura").fetchone()[0],
            num_linhas_gravadas=len(df_resumo),
            tamanho_bytes=out_parquet.stat().st_size,
            sha256=compute_sha256(out_parquet),
            mensagem=f"Resumo por UF gerado ({len(df_resumo)} UFs)",
        )
        return df_resumo
    except Exception as exc:
        tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
        raise


def _build_resumo_rodovia_uf(
    con: duckdb.DuckDBPyConnection,
    tracker: MetadataTracker,
    run_id: str,
) -> pd.DataFrame:
    """Agrega fatalidade e infraestrutura da malha SNV no grão único de rodovia por UF (uf + br)."""
    rec = tracker.start_load(
        run_id=run_id,
        fonte="Gold_Fato_Silver_SNV",
        camada="gold",
        tabela_destino="gold.resumo_rodovia_uf",
        arquivo_origem="gold.fato_acidentes_infraestrutura + silver.snv_trechos",
    )

    try:
        con.execute(
            """
            CREATE OR REPLACE TABLE gold.resumo_rodovia_uf AS
            WITH snv_rodovia AS (
                SELECT
                    uf,
                    br,
                    SUM(extensao_km) AS extensao_total_snv_km,
                    SUM(CASE WHEN superficie_federal = 'DUP' THEN extensao_km ELSE 0 END) AS extensao_duplicada_snv_km,
                    SUM(CASE WHEN superficie_federal = 'PAV' THEN extensao_km ELSE 0 END) AS extensao_simples_pav_snv_km,
                    SUM(CASE WHEN superficie = 'N_PAV' OR superficie_federal IN ('IMP', 'LEN', 'TRV', 'PLA') THEN extensao_km ELSE 0 END) AS extensao_nao_pav_snv_km
                FROM silver.snv_trechos
                WHERE versao_snv = (SELECT MAX(versao_snv) FROM silver.snv_trechos)
                  AND tipo_trecho = 'Eixo Principal'
                GROUP BY uf, br
            ),
            acidentes_rodovia AS (
                SELECT
                    regiao,
                    uf,
                    br,
                    COUNT(*) AS total_acidentes,
                    SUM(CASE WHEN teve_obito THEN 1 ELSE 0 END) AS acidentes_fatais,
                    SUM(qtd_mortos) AS total_mortos,
                    SUM(qtd_feridos_graves) AS total_feridos_graves,
                    SUM(CASE WHEN pista_menor_infraestrutura THEN 1 ELSE 0 END) AS acidentes_menor_infra,
                    SUM(CASE WHEN em_concessao_snv THEN 1 ELSE 0 END) AS acidentes_concessao
                FROM gold.fato_acidentes_infraestrutura
                WHERE br IS NOT NULL
                GROUP BY regiao, uf, br
            )
            SELECT
                a.regiao,
                a.uf,
                a.br,
                ('BR-' || LPAD(CAST(a.br AS VARCHAR), 3, '0') || '/' || a.uf) AS rodovia_uf,
                a.total_acidentes,
                a.acidentes_fatais,
                a.total_mortos,
                a.total_feridos_graves,
                ROUND(100.0 * a.acidentes_fatais / NULLIF(a.total_acidentes, 0), 2) AS taxa_fatalidade_pct,
                ROUND(100.0 * a.total_mortos / NULLIF(a.total_acidentes, 0), 2) AS mortos_por_100_acidentes,
                a.acidentes_menor_infra,
                ROUND(100.0 * a.acidentes_menor_infra / NULLIF(a.total_acidentes, 0), 2) AS pct_acidentes_menor_infra,
                ROUND(100.0 * a.acidentes_concessao / NULLIF(a.total_acidentes, 0), 2) AS pct_acidentes_concessao,
                ROUND(s.extensao_total_snv_km, 2) AS extensao_total_snv_km,
                ROUND(s.extensao_duplicada_snv_km, 2) AS extensao_duplicada_snv_km,
                ROUND(100.0 * s.extensao_duplicada_snv_km / NULLIF(s.extensao_total_snv_km, 0), 2) AS pct_malha_duplicada_snv,
                ROUND(
                    100.0 * (s.extensao_simples_pav_snv_km + s.extensao_nao_pav_snv_km) / NULLIF(s.extensao_total_snv_km, 0),
                    2
                ) AS pct_malha_menor_infra_snv,
                CURRENT_TIMESTAMP AS data_carga_gold
            FROM acidentes_rodovia a
            LEFT JOIN snv_rodovia s ON a.uf = s.uf AND a.br = s.br
            ORDER BY a.total_acidentes DESC;
            """
        )

        out_parquet = GOLD_DIR / "resumo_rodovia_uf.parquet"
        con.execute(
            f"COPY gold.resumo_rodovia_uf TO '{out_parquet.as_posix()}' (FORMAT PARQUET, COMPRESSION SNAPPY);"
        )
        df_rodovia = con.execute("SELECT * FROM gold.resumo_rodovia_uf").df()

        tracker.finish_load(
            rec,
            status="SUCCESS",
            num_linhas_lidas=con.execute("SELECT COUNT(*) FROM gold.fato_acidentes_infraestrutura").fetchone()[0],
            num_linhas_gravadas=len(df_rodovia),
            tamanho_bytes=out_parquet.stat().st_size,
            sha256=compute_sha256(out_parquet),
            mensagem=f"Resumo por rodovia BR/UF gerado ({len(df_rodovia)} rodovias)",
        )
        return df_rodovia
    except Exception as exc:
        tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
        raise


def run_gold(*, run_id: str | None = None, tracker: MetadataTracker | None = None) -> dict[str, int]:
    """Constrói as tabelas da camada Gold e sincroniza com o Supabase Postgres se configurado."""
    ensure_directories()
    run_id = run_id or new_run_id()
    tracker = tracker or MetadataTracker()

    with duckdb.connect(str(DUCKDB_PATH)) as con:
        df_fato = _build_fato_acidentes_infraestrutura(con, tracker, run_id)
        df_uf = _build_resumo_localidade_fatalidade(con, tracker, run_id)
        df_rod = _build_resumo_rodovia_uf(con, tracker, run_id)

    if is_supabase_db_configured():
        conn = get_pg_connection()
        if conn is not None:
            try:
                load_dataframe_to_postgres(conn, df_fato, "gold", "fato_acidentes_infraestrutura", mode="replace")
                load_dataframe_to_postgres(conn, df_uf, "gold", "resumo_localidade_fatalidade", mode="replace")
                load_dataframe_to_postgres(conn, df_rod, "gold", "resumo_rodovia_uf", mode="replace")
            finally:
                conn.close()

    tracker.sync_to_supabase()
    return {
        "gold.fato_acidentes_infraestrutura": len(df_fato),
        "gold.resumo_localidade_fatalidade": len(df_uf),
        "gold.resumo_rodovia_uf": len(df_rod),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Constrói a camada Gold (pronta para análise SQL).")
    parser.parse_args()
    counts = run_gold()
    for table_name, rows in counts.items():
        print(f"{table_name}: {rows} linhas gravadas.")


if __name__ == "__main__":
    main()
