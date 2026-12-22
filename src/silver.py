"""Camada Silver (Tratada): padronização de nomes, tipagem correta, tratamento de nulos e deduplicação."""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import duckdb
import pandas as pd

from src.config import (
    BRONZE_DIR,
    DUCKDB_PATH,
    SILVER_DIR,
    ensure_directories,
    is_supabase_db_configured,
)
from src.metadata import MetadataTracker, compute_sha256, new_run_id
from src.storage import get_pg_connection, load_dataframe_to_postgres

REGIOES_SQL_CASE = """
CASE UPPER(TRIM(uf))
    WHEN 'AC' THEN 'Norte' WHEN 'AP' THEN 'Norte' WHEN 'AM' THEN 'Norte'
    WHEN 'PA' THEN 'Norte' WHEN 'RO' THEN 'Norte' WHEN 'RR' THEN 'Norte' WHEN 'TO' THEN 'Norte'
    WHEN 'AL' THEN 'Nordeste' WHEN 'BA' THEN 'Nordeste' WHEN 'CE' THEN 'Nordeste'
    WHEN 'MA' THEN 'Nordeste' WHEN 'PB' THEN 'Nordeste' WHEN 'PE' THEN 'Nordeste'
    WHEN 'PI' THEN 'Nordeste' WHEN 'RN' THEN 'Nordeste' WHEN 'SE' THEN 'Nordeste'
    WHEN 'DF' THEN 'Centro-Oeste' WHEN 'GO' THEN 'Centro-Oeste'
    WHEN 'MT' THEN 'Centro-Oeste' WHEN 'MS' THEN 'Centro-Oeste'
    WHEN 'ES' THEN 'Sudeste' WHEN 'MG' THEN 'Sudeste' WHEN 'RJ' THEN 'Sudeste' WHEN 'SP' THEN 'Sudeste'
    WHEN 'PR' THEN 'Sul' WHEN 'RS' THEN 'Sul' WHEN 'SC' THEN 'Sul'
    ELSE 'Não Informada'
END
"""


def _build_silver_acidentes(
    con: duckdb.DuckDBPyConnection,
    tracker: MetadataTracker,
    run_id: str,
) -> pd.DataFrame:
    """Padroniza e consolida datatran*.parquet e acidentes*.parquet no grão único de acidente."""
    prf_parquets = sorted((BRONZE_DIR / "prf").glob("*.parquet"))
    if not prf_parquets:
        raise FileNotFoundError(f"Nenhum arquivo Parquet encontrado em {BRONZE_DIR / 'prf'}.")

    datatran_files = [p.as_posix() for p in prf_parquets if p.stem.lower().startswith("datatran")]
    acidentes_files = [p.as_posix() for p in prf_parquets if p.stem.lower().startswith("acidentes")]

    rec = tracker.start_load(
        run_id=run_id,
        fonte="Bronze_PRF",
        camada="silver",
        tabela_destino="silver.acidentes",
        arquivo_origem=", ".join(p.name for p in prf_parquets),
    )

    try:
        union_parts: list[str] = []
        total_read_rows = 0

        if datatran_files:
            files_sql = ", ".join(f"'{f}'" for f in datatran_files)
            total_read_rows += con.execute(f"SELECT COUNT(*) FROM read_parquet([{files_sql}])").fetchone()[0]
            union_parts.append(
                f"""
                SELECT
                    TRY_CAST(NULLIF(TRIM(id), '') AS BIGINT) AS acidente_id,
                    TRY_CAST(NULLIF(TRIM(data_inversa), '') AS DATE) AS data_ocorrencia,
                    NULLIF(TRIM(horario), '') AS horario,
                    LOWER(NULLIF(TRIM(dia_semana), '')) AS dia_semana,
                    UPPER(NULLIF(TRIM(uf), '')) AS uf,
                    {REGIOES_SQL_CASE} AS regiao,
                    TRY_CAST(TRY_CAST(REPLACE(NULLIF(TRIM(br), ''), ',', '.') AS DOUBLE) AS INTEGER) AS br,
                    TRY_CAST(REPLACE(NULLIF(TRIM(km), ''), ',', '.') AS DOUBLE) AS km,
                    UPPER(NULLIF(TRIM(municipio), '')) AS municipio,
                    NULLIF(TRIM(causa_acidente), '') AS causa_acidente,
                    NULLIF(TRIM(tipo_acidente), '') AS tipo_acidente,
                    COALESCE(NULLIF(TRIM(classificacao_acidente), ''), 'Não Informado') AS classificacao_acidente,
                    NULLIF(TRIM(fase_dia), '') AS fase_dia,
                    NULLIF(TRIM(sentido_via), '') AS sentido_via,
                    NULLIF(TRIM(condicao_metereologica), '') AS condicao_meteorologica,
                    COALESCE(NULLIF(TRIM(tipo_pista), ''), 'Não Informado') AS tipo_pista,
                    NULLIF(TRIM(tracado_via), '') AS tracado_via,
                    NULLIF(TRIM(uso_solo), '') AS uso_solo,
                    COALESCE(TRY_CAST(NULLIF(TRIM(pessoas), '') AS INTEGER), 0) AS qtd_pessoas,
                    COALESCE(TRY_CAST(NULLIF(TRIM(mortos), '') AS INTEGER), 0) AS qtd_mortos,
                    COALESCE(TRY_CAST(NULLIF(TRIM(feridos_leves), '') AS INTEGER), 0) AS qtd_feridos_leves,
                    COALESCE(TRY_CAST(NULLIF(TRIM(feridos_graves), '') AS INTEGER), 0) AS qtd_feridos_graves,
                    COALESCE(TRY_CAST(NULLIF(TRIM(ilesos), '') AS INTEGER), 0) AS qtd_ilesos,
                    COALESCE(TRY_CAST(NULLIF(TRIM(ignorados), '') AS INTEGER), 0) AS qtd_ignorados,
                    COALESCE(TRY_CAST(NULLIF(TRIM(feridos), '') AS INTEGER), 0) AS qtd_feridos,
                    COALESCE(TRY_CAST(NULLIF(TRIM(veiculos), '') AS INTEGER), 0) AS qtd_veiculos,
                    TRY_CAST(REPLACE(NULLIF(TRIM(latitude), ''), ',', '.') AS DOUBLE) AS latitude,
                    TRY_CAST(REPLACE(NULLIF(TRIM(longitude), ''), ',', '.') AS DOUBLE) AS longitude,
                    NULLIF(TRIM(regional), '') AS regional,
                    NULLIF(TRIM(delegacia), '') AS delegacia,
                    NULLIF(TRIM(uop), '') AS uop,
                    _source_file AS arquivo_origem,
                    TRY_CAST(_ingested_at AS TIMESTAMPTZ) AS data_carga_bronze
                FROM read_parquet([{files_sql}])
                """
            )

        if acidentes_files:
            # Nos arquivos acidentesYYYY.csv cada linha é uma pessoa/veículo envolvido:
            # agregamos para o grão único de acidente_id antes de unir com datatran.
            files_sql = ", ".join(f"'{f}'" for f in acidentes_files)
            total_read_rows += con.execute(f"SELECT COUNT(*) FROM read_parquet([{files_sql}])").fetchone()[0]
            union_parts.append(
                f"""
                SELECT
                    TRY_CAST(NULLIF(TRIM(id), '') AS BIGINT) AS acidente_id,
                    TRY_CAST(NULLIF(TRIM(ANY_VALUE(data_inversa)), '') AS DATE) AS data_ocorrencia,
                    NULLIF(TRIM(ANY_VALUE(horario)), '') AS horario,
                    LOWER(NULLIF(TRIM(ANY_VALUE(dia_semana)), '')) AS dia_semana,
                    UPPER(NULLIF(TRIM(ANY_VALUE(uf)), '')) AS uf,
                    CASE UPPER(TRIM(ANY_VALUE(uf)))
                        WHEN 'AC' THEN 'Norte' WHEN 'AP' THEN 'Norte' WHEN 'AM' THEN 'Norte'
                        WHEN 'PA' THEN 'Norte' WHEN 'RO' THEN 'Norte' WHEN 'RR' THEN 'Norte' WHEN 'TO' THEN 'Norte'
                        WHEN 'AL' THEN 'Nordeste' WHEN 'BA' THEN 'Nordeste' WHEN 'CE' THEN 'Nordeste'
                        WHEN 'MA' THEN 'Nordeste' WHEN 'PB' THEN 'Nordeste' WHEN 'PE' THEN 'Nordeste'
                        WHEN 'PI' THEN 'Nordeste' WHEN 'RN' THEN 'Nordeste' WHEN 'SE' THEN 'Nordeste'
                        WHEN 'DF' THEN 'Centro-Oeste' WHEN 'GO' THEN 'Centro-Oeste'
                        WHEN 'MT' THEN 'Centro-Oeste' WHEN 'MS' THEN 'Centro-Oeste'
                        WHEN 'ES' THEN 'Sudeste' WHEN 'MG' THEN 'Sudeste' WHEN 'RJ' THEN 'Sudeste' WHEN 'SP' THEN 'Sudeste'
                        WHEN 'PR' THEN 'Sul' WHEN 'RS' THEN 'Sul' WHEN 'SC' THEN 'Sul'
                        ELSE 'Não Informada'
                    END AS regiao,
                    TRY_CAST(TRY_CAST(REPLACE(NULLIF(TRIM(ANY_VALUE(br)), ''), ',', '.') AS DOUBLE) AS INTEGER) AS br,
                    TRY_CAST(REPLACE(NULLIF(TRIM(ANY_VALUE(km)), ''), ',', '.') AS DOUBLE) AS km,
                    UPPER(NULLIF(TRIM(ANY_VALUE(municipio)), '')) AS municipio,
                    NULLIF(TRIM(ANY_VALUE(causa_acidente)), '') AS causa_acidente,
                    NULLIF(TRIM(ANY_VALUE(tipo_acidente)), '') AS tipo_acidente,
                    COALESCE(NULLIF(TRIM(ANY_VALUE(classificacao_acidente)), ''), 'Não Informado') AS classificacao_acidente,
                    NULLIF(TRIM(ANY_VALUE(fase_dia)), '') AS fase_dia,
                    NULLIF(TRIM(ANY_VALUE(sentido_via)), '') AS sentido_via,
                    NULLIF(TRIM(ANY_VALUE(condicao_metereologica)), '') AS condicao_meteorologica,
                    COALESCE(NULLIF(TRIM(ANY_VALUE(tipo_pista)), ''), 'Não Informado') AS tipo_pista,
                    NULLIF(TRIM(ANY_VALUE(tracado_via)), '') AS tracado_via,
                    NULLIF(TRIM(ANY_VALUE(uso_solo)), '') AS uso_solo,
                    COUNT(DISTINCT CASE WHEN TRY_CAST(pesid AS BIGINT) > 0 THEN TRY_CAST(pesid AS BIGINT) END)::INTEGER AS qtd_pessoas,
                    COALESCE(SUM(TRY_CAST(NULLIF(TRIM(mortos), '') AS INTEGER)), 0)::INTEGER AS qtd_mortos,
                    COALESCE(SUM(TRY_CAST(NULLIF(TRIM(feridos_leves), '') AS INTEGER)), 0)::INTEGER AS qtd_feridos_leves,
                    COALESCE(SUM(TRY_CAST(NULLIF(TRIM(feridos_graves), '') AS INTEGER)), 0)::INTEGER AS qtd_feridos_graves,
                    COALESCE(SUM(TRY_CAST(NULLIF(TRIM(ilesos), '') AS INTEGER)), 0)::INTEGER AS qtd_ilesos,
                    COUNT(DISTINCT CASE
                        WHEN TRY_CAST(pesid AS BIGINT) > 0
                         AND COALESCE(NULLIF(TRIM(estado_fisico), ''), 'Não Informado') IN ('Não Informado', 'Ignorado')
                        THEN TRY_CAST(pesid AS BIGINT)
                    END)::INTEGER AS qtd_ignorados,
                    COALESCE(
                        SUM(
                            COALESCE(TRY_CAST(NULLIF(TRIM(feridos_leves), '') AS INTEGER), 0)
                            + COALESCE(TRY_CAST(NULLIF(TRIM(feridos_graves), '') AS INTEGER), 0)
                        ),
                        0
                    )::INTEGER AS qtd_feridos,
                    COUNT(DISTINCT CASE WHEN TRY_CAST(id_veiculo AS BIGINT) > 0 THEN TRY_CAST(id_veiculo AS BIGINT) END)::INTEGER AS qtd_veiculos,
                    TRY_CAST(REPLACE(NULLIF(TRIM(ANY_VALUE(latitude)), ''), ',', '.') AS DOUBLE) AS latitude,
                    TRY_CAST(REPLACE(NULLIF(TRIM(ANY_VALUE(longitude)), ''), ',', '.') AS DOUBLE) AS longitude,
                    NULLIF(TRIM(ANY_VALUE(regional)), '') AS regional,
                    NULLIF(TRIM(ANY_VALUE(delegacia)), '') AS delegacia,
                    NULLIF(TRIM(ANY_VALUE(uop)), '') AS uop,
                    ANY_VALUE(_source_file) AS arquivo_origem,
                    MAX(TRY_CAST(_ingested_at AS TIMESTAMPTZ)) AS data_carga_bronze
                FROM read_parquet([{files_sql}])
                GROUP BY TRY_CAST(NULLIF(TRIM(id), '') AS BIGINT)
                """
            )

        combined_sql = "\nUNION ALL\n".join(union_parts)
        con.execute("CREATE SCHEMA IF NOT EXISTS silver;")
        con.execute(
            f"""
            CREATE OR REPLACE TABLE silver.acidentes AS
            WITH unificado AS (
                {combined_sql}
            ),
            dedup AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY acidente_id
                        ORDER BY data_ocorrencia DESC NULLS LAST, arquivo_origem DESC
                    ) AS _rn
                FROM unificado
                WHERE acidente_id IS NOT NULL
                  AND data_ocorrencia IS NOT NULL
            )
            SELECT
                acidente_id,
                data_ocorrencia,
                EXTRACT(YEAR FROM data_ocorrencia)::INTEGER AS ano_ocorrencia,
                EXTRACT(MONTH FROM data_ocorrencia)::INTEGER AS mes_ocorrencia,
                (EXTRACT(YEAR FROM data_ocorrencia)::INTEGER * 100 + EXTRACT(MONTH FROM data_ocorrencia)::INTEGER) AS ano_mes_ocorrencia,
                horario,
                dia_semana,
                uf,
                regiao,
                br,
                km,
                municipio,
                causa_acidente,
                tipo_acidente,
                classificacao_acidente,
                (qtd_mortos > 0) AS teve_obito,
                fase_dia,
                sentido_via,
                condicao_meteorologica,
                tipo_pista,
                tracado_via,
                uso_solo,
                qtd_pessoas,
                qtd_mortos,
                qtd_feridos_leves,
                qtd_feridos_graves,
                qtd_ilesos,
                qtd_ignorados,
                qtd_feridos,
                qtd_veiculos,
                CASE WHEN latitude BETWEEN -35.0 AND 6.0 THEN latitude ELSE NULL END AS latitude,
                CASE WHEN longitude BETWEEN -75.0 AND -28.0 THEN longitude ELSE NULL END AS longitude,
                regional,
                delegacia,
                uop,
                arquivo_origem,
                data_carga_bronze,
                CURRENT_TIMESTAMP AS data_carga_silver
            FROM dedup
            WHERE _rn = 1;
            """
        )

        out_parquet = SILVER_DIR / "acidentes.parquet"
        con.execute(f"COPY silver.acidentes TO '{out_parquet.as_posix()}' (FORMAT PARQUET, COMPRESSION SNAPPY);")
        df_silver = con.execute("SELECT * FROM silver.acidentes").df()

        tracker.finish_load(
            rec,
            status="SUCCESS",
            num_linhas_lidas=total_read_rows,
            num_linhas_gravadas=len(df_silver),
            tamanho_bytes=out_parquet.stat().st_size,
            sha256=compute_sha256(out_parquet),
            mensagem=f"Consolidado e deduplicado para {len(df_silver)} acidentes únicos",
        )
        return df_silver
    except Exception as exc:
        tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
        raise


def _parse_snv_version(filename: str) -> tuple[int, str]:
    match = re.search(r"SNV_(\d{6})([A-Za-z]*)", filename)
    if not match:
        raise ValueError(f"Não foi possível extrair a versão do nome do arquivo SNV: {filename}")
    yyyymm = int(match.group(1))
    label = f"{match.group(1)}{match.group(2)}"
    return yyyymm, label


def _clean_nullable_str(series: pd.Series, *, upper: bool = False) -> pd.Series:
    cleaned = series.astype(str).str.strip()
    cleaned = cleaned.replace({"": pd.NA, "-": pd.NA, "nan": pd.NA, "None": pd.NA, "NaN": pd.NA})
    if upper:
        cleaned = cleaned.str.upper()
    return cleaned


def _parse_br_decimal(series: pd.Series) -> pd.Series:
    txt = series.astype(str).str.strip().str.replace(",", ".", regex=False)
    return pd.to_numeric(txt, errors="coerce")


def _build_silver_snv(
    con: duckdb.DuckDBPyConnection,
    tracker: MetadataTracker,
    run_id: str,
) -> pd.DataFrame:
    """Padroniza os 26 arquivos do SNV/DNIT (colunas, tipos, versões) e remove duplicatas."""
    snv_parquets = sorted((BRONZE_DIR / "snv").glob("*.parquet"))
    if not snv_parquets:
        raise FileNotFoundError(f"Nenhum arquivo Parquet encontrado em {BRONZE_DIR / 'snv'}.")

    rec = tracker.start_load(
        run_id=run_id,
        fonte="Bronze_SNV",
        camada="silver",
        tabela_destino="silver.snv_trechos",
        arquivo_origem=f"{len(snv_parquets)} arquivos SNV (*.parquet)",
    )

    try:
        frames: list[pd.DataFrame] = []
        total_read_rows = 0

        for pq_path in snv_parquets:
            df = pd.read_parquet(pq_path)
            total_read_rows += len(df)
            # Remove espaços extras dos nomes de colunas (ex.: 'UF ')
            df.columns = [str(c).strip() for c in df.columns]

            versao_num, versao_label = _parse_snv_version(pq_path.stem)
            obras_col = "Obras" if "Obras" in df.columns else ("OBRAS" if "OBRAS" in df.columns else None)

            standardized = pd.DataFrame(
                {
                    "versao_snv": versao_num,
                    "versao_snv_label": versao_label,
                    "br": _parse_br_decimal(df["BR"]).astype("Int64"),
                    "uf": _clean_nullable_str(df["UF"], upper=True),
                    "tipo_trecho": _clean_nullable_str(df["Tipo de trecho"]),
                    "desc_coinc": _clean_nullable_str(df["Desc Coinc"]) if "Desc Coinc" in df.columns else pd.NA,
                    "codigo_snv": _clean_nullable_str(df["Código"], upper=True),
                    "local_inicio": _clean_nullable_str(df["Local de Início"]),
                    "local_fim": _clean_nullable_str(df["Local de Fim"]),
                    "km_inicial": _parse_br_decimal(df["km inicial"]),
                    "km_final": _parse_br_decimal(df["km final"]),
                    "extensao_km": _parse_br_decimal(df["Extensão"]),
                    "superficie_federal": _clean_nullable_str(df["Superfície Federal"], upper=True),
                    "obras": _clean_nullable_str(df[obras_col], upper=True) if obras_col else pd.NA,
                    "federal_coincidente": _clean_nullable_str(df["Federal Coincidente"]),
                    "administracao": _clean_nullable_str(df["Administração"]),
                    "ato_legal": _clean_nullable_str(df["Ato legal"]),
                    "estadual_coincidente": _clean_nullable_str(df["Estadual Coincidente"]),
                    "superficie_est_coincidente": _clean_nullable_str(df["Superfície Est. Coincidente"], upper=True),
                    "jurisdicao": _clean_nullable_str(df["Jurisdição"]),
                    "superficie": _clean_nullable_str(df["Superfície"], upper=True),
                    "unidade_local": _clean_nullable_str(df["Unidade Local"]),
                    "arquivo_origem": df["_source_file"].astype(str),
                    "data_carga_bronze": pd.to_datetime(df["_ingested_at"], utc=True, errors="coerce"),
                }
            )
            frames.append(standardized)

        df_all = pd.concat(frames, ignore_index=True)
        # Remove registros inválidos sem chave básica e deduplica por versão/código/trecho/km
        df_all = df_all.dropna(subset=["br", "uf", "codigo_snv", "km_inicial", "km_final"]).copy()
        df_all = df_all.drop_duplicates(
            subset=["versao_snv", "codigo_snv", "tipo_trecho", "km_inicial", "km_final"],
            keep="first",
        ).reset_index(drop=True)

        con.execute("CREATE SCHEMA IF NOT EXISTS silver;")
        con.register("_tmp_snv_silver", df_all)
        con.execute(
            f"""
            CREATE OR REPLACE TABLE silver.snv_trechos AS
            SELECT
                versao_snv::INTEGER AS versao_snv,
                versao_snv_label::VARCHAR AS versao_snv_label,
                br::INTEGER AS br,
                uf::VARCHAR AS uf,
                {REGIOES_SQL_CASE} AS regiao,
                tipo_trecho::VARCHAR AS tipo_trecho,
                desc_coinc::VARCHAR AS desc_coinc,
                codigo_snv::VARCHAR AS codigo_snv,
                local_inicio::VARCHAR AS local_inicio,
                local_fim::VARCHAR AS local_fim,
                km_inicial::DOUBLE AS km_inicial,
                km_final::DOUBLE AS km_final,
                extensao_km::DOUBLE AS extensao_km,
                superficie_federal::VARCHAR AS superficie_federal,
                obras::VARCHAR AS obras,
                (obras IS NOT NULL) AS em_obras,
                federal_coincidente::VARCHAR AS federal_coincidente,
                administracao::VARCHAR AS administracao,
                ato_legal::VARCHAR AS ato_legal,
                estadual_coincidente::VARCHAR AS estadual_coincidente,
                superficie_est_coincidente::VARCHAR AS superficie_est_coincidente,
                jurisdicao::VARCHAR AS jurisdicao,
                superficie::VARCHAR AS superficie,
                unidade_local::VARCHAR AS unidade_local,
                arquivo_origem::VARCHAR AS arquivo_origem,
                data_carga_bronze::TIMESTAMPTZ AS data_carga_bronze,
                CURRENT_TIMESTAMP AS data_carga_silver
            FROM _tmp_snv_silver;
            """
        )

        out_parquet = SILVER_DIR / "snv_trechos.parquet"
        con.execute(f"COPY silver.snv_trechos TO '{out_parquet.as_posix()}' (FORMAT PARQUET, COMPRESSION SNAPPY);")
        df_silver = con.execute("SELECT * FROM silver.snv_trechos").df()

        tracker.finish_load(
            rec,
            status="SUCCESS",
            num_linhas_lidas=total_read_rows,
            num_linhas_gravadas=len(df_silver),
            tamanho_bytes=out_parquet.stat().st_size,
            sha256=compute_sha256(out_parquet),
            mensagem=f"Padronizados {len(df_silver)} trechos em 26 versões do SNV",
        )
        return df_silver
    except Exception as exc:
        tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
        raise


def run_silver(*, run_id: str | None = None, tracker: MetadataTracker | None = None) -> dict[str, int]:
    """Executa todas as transformações da camada Silver e envia ao Supabase Postgres se configurado."""
    ensure_directories()
    run_id = run_id or new_run_id()
    tracker = tracker or MetadataTracker()

    with duckdb.connect(str(DUCKDB_PATH)) as con:
        df_acidentes = _build_silver_acidentes(con, tracker, run_id)
        df_snv = _build_silver_snv(con, tracker, run_id)

    if is_supabase_db_configured():
        conn = get_pg_connection()
        if conn is not None:
            try:
                load_dataframe_to_postgres(conn, df_acidentes, "silver", "acidentes", mode="replace")
                load_dataframe_to_postgres(conn, df_snv, "silver", "snv_trechos", mode="replace")
            finally:
                conn.close()

    tracker.sync_to_supabase()
    return {
        "silver.acidentes": len(df_acidentes),
        "silver.snv_trechos": len(df_snv),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Constrói a camada Silver (limpa, tipada e sem duplicatas).")
    parser.parse_args()
    counts = run_silver()
    for table_name, rows in counts.items():
        print(f"{table_name}: {rows} linhas gravadas.")


if __name__ == "__main__":
    main()
