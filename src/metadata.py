"""Controle de metadados de cargas (etl_loads) em DuckDB local e Supabase PostgreSQL."""

from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from src.config import DUCKDB_PATH, METADATA_DIR, ensure_directories, is_supabase_db_configured
from src.storage import ensure_pg_schemas, get_pg_connection, load_dataframe_to_postgres

ETL_LOADS_COLUMNS = [
    "load_id",
    "run_id",
    "fonte",
    "camada",
    "tabela_destino",
    "arquivo_origem",
    "tamanho_bytes",
    "sha256",
    "data_hora_inicio",
    "data_hora_fim",
    "duracao_segundos",
    "num_linhas_lidas",
    "num_linhas_gravadas",
    "status",
    "mensagem",
]


def compute_sha256(path: Path) -> str:
    """Calcula SHA-256 em streaming para rastrear integridade do arquivo bruto."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for block in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def new_run_id() -> str:
    """Gera identificador único de execução do pipeline."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"run_{ts}_{uuid.uuid4().hex[:8]}"


class MetadataTracker:
    """Registra eventos de ingestão e transformação na tabela metadata.etl_loads."""

    def __init__(self, duckdb_path: Path = DUCKDB_PATH) -> None:
        ensure_directories()
        self.duckdb_path = duckdb_path
        self._init_local_table()

    def _connect_duckdb(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.duckdb_path))

    def _init_local_table(self) -> None:
        with self._connect_duckdb() as con:
            con.execute("CREATE SCHEMA IF NOT EXISTS metadata;")
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS metadata.etl_loads (
                    load_id VARCHAR PRIMARY KEY,
                    run_id VARCHAR,
                    fonte VARCHAR,
                    camada VARCHAR,
                    tabela_destino VARCHAR,
                    arquivo_origem VARCHAR,
                    tamanho_bytes BIGINT,
                    sha256 VARCHAR,
                    data_hora_inicio TIMESTAMPTZ,
                    data_hora_fim TIMESTAMPTZ,
                    duracao_segundos DOUBLE,
                    num_linhas_lidas BIGINT,
                    num_linhas_gravadas BIGINT,
                    status VARCHAR,
                    mensagem VARCHAR
                );
                """
            )

    @staticmethod
    def start_load(
        run_id: str,
        fonte: str,
        camada: str,
        tabela_destino: str,
        arquivo_origem: str,
    ) -> dict[str, Any]:
        """Cria um registro inicial de carga antes da execução da tarefa."""
        return {
            "load_id": str(uuid.uuid4()),
            "run_id": run_id,
            "fonte": fonte,
            "camada": camada,
            "tabela_destino": tabela_destino,
            "arquivo_origem": arquivo_origem,
            "tamanho_bytes": None,
            "sha256": None,
            "data_hora_inicio": datetime.now(timezone.utc),
            "data_hora_fim": None,
            "duracao_segundos": None,
            "num_linhas_lidas": 0,
            "num_linhas_gravadas": 0,
            "status": "RUNNING",
            "mensagem": "",
        }

    def finish_load(
        self,
        record: dict[str, Any],
        *,
        status: str,
        num_linhas_lidas: int = 0,
        num_linhas_gravadas: int = 0,
        tamanho_bytes: int | None = None,
        sha256: str | None = None,
        mensagem: str = "",
    ) -> dict[str, Any]:
        """Finaliza e persiste o registro de carga na tabela metadata.etl_loads."""
        end_ts = datetime.now(timezone.utc)
        start_ts = record["data_hora_inicio"]
        record.update(
            {
                "tamanho_bytes": tamanho_bytes,
                "sha256": sha256,
                "data_hora_fim": end_ts,
                "duracao_segundos": round((end_ts - start_ts).total_seconds(), 3),
                "num_linhas_lidas": int(num_linhas_lidas),
                "num_linhas_gravadas": int(num_linhas_gravadas),
                "status": status,
                "mensagem": mensagem[:1000],
            }
        )
        self._persist_record(record)
        return record

    def _persist_record(self, record: dict[str, Any]) -> None:
        df_rec = pd.DataFrame([record], columns=ETL_LOADS_COLUMNS)
        with self._connect_duckdb() as con:
            con.register("_tmp_etl_rec", df_rec)
            con.execute(
                """
                INSERT INTO metadata.etl_loads
                SELECT * FROM _tmp_etl_rec;
                """
            )
            con.execute(
                f"""
                COPY (SELECT * FROM metadata.etl_loads ORDER BY data_hora_inicio)
                TO '{(METADATA_DIR / "etl_loads.parquet").as_posix()}' (FORMAT PARQUET);
                """
            )
            con.execute(
                f"""
                COPY (SELECT * FROM metadata.etl_loads ORDER BY data_hora_inicio)
                TO '{(METADATA_DIR / "etl_loads.csv").as_posix()}' (HEADER, DELIMITER ',');
                """
            )

    def read_all(self) -> pd.DataFrame:
        """Retorna todo o histórico de cargas registrado localmente."""
        with self._connect_duckdb() as con:
            return con.execute("SELECT * FROM metadata.etl_loads ORDER BY data_hora_inicio").df()

    def sync_to_supabase(self) -> int:
        """Sincroniza a tabela de controle metadata.etl_loads para o PostgreSQL do Supabase."""
        if not is_supabase_db_configured():
            return 0
        df = self.read_all()
        conn = get_pg_connection()
        if conn is None:
            return 0
        try:
            ensure_pg_schemas(conn, ("metadata",))
            return load_dataframe_to_postgres(conn, df, "metadata", "etl_loads", mode="replace")
        finally:
            conn.close()
