"""Integração com Supabase Storage (Raw/Bronze) e Supabase PostgreSQL (Metadata/Silver/Gold)."""

from __future__ import annotations

import io
from pathlib import Path
from typing import Iterable

import pandas as pd
import psycopg
from supabase import Client, create_client

from src.config import (
    SUPABASE_SERVICE_ROLE_KEY,
    SUPABASE_STORAGE_BUCKET,
    SUPABASE_URL,
    get_supabase_db_url,
    is_supabase_db_configured,
    is_supabase_storage_configured,
)

_PG_NULL_TOKEN = "__PG_NULL__"


def get_supabase_client() -> Client | None:
    """Cria o cliente oficial do Supabase se URL e service_role estiverem configurados."""
    if not is_supabase_storage_configured():
        return None
    return create_client(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY)


def ensure_storage_bucket(client: Client, bucket_name: str = SUPABASE_STORAGE_BUCKET) -> None:
    """Cria o bucket no Supabase Storage caso ainda não exista."""
    existing = {b.name for b in client.storage.list_buckets()}
    if bucket_name not in existing:
        client.storage.create_bucket(bucket_name, options={"public": False})


def upload_file_to_storage(
    local_path: Path,
    remote_path: str,
    *,
    client: Client | None = None,
    bucket_name: str = SUPABASE_STORAGE_BUCKET,
    overwrite: bool = True,
) -> bool:
    """Envia um arquivo local (Raw ou Bronze) para o Supabase Storage."""
    if client is None:
        client = get_supabase_client()
    if client is None:
        return False

    ensure_storage_bucket(client, bucket_name)
    remote_key = remote_path.lstrip("/").replace("\\", "/")
    content_type = "application/octet-stream"
    if local_path.suffix.lower() == ".csv":
        content_type = "text/csv"

    with local_path.open("rb") as fh:
        client.storage.from_(bucket_name).upload(
            path=remote_key,
            file=fh,
            file_options={
                "content-type": content_type,
                "upsert": "true" if overwrite else "false",
            },
        )
    return True


def get_pg_connection() -> psycopg.Connection | None:
    """Abre conexão PostgreSQL com o Supabase quando configurada no .env."""
    db_url = get_supabase_db_url()
    if not db_url:
        return None
    return psycopg.connect(db_url, autocommit=False)


def ensure_pg_schemas(conn: psycopg.Connection, schemas: Iterable[str] = ("metadata", "silver", "gold")) -> None:
    """Garante os schemas do Data Lake no PostgreSQL."""
    with conn.cursor() as cur:
        for schema in schemas:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}";')
    conn.commit()


def _pandas_dtype_to_pg(series: pd.Series) -> str:
    dtype = series.dtype
    if pd.api.types.is_bool_dtype(dtype):
        return "BOOLEAN"
    if series.name in {"data_ocorrencia", "data_acidente"} or str(dtype) == "date32[day][pyarrow]":
        return "DATE"
    if str(dtype) in {"int32", "Int32"}:
        return "INTEGER"
    if pd.api.types.is_integer_dtype(dtype):
        return "BIGINT"
    if pd.api.types.is_float_dtype(dtype):
        return "DOUBLE PRECISION"
    if pd.api.types.is_datetime64_any_dtype(dtype):
        return "TIMESTAMPTZ"
    return "TEXT"


def load_dataframe_to_postgres(
    conn: psycopg.Connection,
    df: pd.DataFrame,
    schema: str,
    table: str,
    *,
    mode: str = "replace",
    chunk_size: int = 50_000,
) -> int:
    """Carrega um DataFrame Pandas para o Supabase PostgreSQL usando COPY em streaming."""
    if not is_supabase_db_configured():
        return 0

    ensure_pg_schemas(conn, (schema,))
    col_defs = ", ".join(f'"{col}" {_pandas_dtype_to_pg(df[col])}' for col in df.columns)
    cols_quoted = ", ".join(f'"{col}"' for col in df.columns)

    with conn.cursor() as cur:
        if mode == "replace":
            cur.execute(f'DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE;')
            cur.execute(f'CREATE TABLE "{schema}"."{table}" ({col_defs});')
        else:
            cur.execute(f'CREATE TABLE IF NOT EXISTS "{schema}"."{table}" ({col_defs});')

        total_rows = len(df)
        for start in range(0, total_rows, chunk_size):
            chunk = df.iloc[start : start + chunk_size].copy()
            for col in chunk.columns:
                if pd.api.types.is_datetime64_any_dtype(chunk[col]):
                    if col in {"data_ocorrencia", "data_acidente"}:
                        chunk[col] = chunk[col].dt.strftime("%Y-%m-%d")
                    else:
                        chunk[col] = chunk[col].dt.strftime("%Y-%m-%d %H:%M:%S%z")
            buf = io.StringIO()
            chunk.to_csv(buf, index=False, header=False, na_rep=_PG_NULL_TOKEN)
            copy_sql = (
                f'COPY "{schema}"."{table}" ({cols_quoted}) '
                f"FROM STDIN WITH (FORMAT CSV, NULL '{_PG_NULL_TOKEN}')"
            )
            with cur.copy(copy_sql) as copy:
                copy.write(buf.getvalue())

    conn.commit()
    return total_rows
