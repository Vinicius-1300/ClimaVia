"""Executa as consultas SQL da camada Gold (no Supabase PostgreSQL se configurado, ou DuckDB local)."""

from __future__ import annotations

import argparse
import re
from pathlib import Path

import duckdb
import pandas as pd

from src.config import BASE_DIR, DUCKDB_PATH, is_supabase_db_configured
from src.storage import get_pg_connection

SQL_FILE = BASE_DIR / "sql" / "queries_gold.sql"


def _parse_named_queries(sql_path: Path) -> list[tuple[str, str]]:
    """Separa blocos de consulta marcados por `-- [Qn] Título`."""
    content = sql_path.read_text(encoding="utf-8")
    pattern = re.compile(r"^--\s*\[(Q\d+)\]\s*(.+)$", re.MULTILINE)
    matches = list(pattern.finditer(content))
    queries: list[tuple[str, str]] = []
    for idx, m in enumerate(matches):
        code = m.group(1)
        title = m.group(2).strip()
        start = m.end()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(content)
        sql_block = content[start:end].strip().rstrip(";")
        queries.append((f"[{code}] {title}", sql_block))
    return queries


def run_queries(*, target: str = "auto") -> list[tuple[str, pd.DataFrame]]:
    """Executa todas as queries da camada Gold e imprime os resultados tabulados."""
    queries = _parse_named_queries(SQL_FILE)
    use_postgres = target == "postgres" or (target == "auto" and is_supabase_db_configured())

    results: list[tuple[str, pd.DataFrame]] = []
    if use_postgres:
        conn = get_pg_connection()
        if conn is None:
            raise RuntimeError("Supabase PostgreSQL não está configurado no .env.")
        try:
            print("Motor SQL ativo: Supabase PostgreSQL")
            for label, sql in queries:
                df = pd.read_sql_query(sql, conn)
                results.append((label, df))
        finally:
            conn.close()
    else:
        print(f"Motor SQL ativo: DuckDB local ({DUCKDB_PATH})")
        with duckdb.connect(str(DUCKDB_PATH), read_only=True) as con:
            for label, sql in queries:
                df = con.execute(sql).df()
                results.append((label, df))

    for label, df in results:
        print(f"\n=== {label} ===")
        print(df.to_markdown(index=False))

    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Executa consultas SQL analíticas na camada Gold.")
    parser.add_argument(
        "--target",
        choices=("auto", "duckdb", "postgres"),
        default="auto",
        help="Define o motor SQL (auto usa Supabase Postgres se configurado no .env).",
    )
    args = parser.parse_args()
    run_queries(target=args.target)


if __name__ == "__main__":
    main()
