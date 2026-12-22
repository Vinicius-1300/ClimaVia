"""Orquestrador ponta a ponta do Data Lake: Raw -> Bronze -> Silver -> Gold -> Consultas SQL."""

from __future__ import annotations

import argparse

from src.bronze import run_bronze
from src.gold import run_gold
from src.ingest import run_ingestion
from src.metadata import MetadataTracker, new_run_id
from src.silver import run_silver


def run_pipeline(*, force_ingest: bool = False) -> None:
    """Executa todas as etapas do Data Lake compartilhando o mesmo run_id de auditoria."""
    run_id = new_run_id()
    tracker = MetadataTracker()

    print(f"[1/4] Ingestão Raw (run_id={run_id})...")
    raw_records = run_ingestion(run_id=run_id, force=force_ingest, tracker=tracker)
    print(f"      -> {len(raw_records)} arquivos registrados na camada Raw.")

    print("[2/4] Transformação Bronze...")
    bronze_records = run_bronze(run_id=run_id, tracker=tracker)
    print(f"      -> {len(bronze_records)} Parquets gravados na camada Bronze.")

    print("[3/4] Transformação Silver...")
    silver_counts = run_silver(run_id=run_id, tracker=tracker)
    for tbl, cnt in silver_counts.items():
        print(f"      -> {tbl}: {cnt} linhas.")

    print("[4/4] Transformação Gold...")
    gold_counts = run_gold(run_id=run_id, tracker=tracker)
    for tbl, cnt in gold_counts.items():
        print(f"      -> {tbl}: {cnt} linhas.")

    print("Pipeline concluído! Histórico completo em metadata.etl_loads.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Executa o pipeline completo do Data Lake.")
    parser.add_argument("--force-ingest", action="store_true", help="Força novo download da camada Raw.")
    args = parser.parse_args()
    run_pipeline(force_ingest=args.force_ingest)


if __name__ == "__main__":
    main()
