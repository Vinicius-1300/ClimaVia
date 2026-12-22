"""Camada Bronze (Bruta): persiste os dados originais sem alterações de conteúdo + colunas de rastreabilidade."""

from __future__ import annotations

import argparse
import warnings
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from src.config import (
    BRONZE_DIR,
    RAW_PRF_DIR,
    RAW_SNV_DIR,
    ensure_directories,
    is_supabase_storage_configured,
)
from src.metadata import MetadataTracker, compute_sha256, new_run_id
from src.storage import get_supabase_client, upload_file_to_storage


def _detect_snv_header_row(file_path: Path) -> int:
    """Identifica dinamicamente a linha de cabeçalho real ('BR' e 'UF') nas planilhas do SNV."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        preview = pd.read_excel(file_path, header=None, nrows=10, dtype=str)
    for idx in range(len(preview)):
        values = {str(v).strip() for v in preview.iloc[idx].tolist() if pd.notna(v)}
        if "BR" in values and "UF" in values:
            return idx
    raise ValueError(f"Cabeçalho (BR/UF) não encontrado nas primeiras linhas de {file_path.name}")


def _add_traceability(df: pd.DataFrame, *, source_file: str, source_system: str, run_id: str) -> pd.DataFrame:
    """Acrescenta colunas padronizadas de rastreabilidade sem modificar as colunas originais."""
    out = df.copy()
    out["_source_file"] = source_file
    out["_source_system"] = source_system
    out["_ingested_at"] = datetime.now(timezone.utc).isoformat()
    out["_run_id"] = run_id
    return out


def _process_prf_to_bronze(
    tracker: MetadataTracker,
    run_id: str,
    storage_client,
) -> list[dict]:
    records: list[dict] = []
    prf_files = sorted(RAW_PRF_DIR.glob("*.csv"))
    if not prf_files:
        raise FileNotFoundError(f"Nenhum CSV da PRF encontrado em {RAW_PRF_DIR}. Execute src.ingest primeiro.")

    for csv_path in prf_files:
        out_path = BRONZE_DIR / "prf" / f"{csv_path.stem}.parquet"
        rec = tracker.start_load(
            run_id=run_id,
            fonte="PRF_Raw",
            camada="bronze",
            tabela_destino=f"bronze/prf/{out_path.name}",
            arquivo_origem=csv_path.name,
        )
        try:
            # Leitura 100% literal como texto para preservar exatamente como chegou da fonte
            df_raw = pd.read_csv(
                csv_path,
                sep=";",
                encoding="latin1",
                dtype=str,
                keep_default_na=False,
                low_memory=False,
            )
            df_bronze = _add_traceability(
                df_raw,
                source_file=csv_path.name,
                source_system="PRF",
                run_id=run_id,
            )
            df_bronze.to_parquet(out_path, index=False, compression="snappy")

            uploaded = False
            if storage_client is not None:
                uploaded = upload_file_to_storage(
                    out_path,
                    f"bronze/prf/{out_path.name}",
                    client=storage_client,
                    overwrite=True,
                )

            tracker.finish_load(
                rec,
                status="SUCCESS",
                num_linhas_lidas=len(df_raw),
                num_linhas_gravadas=len(df_bronze),
                tamanho_bytes=out_path.stat().st_size,
                sha256=compute_sha256(out_path),
                mensagem="Parquet Bronze gravado" + (" e enviado ao Supabase Storage" if uploaded else " localmente"),
            )
            records.append(rec)
        except Exception as exc:
            tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
            records.append(rec)
            raise
    return records


def _process_snv_to_bronze(
    tracker: MetadataTracker,
    run_id: str,
    storage_client,
) -> list[dict]:
    records: list[dict] = []
    snv_files = sorted(RAW_SNV_DIR.glob("*.xls*"))
    if not snv_files:
        raise FileNotFoundError(f"Nenhuma planilha SNV encontrada em {RAW_SNV_DIR}. Execute src.ingest primeiro.")

    for xls_path in snv_files:
        out_path = BRONZE_DIR / "snv" / f"{xls_path.stem}.parquet"
        rec = tracker.start_load(
            run_id=run_id,
            fonte="DNIT_SNV_Raw",
            camada="bronze",
            tabela_destino=f"bronze/snv/{out_path.name}",
            arquivo_origem=xls_path.name,
        )
        try:
            header_row = _detect_snv_header_row(xls_path)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                df_raw = pd.read_excel(
                    xls_path,
                    header=header_row,
                    dtype=str,
                    keep_default_na=False,
                )
            # Preserva nomes originais como string (apenas evita tipo não-string caso haja coluna vazia)
            df_raw.columns = [str(col) for col in df_raw.columns]
            df_bronze = _add_traceability(
                df_raw,
                source_file=xls_path.name,
                source_system="DNIT_SNV",
                run_id=run_id,
            )
            df_bronze.to_parquet(out_path, index=False, compression="snappy")

            uploaded = False
            if storage_client is not None:
                uploaded = upload_file_to_storage(
                    out_path,
                    f"bronze/snv/{out_path.name}",
                    client=storage_client,
                    overwrite=True,
                )

            tracker.finish_load(
                rec,
                status="SUCCESS",
                num_linhas_lidas=len(df_raw),
                num_linhas_gravadas=len(df_bronze),
                tamanho_bytes=out_path.stat().st_size,
                sha256=compute_sha256(out_path),
                mensagem=(
                    f"Header na linha {header_row}; Parquet Bronze gravado"
                    + (" e enviado ao Supabase Storage" if uploaded else " localmente")
                ),
            )
            records.append(rec)
        except Exception as exc:
            tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
            records.append(rec)
            raise
    return records


def run_bronze(*, run_id: str | None = None, tracker: MetadataTracker | None = None) -> list[dict]:
    """Executa toda a carga da camada Raw para a camada Bronze."""
    ensure_directories()
    run_id = run_id or new_run_id()
    tracker = tracker or MetadataTracker()
    storage_client = get_supabase_client() if is_supabase_storage_configured() else None

    results = []
    results.extend(_process_prf_to_bronze(tracker, run_id, storage_client))
    results.extend(_process_snv_to_bronze(tracker, run_id, storage_client))
    tracker.sync_to_supabase()
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Transforma arquivos Raw em camada Bronze (Parquet + rastreabilidade).")
    parser.parse_args()
    records = run_bronze()
    print(f"Camada Bronze concluída: {len(records)} arquivos processados.")


if __name__ == "__main__":
    main()
