"""Etapa de Ingestão (Camada Raw): baixa arquivos originais sem alterações e registra metadados."""

from __future__ import annotations

import argparse
import warnings
from pathlib import Path

import gdown
import pandas as pd

from src.config import (
    PRF_DRIVE_FOLDER_ID,
    RAW_PRF_DIR,
    RAW_SNV_DIR,
    SNV_DRIVE_FOLDER_ID,
    ensure_directories,
    is_supabase_storage_configured,
)
from src.metadata import MetadataTracker, compute_sha256, new_run_id
from src.storage import get_supabase_client, upload_file_to_storage


def _count_raw_rows(file_path: Path) -> int:
    """Conta registros de dados no arquivo bruto sem alterá-lo."""
    suffix = file_path.suffix.lower()
    if suffix == ".csv":
        with file_path.open("rb") as fh:
            line_count = sum(1 for _ in fh)
        return max(0, line_count - 1)
    if suffix in {".xls", ".xlsx"}:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            preview = pd.read_excel(file_path, header=None, nrows=10, dtype=str)
            header_row = 2
            for idx in range(len(preview)):
                vals = {str(v).strip() for v in preview.iloc[idx].tolist() if pd.notna(v)}
                if "BR" in vals and "UF" in vals:
                    header_row = idx
                    break
            df = pd.read_excel(file_path, header=header_row, dtype=str)
        return len(df)
    return 0


def _download_drive_folder(folder_id: str, output_dir: Path, force: bool = False) -> list[Path]:
    """Baixa uma pasta pública do Google Drive preservando os arquivos originais."""
    output_dir.mkdir(parents=True, exist_ok=True)
    existing_files = sorted(p for p in output_dir.rglob("*") if p.is_file())
    if existing_files and not force:
        return existing_files

    gdown.download_folder(
        id=folder_id,
        output=str(output_dir),
        quiet=False,
        use_cookies=False,
    )
    return sorted(p for p in output_dir.rglob("*") if p.is_file())


def run_ingestion(
    *,
    run_id: str | None = None,
    force: bool = False,
    tracker: MetadataTracker | None = None,
) -> list[dict]:
    """Executa a ingestão completa das fontes PRF e SNV para a camada Raw."""
    ensure_directories()
    run_id = run_id or new_run_id()
    tracker = tracker or MetadataTracker()
    storage_client = get_supabase_client() if is_supabase_storage_configured() else None

    sources = [
        ("PRF_GoogleDrive", PRF_DRIVE_FOLDER_ID, RAW_PRF_DIR, "raw/prf"),
        ("DNIT_SNV_GoogleDrive", SNV_DRIVE_FOLDER_ID, RAW_SNV_DIR, "raw/snv"),
    ]

    results: list[dict] = []
    for fonte, folder_id, target_dir, remote_prefix in sources:
        already_present = bool(list(target_dir.rglob("*")))
        try:
            files = _download_drive_folder(folder_id, target_dir, force=force)
        except Exception as exc:
            rec = tracker.start_load(run_id, fonte, "raw", remote_prefix, f"gdrive:{folder_id}")
            tracker.finish_load(rec, status="FAILED", mensagem=f"Erro ao baixar pasta {folder_id}: {exc}")
            results.append(rec)
            raise

        for file_path in files:
            rel_name = file_path.relative_to(target_dir).as_posix()
            remote_path = f"{remote_prefix}/{rel_name}"
            rec = tracker.start_load(run_id, fonte, "raw", remote_path, file_path.name)
            try:
                size_bytes = file_path.stat().st_size
                sha256 = compute_sha256(file_path)
                row_count = _count_raw_rows(file_path)

                uploaded_key = None
                if storage_client is not None:
                    uploaded_key = upload_file_to_storage(
                        file_path,
                        remote_path,
                        client=storage_client,
                        overwrite=True,
                    )

                msg_parts = []
                if already_present and not force:
                    msg_parts.append("arquivo local preservado")
                else:
                    msg_parts.append("download concluído")
                if uploaded_key:
                    if uploaded_key.endswith(".gz") and not remote_path.endswith(".gz"):
                        msg_parts.append(
                            f"enviado ao Supabase Storage como {uploaded_key} (gzip sem perdas; original >45 MB)"
                        )
                    else:
                        msg_parts.append(f"enviado ao Supabase Storage ({uploaded_key})")
                else:
                    msg_parts.append("armazenado localmente em data/raw")

                tracker.finish_load(
                    rec,
                    status="SUCCESS",
                    num_linhas_lidas=row_count,
                    num_linhas_gravadas=row_count,
                    tamanho_bytes=size_bytes,
                    sha256=sha256,
                    mensagem="; ".join(msg_parts),
                )
                results.append(rec)
            except Exception as exc:
                tracker.finish_load(rec, status="FAILED", mensagem=str(exc))
                results.append(rec)
                raise

    tracker.sync_to_supabase()
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingestão de dados brutos (PRF e SNV) para a camada Raw.")
    parser.add_argument("--force", action="store_true", help="Força novo download mesmo se arquivos já existirem.")
    args = parser.parse_args()
    records = run_ingestion(force=args.force)
    print(f"Ingestão finalizada: {len(records)} arquivos registrados em metadata.etl_loads.")


if __name__ == "__main__":
    main()
