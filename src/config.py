"""Configurações centralizadas do Data Lake (caminhos locais, fontes e Supabase)."""

from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import quote_plus, urlparse

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")

_raw_data_dir = os.getenv("DATA_LAKE_DIR", "data")
DATA_DIR = Path(_raw_data_dir) if Path(_raw_data_dir).is_absolute() else BASE_DIR / _raw_data_dir

RAW_DIR = DATA_DIR / "raw"
RAW_PRF_DIR = RAW_DIR / "prf"
RAW_SNV_DIR = RAW_DIR / "snv"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
METADATA_DIR = DATA_DIR / "metadata"
DUCKDB_PATH = DATA_DIR / "datalake.duckdb"

# Fontes públicas do Google Drive usadas no projeto original
PRF_DRIVE_FOLDER_ID = "1pIPT4MF_CgK-hNN3pf03JAq6Q5_dJvVj"
SNV_DRIVE_FOLDER_ID = "1AvuXgmn9IuQ_JaE8exKnQvd0Ivxprrym"

# Configurações Supabase (Opção A: Storage para Raw/Bronze + Postgres para Metadata/Silver/Gold)
SUPABASE_URL = os.getenv("SUPABASE_URL", "").strip()
SUPABASE_SERVICE_ROLE_KEY = os.getenv("SUPABASE_SERVICE_ROLE_KEY", "").strip()
SUPABASE_STORAGE_BUCKET = os.getenv("SUPABASE_STORAGE_BUCKET", "datalake").strip() or "datalake"
SUPABASE_DB_PASSWORD = os.getenv("SUPABASE_DB_PASSWORD", "").strip()
_SUPABASE_DB_URL_ENV = os.getenv("SUPABASE_DB_URL", "").strip()


def get_supabase_db_url() -> str:
    """Retorna a URI PostgreSQL do Supabase, se configurada no .env."""
    if _SUPABASE_DB_URL_ENV:
        return _SUPABASE_DB_URL_ENV
    if SUPABASE_URL and SUPABASE_DB_PASSWORD:
        host = urlparse(SUPABASE_URL).netloc
        project_ref = host.split(".")[0] if host else ""
        if project_ref:
            pwd = quote_plus(SUPABASE_DB_PASSWORD)
            return f"postgresql://postgres:{pwd}@db.{project_ref}.supabase.co:5432/postgres"
    return ""


def is_supabase_storage_configured() -> bool:
    """Indica se URL e service_role key do Supabase Storage estão configuradas."""
    return bool(SUPABASE_URL and SUPABASE_SERVICE_ROLE_KEY)


def is_supabase_db_configured() -> bool:
    """Indica se a conexão PostgreSQL do Supabase está configurada."""
    return bool(get_supabase_db_url())


def ensure_directories() -> None:
    """Garante que a estrutura local de camadas do Data Lake exista."""
    for path in (
        RAW_PRF_DIR,
        RAW_SNV_DIR,
        BRONZE_DIR / "prf",
        BRONZE_DIR / "snv",
        SILVER_DIR,
        GOLD_DIR,
        METADATA_DIR,
    ):
        path.mkdir(parents=True, exist_ok=True)
