from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

COINCAP_API_URL = "https://rest.coincap.io/v3/exchanges"
REQUEST_TIMEOUT = 30

DATA_DIR = ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"

WAREHOUSE_DIR = ROOT / "warehouse"
DB_PATH = WAREHOUSE_DIR / "coincap.duckdb"
RAW_SCHEMA = "raw"
RAW_EXCHANGES_TABLE = "coincap_exchanges"

@dataclass
class SourceContract:
    dataset_name: str
    raw_dir: Path
    data_key: str
    primary_key: tuple[str, ...]

SOURCE_CONTRACT = SourceContract(
    dataset_name=RAW_EXCHANGES_TABLE,
    raw_dir=RAW_DATA_DIR,
    data_key="data",
    primary_key=("exchangeId",),
)
