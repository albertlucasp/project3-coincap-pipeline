from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

COINCAP_API_URL = "https://rest.coincap.io/v3/exchanges"
REQUEST_TIMEOUT = 30

DATA_DIR = ROOT / "data"
RAW_DATA_DIR = DATA_DIR / "raw"