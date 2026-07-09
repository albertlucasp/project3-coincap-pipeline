from pathlib import Path
import os
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import json
from datetime import datetime, timezone
from dotenv import load_dotenv

from src.config import (
    COINCAP_API_URL,
    REQUEST_TIMEOUT,
    RAW_DATA_DIR
)

def utc_timestamp():
    """Return filesystem UTC timestamp"""
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

def fetch_json(url: str = COINCAP_API_URL, timeout: int = REQUEST_TIMEOUT) -> dict:
    """Fetch JSON data from an HTTP API"""
    headers = {
        "Accept": "application/json",
        "User-Agent": "project3-coincap/0.1"
    }
    load_dotenv()

    api_key = os.getenv("COINCAP_API_KEY")

    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"

    requests = Request(url, headers=headers)

    try:
        with urlopen(requests, timeout=timeout) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        if exc.code in {401,403}  and not api_key:
            raise RuntimeError(
                "Coincap API requires an API key. Please set the "f"{COINCAP_API_KEY} environment variable."
            ) from exc
        raise RuntimeError(f"CoinCap API returned HTTP {exc.code}: {exc.reason}") from exc
    except URLError as exc:
        raise RuntimeError(f"Could not connect to Coincap API: {exc.reason}") from exc

def save_raw_json(data:dict, output_dir:Path = RAW_DATA_DIR) -> Path:
    """Save the source API as raw JSON."""
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / f"{utc_timestamp()}.json"

    with output_path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2)
        file.write("\n")
    return output_path

def extract_coincap_data():
    """Extract data from CoinCap API"""
    data = fetch_json()
    output_path = save_raw_json(data)

    row_count = len(data.get("data",[]))
    print(f"Extracted {row_count} records to {output_path}")

    return output_path

if __name__ == "__main__":
    extract_coincap_data()