import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.config import (
    DB_PATH,
    RAW_SCHEMA,
    SOURCE_CONTRACT, 
    SourceContract
)


class DataContractError(ValueError):
    """Raised when a raw API content does not match the expected contract."""


def utc_now_iso() -> str:
    """Return an ISO-8601 UTC timestamp for load metadata."""
    return datetime.now(timezone.utc).isoformat()


def get_connection(db_path: Path = DB_PATH) -> Any:
    """Connect to the local DuckDB warehouse."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path))


def find_latest_raw_file(raw_dir: Path = SOURCE_CONTRACT.raw_dir) -> Path:
    """Find the latest raw JSON snapshot for a dataset."""
    files = sorted(raw_dir.glob("*.json"))

    if not files:
        raise FileNotFoundError(f"No raw JSON files found in {raw_dir}")

    return files[-1]


def read_raw_content(raw_path: Path) -> dict[str, Any]:
    """Read a raw JSON API response from disk into Python dictionary."""
    with raw_path.open("r", encoding="utf-8") as file:
        content = json.load(file)

    if not isinstance(content, dict):
        raise DataContractError("Raw content must be a JSON object")

    return content


def extract_records(
    content: dict[str, Any],
    contract: SourceContract = SOURCE_CONTRACT,
) -> list[dict[str, Any]]:
    """Extract source records from the raw API content."""
    if contract.data_key not in content:
        raise DataContractError(
            f"Raw content is missing top-level key: {contract.data_key}"
        )

    records = content[contract.data_key]
    if not isinstance(records, list):
        raise DataContractError(
            f"Raw content key {contract.data_key} must contain a list"
        )

    if not records:
        raise DataContractError("Raw content contains zero records")

    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise DataContractError(f"Record {index} must be a JSON object")

    return records


def build_raw_rows(
    content: dict[str, Any],
    raw_path: Path,
    loaded_at: str | None = None,
    contract: SourceContract = SOURCE_CONTRACT,
) -> list[dict[str, Any]]:
    """Attach load metadata to each raw source record."""
    records = extract_records(content, contract)
    load_timestamp = loaded_at or utc_now_iso()
    api_timestamp = content.get("timestamp")

    return [
        {
            **record,
            "source_file": str(raw_path),
            "api_timestamp": api_timestamp,
            "loaded_at": load_timestamp,
        }
        for record in records
    ]


def ensure_raw_table(
    conn: Any,
    contract: SourceContract = SOURCE_CONTRACT,
) -> None:
    """Create the raw schema and table if they do not already exist."""
    conn.execute(f"create schema if not exists {RAW_SCHEMA}")
    conn.execute(
        f"""
        create table if not exists {RAW_SCHEMA}.{contract.dataset_name} (
            exchangeId varchar,
            name varchar,
            rank varchar,
            percentTotalVolume varchar,
            volumeUsd varchar,
            tradingPairs varchar,
            socket boolean,
            exchangeUrl varchar,
            updated bigint,
            source_file varchar,
            api_timestamp bigint,
            loaded_at timestamptz,
            primary key (source_file, exchangeId)
        )
        """
    )


def delete_existing_snapshot(
    conn: Any,
    source_file: Path,
    contract: SourceContract = SOURCE_CONTRACT,
) -> None:
    """Remove previously loaded rows for the same immutable raw file."""
    conn.execute(
        f"""
        delete from {RAW_SCHEMA}.{contract.dataset_name}
        where source_file = ?
        """,
        [str(source_file)],
    )


def insert_raw_rows(
    conn: Any,
    rows: list[dict[str, Any]],
    contract: SourceContract = SOURCE_CONTRACT,
) -> int:
    """Insert raw rows into DuckDB and return the inserted row count."""
    if not rows:
        raise DataContractError("Cannot insert zero rows")

    values = [
        (
            row.get("exchangeId"),
            row.get("name"),
            row.get("rank"),
            row.get("percentTotalVolume"),
            row.get("volumeUsd"),
            row.get("tradingPairs"),
            row.get("socket"),
            row.get("exchangeUrl"),
            row.get("updated"),
            row.get("source_file"),
            row.get("api_timestamp"),
            row.get("loaded_at"),
        )
        for row in rows
    ]

    conn.executemany(
        f"""
        insert into {RAW_SCHEMA}.{contract.dataset_name} (
            exchangeId,
            name,
            rank,
            percentTotalVolume,
            volumeUsd,
            tradingPairs,
            socket,
            exchangeUrl,
            updated,
            source_file,
            api_timestamp,
            loaded_at
        )
        values (
            ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        )
        """,
        values,
    )

    return len(rows)


def load_json_to_duckdb(
    raw_path: Path | None = None,
    db_path: Path = DB_PATH,
    contract: SourceContract = SOURCE_CONTRACT,
) -> int:
    """Load one raw CoinCap JSON snapshot into the DuckDB raw schema."""
    source_path = raw_path or find_latest_raw_file(contract.raw_dir)
    content = read_raw_payload(source_path)
    rows = build_raw_rows(content, source_path, contract=contract)

    conn = get_connection(db_path)
    try:
        ensure_raw_table(conn, contract)
        delete_existing_snapshot(conn, source_path, contract)
        inserted_count = insert_raw_rows(conn, rows, contract)
        conn.commit()
    finally:
        conn.close()

    print(
        f"Loaded {inserted_count} rows from {source_path} "
        f"into {RAW_SCHEMA}.{contract.dataset_name}"
    )
    return inserted_count


if __name__ == "__main__":
    load_json_to_duckdb()
