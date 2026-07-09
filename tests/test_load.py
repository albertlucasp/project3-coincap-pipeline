import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

from src.load import (
    DataContractError,
    build_raw_rows,
    extract_records,
    find_latest_raw_file,
    load_json_to_duckdb,
)


def sample_payload() -> dict:
    return {
        "timestamp": 1783586201275,
        "data": [
            {
                "exchangeId": "binance",
                "name": "Binance",
                "rank": "1",
                "percentTotalVolume": "11.5",
                "volumeUsd": "5743820051.63",
                "tradingPairs": "1001",
                "socket": False,
                "exchangeUrl": "https://binance.com",
                "updated": 1783586127869,
            }
        ],
    }


class LoadTests(unittest.TestCase):
    def test_extract_records_reads_data_array(self) -> None:
        records = extract_records(sample_payload())

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["exchangeId"], "binance")

    def test_extract_records_rejects_missing_data_key(self) -> None:
        with self.assertRaisesRegex(DataContractError, "missing top-level key"):
            extract_records({"timestamp": 1783586201275})

    def test_build_raw_rows_adds_load_metadata(self) -> None:
        raw_path = Path("data/raw/example.json")

        rows = build_raw_rows(
            sample_payload(),
            raw_path,
            loaded_at="2026-07-09T00:00:00+00:00",
        )

        self.assertEqual(rows[0]["source_file"], str(raw_path))
        self.assertEqual(rows[0]["api_timestamp"], 1783586201275)
        self.assertEqual(rows[0]["loaded_at"], "2026-07-09T00:00:00+00:00")

    def test_find_latest_raw_file_uses_timestamped_filename_order(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            raw_dir = Path(temp_dir)
            older = raw_dir / "20260709T010000Z.json"
            latest = raw_dir / "20260709T020000Z.json"
            older.write_text("{}", encoding="utf-8")
            latest.write_text("{}", encoding="utf-8")

            self.assertEqual(find_latest_raw_file(raw_dir), latest)

    @unittest.skipUnless(importlib.util.find_spec("duckdb"), "duckdb is not installed")
    def test_load_json_to_duckdb_replaces_same_snapshot_rows(self) -> None:
        import duckdb

        with tempfile.TemporaryDirectory() as temp_dir:
            temp_path = Path(temp_dir)
            raw_path = temp_path / "20260709T010000Z.json"
            db_path = temp_path / "warehouse" / "coincap.duckdb"
            raw_path.write_text(json.dumps(sample_payload()), encoding="utf-8")

            inserted_count = load_json_to_duckdb(raw_path=raw_path, db_path=db_path)
            second_inserted_count = load_json_to_duckdb(
                raw_path=raw_path,
                db_path=db_path,
            )

            conn = duckdb.connect(str(db_path))
            try:
                row = conn.execute(
                    """
                    select exchangeId, source_file, api_timestamp
                    from raw.coincap_exchanges
                    """
                ).fetchone()
                row_count = conn.execute(
                    "select count(*) from raw.coincap_exchanges"
                ).fetchone()[0]
            finally:
                conn.close()

            self.assertEqual(inserted_count, 1)
            self.assertEqual(second_inserted_count, 1)
            self.assertEqual(row, ("binance", str(raw_path), 1783586201275))
            self.assertEqual(row_count, 1)


if __name__ == "__main__":
    unittest.main()
