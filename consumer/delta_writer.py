"""
delta_writer.py
-----------------
Writes validated, enriched events into a real Delta Lake table using the
lightweight `deltalake` (delta-rs) Python bindings, no Spark/JVM required.

Handles exactly-once-per-key landing: if the same (order_id, event_type)
pair is written twice (duplicate delivery from Kafka's at-least-once
guarantee), it is deduplicated before insert rather than appended twice.
"""
from __future__ import annotations

from pathlib import Path
from typing import List

import pandas as pd
from deltalake import DeltaTable, write_deltalake


class DeltaLakeWriter:
    def __init__(self, table_path: str):
        self.table_path = table_path
        Path(table_path).parent.mkdir(parents=True, exist_ok=True)

    def _table_exists(self) -> bool:
        return Path(self.table_path).exists() and any(Path(self.table_path).iterdir())

    def _existing_keys(self) -> set:
        if not self._table_exists():
            return set()
        dt = DeltaTable(self.table_path)
        existing = dt.to_pandas(columns=["order_id", "event_type"])
        return set(zip(existing["order_id"], existing["event_type"]))

    def write_batch(self, records: List[dict]) -> dict:
        """
        Deduplicates against records already landed, then appends only the
        new ones. Returns a summary so callers/tests can assert on behavior.
        """
        if not records:
            return {"written": 0, "skipped_duplicates": 0}

        existing_keys = self._existing_keys()
        new_records = [
            r for r in records
            if (r["order_id"], r["event_type"]) not in existing_keys
        ]
        skipped = len(records) - len(new_records)

        if new_records:
            df = pd.DataFrame(new_records)
            write_deltalake(
                self.table_path,
                df,
                mode="append" if self._table_exists() else "overwrite",
            )

        return {"written": len(new_records), "skipped_duplicates": skipped}

    def read_all(self) -> pd.DataFrame:
        if not self._table_exists():
            return pd.DataFrame()
        return DeltaTable(self.table_path).to_pandas()
