"""Source/destination adapters. The engine only ever sees the canonical envelope.

Canonical event: event_id, source, event_type, ts, user_id, region, payload(dict).
Two real adapters (mParticle-style batch, POS transaction) prove source independence;
destinations are pluggable (BigQuery shown as a documented stub).
"""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from typing import Iterable, Iterator

import pandas as pd

CANONICAL = ["event_id", "source", "event_type", "ts", "user_id", "region", "payload"]


class Connector(ABC):
    name: str

    @abstractmethod
    def normalize(self, record: dict) -> Iterator[dict]:
        """Map one source record to zero or more canonical events."""

    def read(self, records: Iterable[dict]) -> pd.DataFrame:
        rows = [e for r in records for e in self.normalize(r)]
        df = pd.DataFrame(rows, columns=CANONICAL)
        df["ts"] = pd.to_datetime(df.ts)
        return df


class MParticleConnector(Connector):
    """CDP batch: {mpid, events:[{data:{event_name, timestamp_unixtime_ms, custom_attributes}}], user_attributes}."""
    name = "mparticle"

    def normalize(self, rec: dict):
        region = (rec.get("user_attributes") or {}).get("region", "US")
        for i, e in enumerate(rec.get("events", [])):
            d = e.get("data", {})
            yield dict(event_id=f"mp-{rec['batch_id']}-{i}", source="mobile_app", event_type=d.get("event_name"),
                       ts=pd.to_datetime(d["timestamp_unixtime_ms"], unit="ms"), user_id=rec.get("mpid"),
                       region=region, payload=d.get("custom_attributes") or {})


class PosConnector(Connector):
    """POS transactions -> order_complete events."""
    name = "pos"

    def normalize(self, rec: dict):
        yield dict(event_id=f"pos-{rec['txn_id']}", source="kiosk", event_type="order_complete",
                   ts=pd.to_datetime(rec["closed_at"]), user_id=rec.get("loyalty_id"), region=rec.get("country", "US"),
                   payload=dict(store_id=rec["store"], order_id=rec["txn_id"], order_value=rec["total"],
                                currency=rec.get("currency", "USD"), app_version="pos-1.0", device_id=rec.get("terminal", "t0")))


def read_jsonl(path: str) -> Iterator[dict]:
    with open(path) as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


class Destination(ABC):
    @abstractmethod
    def write(self, df: pd.DataFrame, table: str) -> str: ...


class LocalCsvDestination(Destination):
    def __init__(self, folder: str):
        self.folder = folder

    def write(self, df: pd.DataFrame, table: str) -> str:
        import os
        os.makedirs(self.folder, exist_ok=True)
        path = os.path.join(self.folder, f"{table}.csv")
        df.drop(columns=[c for c in ("payload",) if c in df.columns]).to_csv(path, index=False)
        return path


class BigQueryDestination(Destination):
    """Stub: implement with google-cloud-bigquery `load_table_from_dataframe` (kept out of the 48h MVP)."""
    def __init__(self, project: str, dataset: str):
        self.project, self.dataset = project, dataset

    def write(self, df: pd.DataFrame, table: str) -> str:
        raise NotImplementedError("Wire google-cloud-bigquery here; the engine is destination-agnostic.")
