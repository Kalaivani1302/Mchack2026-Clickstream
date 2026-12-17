"""Confluent Cloud Kafka REST API v3 client (standard library only, HTTPS on port 443).

Produce returns the partition and offset, which is the same delivery evidence a native producer gives.
Per Confluent's documentation the Cloud REST API covers producing and cluster administration; it does not
document a way to READ messages, so a consumer (the sink loader) still needs the native protocol on port 9092.
"""
from __future__ import annotations

import base64
import json
import urllib.error
import urllib.request


class RestError(Exception):
    def __init__(self, status: int, message: str, retry_after: str | None = None):
        super().__init__(f"HTTP {status}: {message}")
        self.status, self.message, self.retry_after = status, message, retry_after


HINTS = {401: "Login failed: wrong API key or secret, the key was deleted or rotated, or it is not a Kafka key for this cluster.",
         403: "The key is valid but has no permission (ACL) for this operation or topic.",
         404: "Not found: check the REST endpoint (host and port 443), the cluster id (lkc-...) and the topic name.",
         429: "Produce limit reached for this cluster type; slow down and retry after the delay."}


class KafkaRest:
    def __init__(self, endpoint: str, cluster_id: str, api_key: str, api_secret: str, timeout: float = 20.0):
        self.base = f"{endpoint.rstrip('/')}/kafka/v3/clusters/{cluster_id}"
        self.cluster_id, self.timeout = cluster_id, timeout
        self._auth = "Basic " + base64.b64encode(f"{api_key}:{api_secret}".encode()).decode()

    def _call(self, method: str, path: str, doc: dict | None = None) -> dict:
        req = urllib.request.Request(self.base + path, method=method, data=None if doc is None else json.dumps(doc).encode(),
                                     headers={"Authorization": self._auth, "Content-Type": "application/json", "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                raw = r.read()
        except urllib.error.HTTPError as e:
            body = e.read().decode(errors="replace")
            try:
                msg = json.loads(body).get("message", body)
            except Exception:
                msg = body[:200]
            raise RestError(e.code, msg, e.headers.get("Retry-After")) from None
        except urllib.error.URLError as e:
            raise RestError(0, f"cannot connect: {e.reason}") from None
        return json.loads(raw) if raw else {}

    def list_topics(self) -> list[dict]:
        return self._call("GET", "/topics").get("data", [])

    def create_topic(self, name: str, partitions: int, replication_factor: int = 3) -> bool:
        """True if created, False if it already existed."""
        try:
            self._call("POST", "/topics", dict(topic_name=name, partitions_count=partitions, replication_factor=replication_factor))
            return True
        except RestError as e:
            if e.status in (400, 409) and "exist" in e.message.lower():
                return False
            raise

    def produce(self, topic: str, key: str, value: dict, partition: int | None = None) -> dict:
        """Write one record. Returns {'partition', 'offset', 'timestamp'}: the delivery report."""
        doc = {"key": {"type": "STRING", "data": key}, "value": {"type": "JSON", "data": value}}
        if partition is not None:
            doc["partition_id"] = partition
        out = self._call("POST", f"/topics/{topic}/records", doc)
        if out.get("error_code", 200) != 200:
            raise RestError(out.get("error_code", 500), out.get("message", "produce failed"))
        return dict(partition=out["partition_id"], offset=out["offset"], timestamp=out.get("timestamp"))
