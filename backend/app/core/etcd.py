"""Thin client of the etcd v3 JSON gateway (standard library only): lease, keepalive, txn, range.

    client = Etcd("http://etcd:2379")
    lease = client.grant(5)
    client.keepalive(lease)
    client.get("/roles/power-balancer")   # {"value", "create_revision", "mod_revision", "lease"} or None

Keys and values inside a transaction are base64 (use b64()). The calls block: the coordinator
runs them in its threads, the api in a worker thread.
"""

import base64
import json
import urllib.request
from typing import Any


def b64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


def _text(data: str) -> str:
    return base64.b64decode(data).decode()


class Etcd:
    def __init__(self, url: str, timeout_s: float = 2.0) -> None:
        self.url = url.rstrip("/")
        self.timeout_s = timeout_s

    def call(self, path: str, body: dict[str, Any]) -> dict[str, Any]:
        request = urllib.request.Request(
            self.url + path, data=json.dumps(body).encode(), headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(request, timeout=self.timeout_s) as reply:
            return json.loads(reply.read() or b"{}")

    def grant(self, ttl_s: int) -> str:
        return self.call("/v3/lease/grant", {"TTL": ttl_s})["ID"]

    def keepalive(self, lease: str) -> int:
        """Returns the remaining TTL; 0 means the lease has already expired."""
        result = self.call("/v3/lease/keepalive", {"ID": lease}).get("result", {})
        return int(result.get("TTL", 0))

    def revoke(self, lease: str) -> None:
        self.call("/v3/lease/revoke", {"ID": lease})

    def put_if_absent(self, key: str, value: str, lease: str) -> bool:
        """One atomic transaction: create the key with the lease only if it does not exist
        (create_revision == 0). False: somebody else holds the key."""
        reply = self.call(
            "/v3/kv/txn",
            {
                "compare": [{"key": b64(key), "target": "CREATE", "create_revision": 0, "result": "EQUAL"}],
                "success": [{"request_put": {"key": b64(key), "value": b64(value), "lease": lease}}],
                "failure": [],
            },
        )
        return bool(reply.get("succeeded"))

    def get(self, key: str) -> dict[str, Any] | None:
        kvs = self.call("/v3/kv/range", {"key": b64(key)}).get("kvs", [])
        if not kvs:
            return None
        kv = kvs[0]
        return {
            "value": _text(kv.get("value", "")),
            "create_revision": int(kv["create_revision"]),
            "mod_revision": int(kv["mod_revision"]),
            "lease": kv.get("lease"),
        }
