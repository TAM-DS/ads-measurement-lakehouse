"""Schema registry clients.

`HttpRegistry` speaks the Confluent Schema Registry REST API, which Redpanda also
serves. `LocalRegistry` keeps schemas in memory for offline runs and tests; it
assigns ids but does not judge compatibility, so compatibility is tested against
the real registry in CI.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Protocol

CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"


class Registry(Protocol):
    def set_compatibility(self, subject: str, level: str) -> None: ...
    def register(self, subject: str, schema: str) -> int: ...
    def is_compatible(self, subject: str, schema: str) -> bool: ...


class SchemaRejected(Exception):
    """The registry refused a schema version."""


class LocalRegistry:
    def __init__(self) -> None:
        self.ids: dict[str, int] = {}
        self.subjects: dict[str, list[int]] = {}

    def set_compatibility(self, subject: str, level: str) -> None:
        return None

    def register(self, subject: str, schema: str) -> int:
        key = json.dumps(json.loads(schema), sort_keys=True)
        schema_id = self.ids.setdefault(key, len(self.ids) + 1)
        versions = self.subjects.setdefault(subject, [])
        if schema_id not in versions:
            versions.append(schema_id)
        return schema_id

    def is_compatible(self, subject: str, schema: str) -> bool:
        return True


class HttpRegistry:
    def __init__(self, url: str, timeout: float = 10.0) -> None:
        self.url = url.rstrip("/")
        self.timeout = timeout

    def _call(self, method: str, path: str, body: dict | None = None) -> dict:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(
            self.url + path,
            data=data,
            method=method,
            headers={"Content-Type": CONTENT_TYPE, "Accept": CONTENT_TYPE},
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read() or b"{}")
        except urllib.error.HTTPError as err:
            detail = err.read().decode(errors="replace")
            if err.code in (409, 422):
                raise SchemaRejected(detail) from err
            raise RuntimeError(f"{method} {path}: HTTP {err.code}: {detail}") from err

    def set_compatibility(self, subject: str, level: str) -> None:
        self._call("PUT", f"/config/{subject}", {"compatibility": level})

    def register(self, subject: str, schema: str) -> int:
        return int(self._call("POST", f"/subjects/{subject}/versions", {"schema": schema})["id"])

    def is_compatible(self, subject: str, schema: str) -> bool:
        result = self._call(
            "POST", f"/compatibility/subjects/{subject}/versions/latest", {"schema": schema}
        )
        return bool(result.get("is_compatible"))
