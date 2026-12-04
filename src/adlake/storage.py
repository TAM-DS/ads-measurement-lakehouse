"""One view of storage, local disk or S3.

Maintenance and the erasure proof work below Iceberg: they list, read and delete
the actual files. This module gives them the same calls whether a table lives on
local disk (`file://`) or in an S3-compatible object store (`s3://`, such as AWS
S3 or MinIO). The S3 connection details come from the table's own FileIO
properties, so the proof reads exactly the storage the catalog writes to.
"""

from __future__ import annotations

from dataclasses import dataclass
from urllib.parse import urlparse

from pyarrow import fs as pafs
from pyiceberg.table import Table


@dataclass
class StoredFile:
    path: str  # filesystem path: /abs/path locally, bucket/key on S3
    size: int
    mtime: float | None


class Store:
    def __init__(self, filesystem: pafs.FileSystem) -> None:
        self.fs = filesystem

    @staticmethod
    def path(uri: str) -> str:
        """A table URI (file:///x, s3://bucket/key, or a plain path) as a filesystem path."""
        parsed = urlparse(uri)
        if parsed.scheme in ("s3", "s3a", "s3n"):
            return f"{parsed.netloc}{parsed.path}"
        if parsed.scheme == "file":
            return parsed.path
        return uri

    def files(self, root_uri: str, suffix: str, recursive: bool = True) -> list[StoredFile]:
        selector = pafs.FileSelector(self.path(root_uri), allow_not_found=True, recursive=recursive)
        out = []
        for info in self.fs.get_file_info(selector):
            if info.type == pafs.FileType.File and info.path.endswith(suffix):
                mtime = info.mtime.timestamp() if info.mtime is not None else None
                out.append(StoredFile(info.path, info.size or 0, mtime))
        return sorted(out, key=lambda f: f.path)

    def delete(self, path: str) -> None:
        self.fs.delete_file(path)

    def delete_tree(self, root_uri: str) -> None:
        path = self.path(root_uri)
        if self.fs.get_file_info(path).type != pafs.FileType.NotFound:
            self.fs.delete_dir_contents(path, missing_dir_ok=True)

    def open(self, path: str):
        return self.fs.open_input_file(path)


def store_for(location: str, properties: dict[str, str]) -> Store:
    scheme = urlparse(location).scheme
    if scheme in ("s3", "s3a", "s3n"):
        endpoint = properties.get("s3.endpoint")
        kwargs: dict = {
            "access_key": properties.get("s3.access-key-id"),
            "secret_key": properties.get("s3.secret-access-key"),
            "region": properties.get("s3.region", "us-east-1"),
        }
        if endpoint:
            parsed = urlparse(endpoint)
            kwargs["endpoint_override"] = parsed.netloc or parsed.path
            kwargs["scheme"] = parsed.scheme or "https"
        return Store(pafs.S3FileSystem(**{k: v for k, v in kwargs.items() if v is not None}))
    return Store(pafs.LocalFileSystem())


def table_store(table: Table) -> Store:
    return store_for(table.location(), dict(table.io.properties))
