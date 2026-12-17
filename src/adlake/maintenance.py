"""Table maintenance: compaction, snapshot expiration, orphan file removal.

Every micro-batch appends a few small Parquet files to raw_beacons. Left alone,
a day of hourly loads becomes dozens of tiny files and every query opens all of
them. Maintenance runs in this order, and the order matters:

1. compact: rewrite each crowded day into one file per partition (a new snapshot)
2. expire_snapshots: drop old snapshots, so old files are no longer referenced
3. remove_orphan_files: delete data files, manifests and manifest lists that no
   remaining snapshot references

Never remove orphans before expiring snapshots: a file only looks orphaned once
the snapshots that point at it are gone.
"""

from __future__ import annotations

import time
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import duckdb
import pyarrow as pa
from pyiceberg.table import Table

from adlake.load import day_range
from adlake.storage import table_store

EPOCH = date(1970, 1, 1)


@dataclass
class FileStats:
    data_files: int
    total_bytes: int

    @property
    def avg_kib(self) -> float:
        return self.total_bytes / max(self.data_files, 1) / 1024


@dataclass
class CompactionResult:
    days_rewritten: int
    before: FileStats
    after: FileStats
    rows_identical: bool


@dataclass
class CleanupResult:
    snapshots_expired: int
    orphan_files_removed: int
    orphan_bytes_removed: int


def file_stats(table: Table) -> FileStats:
    table.refresh()
    snapshot = table.current_snapshot()
    if snapshot is None or not snapshot.manifests(table.io):
        return FileStats(0, 0)
    files = table.inspect.files()
    if files.num_rows == 0:
        return FileStats(0, 0)
    sizes = files.column("file_size_in_bytes").to_pylist()
    return FileStats(len(sizes), sum(sizes))


def _fingerprint(rows: pa.Table) -> tuple[int, int]:
    """Row count and an order-independent hash of every row."""
    if rows.num_rows == 0:
        return (0, 0)
    con = duckdb.connect()
    con.register("t", rows)
    count, digest = con.execute("select count(*), sum(hash(t)) from t").fetchone()
    return int(count), int(digest)


def _as_date(value: date | int) -> date:
    return value if isinstance(value, date) else EPOCH + timedelta(days=value)


def compact(table: Table, min_files_per_day: int = 4) -> CompactionResult:
    """Rewrite every event day that has at least `min_files_per_day` data files.

    PyIceberg has no rewrite_data_files action yet, so a day is compacted by reading
    it and overwriting it in place. Content is fingerprinted before and after; if the
    fingerprints differ the table is rolled back to the pre-compaction snapshot."""
    before = file_stats(table)
    if not before.data_files:
        return CompactionResult(0, before, before, True)
    files = table.inspect.files()
    per_day = Counter(_as_date(p["event_day"]) for p in files.column("partition").to_pylist())
    crowded = {d for d, n in per_day.items() if n >= min_files_per_day}
    if not crowded:
        return CompactionResult(0, before, before, True)

    base = table.current_snapshot()
    assert base is not None
    scope = day_range(crowded)
    rows = table.scan(row_filter=scope).to_arrow()
    expected = _fingerprint(rows)
    table.overwrite(rows, overwrite_filter=scope, snapshot_properties={"adlake.op": "compaction"})
    table.refresh()
    identical = _fingerprint(table.scan(row_filter=scope).to_arrow()) == expected
    if not identical:
        table.manage_snapshots().rollback_to_snapshot(base.snapshot_id).commit()
    return CompactionResult(len(crowded), before, file_stats(table), identical)


def expire_snapshots(table: Table, older_than: datetime | None = None) -> int:
    """Expire every snapshot older than `older_than` that no branch or tag points at.
    The current snapshot of main is always kept.

    The cutoff must be timezone-aware: PyIceberg reads a naive datetime as UTC, so a
    naive local "now" west of Greenwich would silently expire nothing."""
    table.refresh()
    cutoff = older_than or datetime.now(UTC)
    if cutoff.tzinfo is None:
        raise ValueError("pass a timezone-aware datetime")
    before = len(table.snapshots())
    table.maintenance.expire_snapshots().older_than(cutoff).commit()
    table.refresh()
    return before - len(table.snapshots())


def remove_orphan_files(table: Table, older_than_seconds: float = 3 * 24 * 3600) -> CleanupResult:
    """Delete files under the table's location that no remaining snapshot references:
    Parquet data and delete files, and the Avro manifests and manifest lists that
    described expired snapshots. Old manifests matter for privacy: they store each
    data file's min and max column values, which can include a viewer id.

    Works on local disk and S3 alike. The age guard protects files a concurrent writer
    has written but not yet committed. The default is three days; the demo passes 0
    because it is the only writer."""
    table.refresh()
    store = table_store(table)
    # A snapshot after erasing the last viewer can have no manifests. PyIceberg
    # 0.12 all_files() tries to concatenate an empty list in that case. Check ALL
    # retained snapshots first so older, time-travel data always stays protected.
    keep = {store.path(p) for p in table.inspect.all_manifests().column("path").to_pylist()}
    if keep:
        keep |= {store.path(p) for p in table.inspect.all_files().column("file_path").to_pylist()}
    keep |= {store.path(s.manifest_list) for s in table.snapshots()}
    cutoff = time.time() - older_than_seconds
    removed = removed_bytes = 0
    location = table.location().rstrip("/")
    candidates = store.files(f"{location}/data", ".parquet") + store.files(
        f"{location}/metadata", ".avro", recursive=False
    )
    for f in candidates:
        too_new = f.mtime is not None and f.mtime > cutoff
        if f.path in keep or too_new or (f.mtime is None and older_than_seconds > 0):
            continue
        removed_bytes += f.size
        store.delete(f.path)
        removed += 1
    return CleanupResult(0, removed, removed_bytes)


def cleanup(table: Table, older_than_seconds: float = 3 * 24 * 3600) -> CleanupResult:
    expired = expire_snapshots(table)
    orphans = remove_orphan_files(table, older_than_seconds)
    return CleanupResult(expired, orphans.orphan_files_removed, orphans.orphan_bytes_removed)


def files_scanned(table: Table, day: date) -> tuple[int, int]:
    """Data files a one-day query opens, against all data files: partition pruning."""
    table.refresh()
    one_day = len(list(table.scan(row_filter=day_range({day})).plan_files()))
    return one_day, len(list(table.scan().plan_files()))
