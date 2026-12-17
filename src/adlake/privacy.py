"""Erasing a viewer, and proving it.

A delete in a lakehouse is not an erasure. Iceberg keeps every old snapshot for
time travel and rollback, and every old snapshot points at Parquet files that still
hold the viewer's rows. Metadata holds them too: each manifest stores every data
file's min and max column values, and the delete commit itself records the files
it removed, with their old min and max values. The erasure is complete only after
five steps:

1. logical delete: the viewer's rows leave the current snapshot of every table
2. seal: rewrite the affected days once more, so the current snapshot no longer
   carries the delete commit's record of the removed files and their statistics
3. snapshot expiration: the old snapshots that still reference those rows go away
4. orphan removal: the Parquet files and manifests only those snapshots used are
   deleted
5. proof: read every Parquet file and decode every manifest left under the
   warehouse, and find the viewer in none of them

Step 3 is the trade-off. Expiring snapshots also ends time travel and rollback to
before the erasure, for everyone. That is the point of an erasure, and it is why
the retention window for snapshots belongs in the privacy policy, not just in an
engineering config.

PyIceberg writes deletes as copy-on-write: files holding the viewer are rewritten
without them. On Spark, merge-on-read would write small delete files instead and
be cheaper per request, but the rows then stay in the original data files until
compaction rewrites them. Either way, steps 2 to 4 are what make the delete real.
The seal rewrites whole days, so in production erasure requests are batched and
sealed together, for example once a day; on Spark, rewrite_manifests would do the
same job without rewriting data.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass

import fastavro
import pyarrow.compute as pc
import pyarrow.parquet as pq
from pyiceberg.expressions import EqualTo
from pyiceberg.table import Table

from adlake.load import day_range
from adlake.maintenance import expire_snapshots, remove_orphan_files
from adlake.storage import table_store


@dataclass
class ErasureReport:
    viewer_id: str
    rows_before: int
    rows_in_current_after_delete: int
    rows_still_reachable_by_time_travel: int
    files_holding_viewer_before_cleanup: int
    bounds_holding_viewer_before: int
    snapshots_expired: int
    orphan_files_removed: int
    files_holding_viewer_after: int
    manifests_holding_viewer_before_cleanup: int
    manifests_holding_viewer_after: int
    bounds_holding_viewer_after: int

    @property
    def erased(self) -> bool:
        return (
            self.rows_in_current_after_delete == 0
            and self.files_holding_viewer_after == 0
            and self.manifests_holding_viewer_after == 0
            and self.bounds_holding_viewer_after == 0
        )


def _count(table: Table, viewer_id: str, snapshot_id: int | None = None) -> int:
    scan = table.scan(row_filter=EqualTo("viewer_id", viewer_id), snapshot_id=snapshot_id)
    return scan.to_arrow().num_rows


def files_holding(tables: list[Table], viewer_id: str) -> int:
    """Read every Parquet file under each table's location, referenced or not, and
    count those that still contain a row for this viewer. This is the physical check,
    below Iceberg, on local disk or S3. Files without a viewer_id column (position
    delete files, for example) can't hold the viewer and are skipped."""
    hits = 0
    for table in tables:
        store = table_store(table)
        for f in store.files(table.location().rstrip("/") + "/data", ".parquet"):
            with store.open(f.path) as fh:
                pf = pq.ParquetFile(fh)
                if "viewer_id" not in pf.schema_arrow.names:
                    continue
                column = pf.read(columns=["viewer_id"]).column("viewer_id")
                if pc.any(pc.equal(column, viewer_id)).as_py():
                    hits += 1
    return hits


def _mentions(value: object, needle: bytes) -> bool:
    if isinstance(value, (bytes, bytearray)):
        return needle in value
    if isinstance(value, str):
        return needle.decode() in value
    if isinstance(value, dict):
        return any(_mentions(v, needle) for v in value.values())
    if isinstance(value, (list, tuple)):
        return any(_mentions(v, needle) for v in value)
    return False


def manifests_holding(tables: list[Table], viewer_id: str) -> int:
    """Decode every Avro manifest and manifest list under each table's location,
    referenced or not, and count those that mention this viewer (for example as a
    column min or max). The files are deflate-compressed, so a byte search would
    prove nothing."""
    needle = viewer_id.encode()
    hits = 0
    for table in tables:
        store = table_store(table)
        for f in store.files(table.location().rstrip("/") + "/metadata", ".avro", recursive=False):
            with store.open(f.path) as fh:
                if any(_mentions(record, needle) for record in fastavro.reader(fh)):
                    hits += 1
    return hits


def in_column_bounds(table: Table, viewer_id: str) -> int:
    """Iceberg manifests keep each file's min and max value per column. A viewer id
    that is some file's min or max survives in metadata even after its rows are gone,
    so the proof checks the bounds of every live file too. Returns the number of
    bounds that contain the id."""
    table.refresh()
    snapshot = table.current_snapshot()
    if snapshot is None or not snapshot.manifests(table.io):
        return 0
    files = table.inspect.files()
    needle = viewer_id.encode()
    hits = 0
    for column in ("lower_bounds", "upper_bounds"):
        for entry in files.column(column).to_pylist():
            for _field_id, value in entry or []:
                if value is not None and needle in value:
                    hits += 1
    return hits


def erase_viewer(tables: list[Table], viewer_id: str) -> ErasureReport:
    before_ids = {}
    rows_before = 0
    bounds_before = sum(in_column_bounds(t, viewer_id) for t in tables)
    affected: dict[str, set] = {}
    for t in tables:
        t.refresh()
        before_ids[t.name()] = t.current_snapshot().snapshot_id
        mine = t.scan(
            row_filter=EqualTo("viewer_id", viewer_id), selected_fields=("event_ts",)
        ).to_arrow()
        rows_before += mine.num_rows
        affected[t.name()] = {ts.date() for ts in mine.column("event_ts").to_pylist()}

    for t in tables:
        if affected[t.name()]:
            t.delete(EqualTo("viewer_id", viewer_id), snapshot_properties={"adlake.op": "erasure"})
            t.refresh()

    in_current = sum(_count(t, viewer_id) for t in tables)
    reachable = sum(_count(t, viewer_id, before_ids[t.name()]) for t in tables)
    on_disk_before = files_holding(tables, viewer_id)
    manifests_before = manifests_holding(tables, viewer_id)

    for t in tables:  # seal: one more rewrite of the affected days
        days = affected[t.name()]
        if days:
            scope = day_range(days)
            remaining = t.scan(row_filter=scope).to_arrow()
            with warnings.catch_warnings():
                if not len(remaining):
                    # An empty seal still retires the last delete manifest.
                    warnings.filterwarnings(
                        "ignore", message="Delete operation did not match any records"
                    )
                t.overwrite(
                    remaining,
                    overwrite_filter=scope,
                    snapshot_properties={"adlake.op": "erasure-seal"},
                )
            t.refresh()

    expired = removed = 0
    for t in tables:
        expired += expire_snapshots(t)
        removed += remove_orphan_files(t, older_than_seconds=0).orphan_files_removed

    return ErasureReport(
        viewer_id=viewer_id,
        rows_before=rows_before,
        rows_in_current_after_delete=in_current,
        rows_still_reachable_by_time_travel=reachable,
        files_holding_viewer_before_cleanup=on_disk_before,
        bounds_holding_viewer_before=bounds_before,
        snapshots_expired=expired,
        orphan_files_removed=removed,
        files_holding_viewer_after=files_holding(tables, viewer_id),
        manifests_holding_viewer_before_cleanup=manifests_before,
        manifests_holding_viewer_after=manifests_holding(tables, viewer_id),
        bounds_holding_viewer_after=sum(in_column_bounds(t, viewer_id) for t in tables),
    )
