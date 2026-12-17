"""The catalog and the two Iceberg tables.

`raw_beacons` is the landing table: every beacon once, append-only.
`fact_ad_impressions` is the billing table: one row per impression, rebuilt per
event day from the raw beacons.

Both use hidden partitioning on event time, `day(event_ts)`. Queries filter on
`event_ts` and Iceberg prunes files by day. There is no `event_date` column for a
writer to get wrong, and a late beacon lands in the day it aired, not the day it
arrived.
"""

from __future__ import annotations

import hashlib
import os
import tempfile
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NamespaceAlreadyExistsError
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.transforms import BucketTransform, DayTransform
from pyiceberg.types import (
    BooleanType,
    DateType,
    IntegerType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)

NAMESPACE = os.environ.get("ADLAKE_NAMESPACE", "ads")
RAW = f"{NAMESPACE}.raw_beacons"
FACT = f"{NAMESPACE}.fact_ad_impressions"
LEDGER = f"{NAMESPACE}.load_ledger"
OFFSETS = f"{NAMESPACE}.stream_offsets"
BILLING = f"{NAMESPACE}.billing_daily"
ADJUSTMENTS = f"{NAMESPACE}.billing_adjustments"
ERASURES = f"{NAMESPACE}.erasure_log"
ALERTS = f"{NAMESPACE}.pacing_alerts"
CAMPAIGN_BUCKETS = 8

RAW_SCHEMA = Schema(
    NestedField(1, "beacon_id", StringType(), required=True),
    NestedField(2, "impression_id", StringType()),
    NestedField(3, "ad_request_id", StringType(), required=True),
    NestedField(4, "campaign_id", StringType()),
    NestedField(5, "viewer_id", StringType()),
    NestedField(6, "device_type", StringType()),
    NestedField(7, "event_type", StringType(), required=True),
    NestedField(8, "event_ts", TimestampType(), required=True),
    NestedField(9, "received_ts", TimestampType(), required=True),
)

FACT_SCHEMA = Schema(
    NestedField(1, "impression_id", StringType(), required=True),
    NestedField(2, "ad_request_id", StringType(), required=True),
    NestedField(3, "campaign_id", StringType()),
    NestedField(4, "viewer_id", StringType()),
    NestedField(5, "device_type", StringType()),
    NestedField(6, "event_ts", TimestampType(), required=True),
    NestedField(7, "first_received_ts", TimestampType(), required=True),
    NestedField(8, "reached_q25", BooleanType(), required=True),
    NestedField(9, "reached_q50", BooleanType(), required=True),
    NestedField(10, "reached_q75", BooleanType(), required=True),
    NestedField(11, "completed", BooleanType(), required=True),
    NestedField(12, "skipped", BooleanType(), required=True),
    NestedField(13, "watched_ms", LongType(), required=True),
)

LEDGER_SCHEMA = Schema(
    NestedField(1, "batch_id", StringType(), required=True),
    NestedField(2, "loaded_at", TimestampType(), required=True),
    NestedField(3, "new_beacons", LongType(), required=True),
)

OFFSETS_SCHEMA = Schema(
    NestedField(1, "partition", IntegerType(), required=True),
    NestedField(2, "next_offset", LongType(), required=True),
    NestedField(3, "batch_id", StringType(), required=True),
    NestedField(4, "committed_at", TimestampType(), required=True),
    NestedField(5, "watermark", TimestampType()),
)

BILLING_SCHEMA = Schema(
    NestedField(1, "campaign_id", StringType(), required=True),
    NestedField(2, "day", DateType(), required=True),
    NestedField(3, "impressions", LongType(), required=True),
    NestedField(4, "completions", LongType(), required=True),
    NestedField(5, "closed_at", TimestampType(), required=True),
    NestedField(6, "watermark", TimestampType(), required=True),
)

ADJUSTMENTS_SCHEMA = Schema(
    NestedField(1, "campaign_id", StringType(), required=True),
    NestedField(2, "day", DateType(), required=True),
    NestedField(3, "delta_impressions", LongType(), required=True),
    NestedField(4, "delta_completions", LongType(), required=True),
    NestedField(5, "reason", StringType(), required=True),
    NestedField(6, "batch_id", StringType(), required=True),
    NestedField(7, "recorded_at", TimestampType(), required=True),
)

ERASURES_SCHEMA = Schema(
    NestedField(1, "request_id", StringType(), required=True),
    NestedField(2, "campaign_id", StringType(), required=True),
    NestedField(3, "day", DateType(), required=True),
    NestedField(4, "impressions_removed", LongType(), required=True),
    NestedField(5, "completions_removed", LongType(), required=True),
    NestedField(6, "erased_at", TimestampType(), required=True),
)

ALERTS_SCHEMA = Schema(
    NestedField(1, "campaign_id", StringType(), required=True),
    NestedField(2, "day", DateType(), required=True),
    NestedField(3, "budget", LongType(), required=True),
    NestedField(4, "hit_at", TimestampType(), required=True),
    NestedField(5, "detected_at", TimestampType(), required=True),
    NestedField(6, "batch_id", StringType(), required=True),
)

RAW_SPEC = PartitionSpec(PartitionField(8, 1000, DayTransform(), "event_day"))
FACT_SPEC = PartitionSpec(
    PartitionField(6, 1000, DayTransform(), "event_day"),
    PartitionField(3, 1001, BucketTransform(CAMPAIGN_BUCKETS), "campaign_bucket"),
)

PROPS = {"format-version": "2", "write.target-file-size-bytes": str(128 * 1024 * 1024)}


def _s3_properties() -> dict[str, str]:
    """S3 settings from the environment, for MinIO or AWS. Only what's set is passed."""
    env = {
        "s3.endpoint": os.environ.get("ADLAKE_S3_ENDPOINT"),
        "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID"),
        "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY"),
        "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
    }
    props = {k: v for k, v in env.items() if v}
    if "s3.endpoint" in props:
        props["s3.path-style-access"] = "true"
    return props


def catalog(warehouse: str | Path) -> Catalog:
    """The Iceberg catalog.

    - `ADLAKE_REST_URI` set: an Iceberg REST catalog, with the warehouse in object
      storage (`ADLAKE_WAREHOUSE`, default `s3://warehouse/`).
    - `warehouse` is an `s3://` URI: tables in object storage, catalog in a local
      SQLite file.
    - Otherwise: everything under a local folder.
    """
    rest = os.environ.get("ADLAKE_REST_URI")
    if rest:
        return RestCatalog(
            "adlake",
            uri=rest,
            warehouse=os.environ.get("ADLAKE_WAREHOUSE", "s3://warehouse/"),
            **_s3_properties(),
        )
    text = str(warehouse)
    if text.startswith("s3://"):
        key = hashlib.sha256(text.encode()).hexdigest()[:12]
        db = Path(tempfile.gettempdir()) / f"adlake-catalog-{key}.db"
        return SqlCatalog("adlake", uri=f"sqlite:///{db}", warehouse=text, **_s3_properties())
    local = Path(text).resolve()
    (local / "data").mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "adlake",
        uri=f"sqlite:///{local / 'catalog.db'}",
        warehouse=f"file://{local / 'data'}",
    )


class DemoError(Exception):
    """A demo configuration the caller can correct."""


def demo_catalog(warehouse: str) -> tuple[str, Catalog]:
    """Reserve a fresh catalog before running maintenance or viewer erasure."""
    if not warehouse.strip():
        raise DemoError("--warehouse needs a directory or an s3:// URI")
    if os.environ.get("ADLAKE_REST_URI") or warehouse.startswith("s3://"):
        cat = catalog(warehouse)
        # With direct S3 the local SQLite catalog can be lost while objects
        # survive. Give the demo its own prefix even on a brand new machine.
        props = {}
        if isinstance(cat, SqlCatalog):
            props["location"] = f"{warehouse.rstrip('/')}/adlake-run-{uuid4().hex}"
        try:
            cat.create_namespace(NAMESPACE, properties=props)
        except NamespaceAlreadyExistsError as exc:
            cat.close()
            raise DemoError(
                f"Namespace {NAMESPACE!r} exists. Set ADLAKE_NAMESPACE to a fresh demo namespace."
            ) from exc
        return warehouse, cat

    if "://" in warehouse:
        raise DemoError("--warehouse needs a local directory or an s3:// URI")
    path = Path(warehouse).expanduser()
    try:
        try:
            path.mkdir(parents=True)
        except FileExistsError:
            if not path.is_dir():
                raise DemoError(
                    f"{path} is not a directory. Choose a new --warehouse folder."
                ) from None
            path = Path(tempfile.mkdtemp(prefix="adlake-run-", dir=path))
            print(f"  Preserving existing folder. New warehouse: {path}", flush=True)
    except OSError as exc:
        raise DemoError(
            f"Cannot create a warehouse at {path}. Choose a writable --warehouse folder."
        ) from exc
    return str(path), catalog(path)


def ledger(cat: Catalog) -> Table:
    """The load ledger: one row per batch that finished loading. Snapshot summaries
    would vanish when old snapshots expire; the ledger keeps the idempotency keys."""
    if cat.table_exists(LEDGER):
        return cat.load_table(LEDGER)
    return cat.create_table(LEDGER, LEDGER_SCHEMA, properties=PROPS)


def small_table(cat: Catalog, name: str, schema: Schema) -> Table:
    """Create an unpartitioned bookkeeping table if it doesn't exist."""
    if (NAMESPACE,) not in cat.list_namespaces():
        cat.create_namespace(NAMESPACE)
    if cat.table_exists(name):
        return cat.load_table(name)
    return cat.create_table(name, schema, properties=PROPS)


def ensure_tables(cat: Catalog) -> tuple[Table, Table]:
    """Create both tables if missing. Each starts with an empty snapshot, so a
    write-audit-publish branch always has something to branch from."""
    if (NAMESPACE,) not in cat.list_namespaces():
        cat.create_namespace(NAMESPACE)
    out = []
    for name, schema, spec in ((RAW, RAW_SCHEMA, RAW_SPEC), (FACT, FACT_SCHEMA, FACT_SPEC)):
        if cat.table_exists(name):
            out.append(cat.load_table(name))
            continue
        table = cat.create_table(name, schema, partition_spec=spec, properties=PROPS)
        table.append(arrow_schema(schema).empty_table())
        out.append(table)
    ledger(cat)
    return out[0], out[1]


def arrow_schema(schema: Schema) -> pa.Schema:
    return schema.as_arrow()
