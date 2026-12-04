"""Idempotent micro-batch loading.

For each arrival batch:
1. Skip it if raw_beacons already records its batch id (the idempotency key).
2. Drop beacons already seen, by beacon_id, within the batch and against the table.
3. Find the event days the batch touches, plus the day before each (an ad that
   starts at 23:59:50 sends its quartiles after midnight).
4. Rebuild those days of fact_ad_impressions from every beacon seen so far, and
   publish them through write-audit-publish.
5. Only then append the new beacons, and record the batch in the load ledger.

If the process dies between 4 and 5, rerunning the batch rebuilds the same days
from the same inputs and publishes the same rows. If it dies after appending the beacons
but before the ledger row, the rerun finds every beacon already seen, rebuilds the
same days and records the batch. Once the ledger has it, the batch is skipped.
Either way a rerun changes nothing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.expressions import (
    AlwaysFalse,
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThan,
    Or,
)
from pyiceberg.table import Table

from adlake.generator import Batch
from adlake.transform import build_impressions, dedupe
from adlake.wap import PublishResult, write_audit_publish


@dataclass
class LoadResult:
    batch_id: str
    status: str  # "published" | "rejected" | "skipped"
    new_beacons: int = 0
    days_rebuilt: int = 0
    publish: PublishResult | None = None


def loaded_batch_ids(ledger: Table) -> set[str]:
    ledger.refresh()
    return set(ledger.scan(selected_fields=("batch_id",)).to_arrow().column("batch_id").to_pylist())


def day_range(days: set[date]) -> BooleanExpression:
    expr: BooleanExpression = AlwaysFalse()
    for d in sorted(days):
        lo = datetime.combine(d, datetime.min.time())
        hi = lo + timedelta(days=1)
        expr = Or(
            expr,
            And(
                GreaterThanOrEqual("event_ts", lo.isoformat()), LessThan("event_ts", hi.isoformat())
            ),
        )
    return expr


def load_batch(raw: Table, fact: Table, ledger: Table, batch: Batch) -> LoadResult:
    if batch.batch_id in loaded_batch_ids(ledger):
        return LoadResult(batch.batch_id, "skipped")

    incoming = dedupe(batch.beacons)
    touched = {ts.date() for ts in incoming.column("event_ts").to_pylist()}
    window = (
        touched
        | {d - timedelta(days=1) for d in touched}
        | {d + timedelta(days=1) for d in touched}
    )
    existing = raw.scan(row_filter=day_range(window)).to_arrow()
    seen = pc.is_in(incoming.column("beacon_id"), value_set=existing.column("beacon_id"))
    new = incoming.filter(pc.invert(seen))

    rebuild_days = touched | {d - timedelta(days=1) for d in touched}
    all_beacons = pa.concat_tables([existing.cast(new.schema), new])
    impressions = build_impressions(all_beacons)
    in_days = pc.is_in(
        pc.cast(impressions.column("event_ts"), pa.date32()),
        value_set=pa.array(sorted(rebuild_days), pa.date32()),
    )
    rows = impressions.filter(in_days)
    raw_in_scope = all_beacons.filter(
        pc.is_in(
            pc.cast(all_beacons.column("event_ts"), pa.date32()),
            value_set=pa.array(sorted(rebuild_days), pa.date32()),
        )
    )

    published = write_audit_publish(
        fact, rows, day_range(rebuild_days), raw_in_scope, batch.batch_id
    )
    if not published.published:
        return LoadResult(batch.batch_id, "rejected", len(new), len(rebuild_days), published)

    raw.append(new, snapshot_properties={"adlake.batch-id": batch.batch_id})
    ledger.append(
        pa.table(
            {
                "batch_id": [batch.batch_id],
                "loaded_at": pa.array([datetime.now(UTC).replace(tzinfo=None)], pa.timestamp("us")),
                "new_beacons": pa.array([len(new)], pa.int64()),
            },
            schema=ledger.schema().as_arrow(),
        )
    )
    return LoadResult(batch.batch_id, "published", len(new), len(rebuild_days), published)
