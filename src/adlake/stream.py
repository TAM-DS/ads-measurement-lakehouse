"""The stream processor: Kafka to Iceberg with event-time watermarks.

**Micro-batches are deterministic.** A trigger fires on a fixed processing-time
grid, by the time the server received each beacon. A batch holds, from every
partition, the beacons received before the trigger. Kafka keeps each partition in
order, so the same offsets always make the same batch, whatever the poll size or
the restart point. The batch id is the trigger time.

**The watermark tracks event time.** Each partition's watermark is the latest
event time it has seen, minus the allowed lateness. The stream's watermark is the
minimum across partitions, so one slow partition holds it back, as it should. A
partition with no data for `idle_timeout` of processing time stops holding it back,
so one quiet partition can't freeze billing for everyone.

**Late data is processed, never dropped.** A beacon older than the watermark still
goes to the lakehouse, because billing must match what aired. If its day is
already closed, billing books it as an adjustment.

**Offsets live in the sink.** After each batch, the processor writes the next
offset of every partition to an Iceberg table, after the data. On start it seeks
there. A crash anywhere replays at most one batch, and every step of a batch is
idempotent, so the result is the same as if nothing had failed.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog

from adlake.billing import Billing
from adlake.contracts import decode
from adlake.generator import BEACON_SCHEMA, Batch, Campaign
from adlake.load import load_batch
from adlake.source import Log, Record
from adlake.tables import (
    ALERTS,
    ALERTS_SCHEMA,
    OFFSETS,
    OFFSETS_SCHEMA,
    ensure_tables,
    ledger,
    small_table,
)

EPOCH = datetime(2000, 1, 1)


@dataclass
class StreamConfig:
    trigger: timedelta = timedelta(hours=1)
    allowed_lateness: timedelta = timedelta(hours=2)
    idle_timeout: timedelta = timedelta(hours=2)
    poll_size: int = 2000
    empty_polls_to_finish: int = 2


class CrashInjected(Exception):
    """Raised by the crash hook, to test recovery."""


class Watermark:
    def __init__(self, partitions: int, lateness: timedelta, idle: timedelta) -> None:
        self.lateness = lateness
        self.idle = idle
        self.max_event: dict[int, datetime] = {}
        self.last_seen: dict[int, datetime] = {}
        self.partitions = partitions
        self.floor: datetime | None = None  # restored on restart; never go below it

    def observe(self, partition: int, event_ts: datetime, received_ts: datetime) -> None:
        if event_ts > self.max_event.get(partition, datetime.min):
            self.max_event[partition] = event_ts
        if received_ts > self.last_seen.get(partition, datetime.min):
            self.last_seen[partition] = received_ts

    def current(self, now: datetime) -> datetime | None:
        """The stream watermark at processing time `now`. It never moves backwards,
        including across a restart."""
        computed = self._computed(now)
        if computed is not None and (self.floor is None or computed > self.floor):
            self.floor = computed
        return self.floor

    def _computed(self, now: datetime) -> datetime | None:
        active = [p for p in self.max_event if now - self.last_seen[p] <= self.idle]
        if not active:
            return None
        silent = [p for p in range(self.partitions) if p not in self.max_event]
        if silent and now - min(self.last_seen.values()) <= self.idle:
            return None  # some partition hasn't spoken yet and it's too early to call it idle
        return min(self.max_event[p] for p in active) - self.lateness


@dataclass
class BatchReport:
    batch_id: str
    beacons: int
    duplicates_dropped: int
    late_beacons: int
    watermark: datetime | None
    days_closed: list
    adjustments: int
    adjusted_impressions: int
    alerts: int
    status: str


@dataclass
class StreamStats:
    batches: list[BatchReport] = field(default_factory=list)

    def total(self, name: str) -> int:
        return sum(
            getattr(b, name) if not isinstance(getattr(b, name), list) else len(getattr(b, name))
            for b in self.batches
        )


class StreamProcessor:
    def __init__(
        self,
        cat: Catalog,
        log: Log,
        campaigns: list[Campaign],
        config: StreamConfig | None = None,
        crash: tuple[str, int] | None = None,
    ) -> None:
        self.cat = cat
        self.log = log
        self.campaigns = {c.campaign_id: c for c in campaigns}
        self.config = config or StreamConfig()
        self.raw, self.fact = ensure_tables(cat)
        self.ledger = ledger(cat)
        self.offsets = small_table(cat, OFFSETS, OFFSETS_SCHEMA)
        self.alerts = small_table(cat, ALERTS, ALERTS_SCHEMA)
        self.billing = Billing(cat)
        self.watermark = Watermark(
            log.partitions, self.config.allowed_lateness, self.config.idle_timeout
        )
        self.pending: dict[int, deque[tuple[Record, dict]]] = {
            p: deque() for p in range(log.partitions)
        }
        self.seen: dict[str, datetime] = {}
        # For recovery tests: ("load", n) or ("billing", n) raises after that step of the
        # n-th batch this processor handles.
        self.crash = crash
        self.handled = 0

    # -- offsets -----------------------------------------------------------------

    def stored_watermark(self) -> datetime | None:
        self.offsets.refresh()
        marks = [w for w in self.offsets.scan().to_arrow().column("watermark").to_pylist() if w]
        return max(marks) if marks else None

    def stored_positions(self) -> dict[int, int]:
        self.offsets.refresh()
        rows = self.offsets.scan().to_arrow()
        positions: dict[int, int] = {}
        for p, off in zip(
            rows.column("partition").to_pylist(),
            rows.column("next_offset").to_pylist(),
            strict=True,
        ):
            positions[p] = max(positions.get(p, 0), off)
        return positions

    def _store_positions(
        self, positions: dict[int, int], batch_id: str, watermark: datetime | None
    ) -> None:
        now = datetime.now(UTC).replace(tzinfo=None)
        self.offsets.append(
            pa.Table.from_pylist(
                [
                    {
                        "partition": p,
                        "next_offset": o,
                        "batch_id": batch_id,
                        "committed_at": now,
                        "watermark": watermark,
                    }
                    for p, o in sorted(positions.items())
                ],
                schema=OFFSETS_SCHEMA.as_arrow(),
            )
        )

    # -- main loop ---------------------------------------------------------------

    def run(self) -> StreamStats:
        stats = StreamStats()
        positions = self.stored_positions()
        self.watermark.floor = self.stored_watermark()
        self.log.seek(positions)
        next_pos = dict(positions)
        drained = False
        empty = 0
        while True:
            if not drained:
                records = self.log.poll(self.config.poll_size)
                for r in records:
                    self.pending[r.partition].append((r, decode(r.value)[1]))
                empty = 0 if records else empty + 1
                # Empty polls alone can mean a slow broker; the log is drained only when
                # every partition has also reached its end.
                drained = empty >= self.config.empty_polls_to_finish and all(
                    self.log.caught_up(p) for p in range(self.log.partitions)
                )
            heads = [q[0][1]["received_ts"] for q in self.pending.values() if q]
            if not heads:
                if drained:
                    break
                continue
            trigger_end = self._grid(min(heads)) + self.config.trigger
            # A trigger fires once each partition either has data past it or has nothing
            # more to give. Waiting for that is what keeps batches independent of how
            # the polls happened to split.
            ready = drained or all(
                (q and q[-1][1]["received_ts"] >= trigger_end) or self.log.caught_up(p)
                for p, q in self.pending.items()
            )
            if not ready:
                continue
            batch: list[tuple[Record, dict]] = []
            for q in self.pending.values():
                while q and q[0][1]["received_ts"] < trigger_end:
                    batch.append(q.popleft())
            for rec, _ in batch:
                next_pos[rec.partition] = max(next_pos.get(rec.partition, 0), rec.offset + 1)
            stats.batches.append(self._process(batch, trigger_end, dict(next_pos)))
        stats.batches.append(self._finish())
        return stats

    def _grid(self, ts: datetime) -> datetime:
        return EPOCH + ((ts - EPOCH) // self.config.trigger) * self.config.trigger

    def _process(
        self, batch: list[tuple[Record, dict]], trigger_end: datetime, positions: dict[int, int]
    ) -> BatchReport:
        batch_id = f"s{trigger_end:%Y%m%dT%H%M}"
        self.handled += 1
        before = self.watermark.floor  # the watermark as of the previous batch
        beacons, dupes, late = [], 0, 0
        for rec, b in batch:
            self.watermark.observe(rec.partition, b["event_ts"], b["received_ts"])
            if b["beacon_id"] in self.seen:
                dupes += 1
                continue
            self.seen[b["beacon_id"]] = b["event_ts"]
            if before is not None and b["event_ts"] < before:
                late += 1
            beacons.append(b)
        wm = self.watermark.current(trigger_end)
        self._evict(wm)

        status = "empty"
        if beacons:
            table = pa.Table.from_pylist(beacons, schema=BEACON_SCHEMA)
            status = load_batch(
                self.raw, self.fact, self.ledger, Batch(batch_id, trigger_end, table)
            ).status
            if status == "rejected":
                raise RuntimeError(f"batch {batch_id} failed its audit; stopping the stream")
        self._maybe_crash("load")
        rec = self.billing.reconcile(self.fact, wm, batch_id)
        alerts = self._pacing_alerts(trigger_end, batch_id)
        self._maybe_crash("billing")
        self._store_positions(positions, batch_id, wm)
        return BatchReport(
            batch_id,
            len(beacons),
            dupes,
            late,
            wm,
            rec.days_closed,
            rec.adjustments,
            rec.adjusted_impressions,
            alerts,
            status,
        )

    def _finish(self) -> BatchReport:
        """End of a bounded input: advance the watermark past everything and close all days."""
        rec = self.billing.reconcile(self.fact, datetime.max - timedelta(days=2), "s-final")
        return BatchReport(
            "s-final",
            0,
            0,
            0,
            None,
            rec.days_closed,
            rec.adjustments,
            rec.adjusted_impressions,
            0,
            "final",
        )

    def _evict(self, wm: datetime | None) -> None:
        """Forget beacon ids well past the watermark. The sink still deduplicates, so this
        only bounds memory; it is not what makes the stream correct."""
        if wm is None:
            return
        horizon = wm - timedelta(days=1)
        self.seen = {k: v for k, v in self.seen.items() if v >= horizon}

    def _maybe_crash(self, step: str) -> None:
        if self.crash and self.crash == (step, self.handled):
            raise CrashInjected(f"after {step} of batch {self.handled}")

    # -- pacing --------------------------------------------------------------------

    def _pacing_alerts(self, detected_at: datetime, batch_id: str) -> int:
        """Alert once per campaign-day when delivery reaches its budget. hit_at is the event
        time of the impression that used up the budget, as known at detection."""
        self.alerts.refresh()
        self.fact.refresh()
        done = {
            (c, d)
            for c, d in zip(
                self.alerts.scan().to_arrow().column("campaign_id").to_pylist(),
                self.alerts.scan().to_arrow().column("day").to_pylist(),
                strict=True,
            )
        }
        con = duckdb.connect()
        con.register("fact", self.fact.scan(selected_fields=("campaign_id", "event_ts")).to_arrow())
        con.register(
            "camps",
            pa.Table.from_pylist(
                [
                    {"campaign_id": c.campaign_id, "budget": c.daily_impression_budget}
                    for c in self.campaigns.values()
                ]
            ),
        )
        rows = con.execute(
            """
            select campaign_id, day, budget, event_ts from (
                select f.campaign_id, cast(f.event_ts as date) as day, c.budget, f.event_ts,
                       row_number() over (partition by f.campaign_id, cast(f.event_ts as date)
                                          order by f.event_ts) as n
                from fact f join camps c using (campaign_id)
            ) where n = budget
            """
        ).fetchall()
        new = [r for r in rows if (r[0], r[1]) not in done]
        if new:
            self.alerts.append(
                pa.Table.from_pylist(
                    [
                        {
                            "campaign_id": c,
                            "day": d,
                            "budget": int(b),
                            "hit_at": hit,
                            "detected_at": detected_at,
                            "batch_id": batch_id,
                        }
                        for c, d, b, hit in new
                    ],
                    schema=ALERTS_SCHEMA.as_arrow(),
                )
            )
        return len(new)
