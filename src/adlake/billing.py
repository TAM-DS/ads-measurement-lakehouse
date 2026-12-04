"""Finalized billing: close each day once, then book late data as adjustments.

An invoice can't change after it's sent. So a day's billing is written once, to
`billing_daily`, when the event-time watermark passes the end of that day. After
that the row is never updated. Impressions that arrive later still land in the
fact table, and the difference is booked to `billing_adjustments` with the batch
that carried it. The invoice for a day is its closed row plus its adjustments.

Erasure does not un-bill. An ad that aired was delivered and is billable, and a
count per campaign per day is not personal data. Before a viewer's rows are
deleted, the counts being removed go to `erasure_log`, keyed by an opaque request
id, never the viewer id. Billing reads fact counts plus erased counts, so an
erasure changes the fact table without changing any invoice.

Every function here is idempotent: rerunning it after a crash books nothing twice,
because each one compares the fact table against what is already booked.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.table import Table

from adlake.tables import (
    ADJUSTMENTS,
    ADJUSTMENTS_SCHEMA,
    BILLING,
    BILLING_SCHEMA,
    ERASURES,
    ERASURES_SCHEMA,
    small_table,
)


def _now() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


@dataclass
class ReconcileResult:
    days_closed: list[date]
    adjustments: int
    adjusted_impressions: int


class Billing:
    def __init__(self, cat: Catalog) -> None:
        self.daily = small_table(cat, BILLING, BILLING_SCHEMA)
        self.adjustments = small_table(cat, ADJUSTMENTS, ADJUSTMENTS_SCHEMA)
        self.erasures = small_table(cat, ERASURES, ERASURES_SCHEMA)

    def _con(self, fact: Table) -> duckdb.DuckDBPyConnection:
        for t in (fact, self.daily, self.adjustments, self.erasures):
            t.refresh()
        con = duckdb.connect()
        con.register(
            "fact", fact.scan(selected_fields=("campaign_id", "event_ts", "completed")).to_arrow()
        )
        con.register("daily", self.daily.scan().to_arrow())
        con.register("adj", self.adjustments.scan().to_arrow())
        con.register("erased", self.erasures.scan().to_arrow())
        con.execute(
            """
            create temp view delivered as
            select campaign_id, day, sum(i) as impressions, sum(c) as completions from (
                select campaign_id, cast(event_ts as date) as day, count(*) as i,
                       count(*) filter (where completed) as c
                from fact group by all
                union all
                select campaign_id, day, sum(impressions_removed), sum(completions_removed)
                from erased group by all
            ) group by all
            """
        )
        return con

    def reconcile(self, fact: Table, watermark: datetime | None, batch_id: str) -> ReconcileResult:
        """Book adjustments for days already closed, then close days the watermark passed."""
        con = self._con(fact)
        now = _now()
        deltas = con.execute(
            """
            with booked as (
                select campaign_id, day, sum(i) as i, sum(c) as c from (
                    select campaign_id, day, impressions i, completions c from daily
                    union all
                    select campaign_id, day, delta_impressions, delta_completions from adj
                ) group by all
            )
            select d.campaign_id, d.day,
                   d.impressions - coalesce(b.i, 0), d.completions - coalesce(b.c, 0)
            from delivered d left join booked b using (campaign_id, day)
            where d.day in (select distinct day from daily)
              and (d.impressions <> coalesce(b.i, 0) or d.completions <> coalesce(b.c, 0))
            order by 2, 1
            """
        ).fetchall()
        if deltas:
            self.adjustments.append(
                pa.Table.from_pylist(
                    [
                        {
                            "campaign_id": c,
                            "day": d,
                            "delta_impressions": int(di),
                            "delta_completions": int(dc),
                            "reason": "late_after_close",
                            "batch_id": batch_id,
                            "recorded_at": now,
                        }
                        for c, d, di, dc in deltas
                    ],
                    schema=ADJUSTMENTS_SCHEMA.as_arrow(),
                )
            )

        closed: list[date] = []
        if watermark is not None:
            closed_days = {r[0] for r in con.execute("select distinct day from daily").fetchall()}
            open_days = [
                r[0]
                for r in con.execute("select distinct day from delivered order by 1").fetchall()
                if r[0] not in closed_days
            ]
            closed = [
                d
                for d in open_days
                if datetime.combine(d + timedelta(days=1), datetime.min.time()) <= watermark
            ]
            if closed:
                rows = con.execute(
                    "select campaign_id, day, impressions, completions from delivered "
                    "where day in (select unnest(?)) order by 2, 1",
                    [closed],
                ).fetchall()
                self.daily.append(
                    pa.Table.from_pylist(
                        [
                            {
                                "campaign_id": c,
                                "day": d,
                                "impressions": int(i),
                                "completions": int(n),
                                "closed_at": now,
                                "watermark": watermark,
                            }
                            for c, d, i, n in rows
                        ],
                        schema=BILLING_SCHEMA.as_arrow(),
                    )
                )
        return ReconcileResult(closed, len(deltas), sum(int(r[2]) for r in deltas))

    def invoices(self) -> dict[tuple[str, date], int]:
        """Impressions invoiced per campaign per day: the closed row plus adjustments."""
        self.daily.refresh()
        self.adjustments.refresh()
        con = duckdb.connect()
        con.register("daily", self.daily.scan().to_arrow())
        con.register("adj", self.adjustments.scan().to_arrow())
        return {
            (c, d): int(n)
            for c, d, n in con.execute(
                """
                select campaign_id, day, sum(n) from (
                    select campaign_id, day, impressions n from daily
                    union all select campaign_id, day, delta_impressions from adj
                ) group by all
                """
            ).fetchall()
        }

    def record_erasure(self, fact: Table, viewer_id: str, request_id: str) -> int:
        """Book the counts an erasure is about to remove. The viewer id is not stored.

        Call this before deleting the rows. A request id already in the log is not
        booked again, so a crashed erasure can simply be rerun."""
        self.erasures.refresh()
        done = self.erasures.scan(selected_fields=("request_id",)).to_arrow()
        if request_id in set(done.column("request_id").to_pylist()):
            return 0
        fact.refresh()
        rows = fact.scan(
            row_filter=EqualTo("viewer_id", viewer_id),
            selected_fields=("campaign_id", "event_ts", "completed"),
        ).to_arrow()
        if rows.num_rows == 0:
            return 0
        con = duckdb.connect()
        con.register("r", rows)
        counts = con.execute(
            "select campaign_id, cast(event_ts as date), count(*), "
            "count(*) filter (where completed) from r group by all"
        ).fetchall()
        now = _now()
        self.erasures.append(
            pa.Table.from_pylist(
                [
                    {
                        "request_id": request_id,
                        "campaign_id": c,
                        "day": d,
                        "impressions_removed": int(i),
                        "completions_removed": int(n),
                        "erased_at": now,
                    }
                    for c, d, i, n in counts
                ],
                schema=ERASURES_SCHEMA.as_arrow(),
            )
        )
        return rows.num_rows
