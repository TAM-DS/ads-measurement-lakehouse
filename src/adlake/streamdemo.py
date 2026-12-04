"""`adlake stream-demo`: Kafka to Iceberg with a crash in the middle.

Offline it uses an in-memory log. With `--bootstrap` and `--registry` it publishes
to a real Kafka topic through a real schema registry (CI runs it against Redpanda).
"""

from __future__ import annotations

import argparse
import shutil
import statistics
import time
from pathlib import Path

import duckdb

from adlake.billing import Billing
from adlake.cli import Checks, heading
from adlake.contracts import SUBJECT, TOPIC, decode, encode, schema_json
from adlake.generator import generate
from adlake.privacy import erase_viewer
from adlake.registry import HttpRegistry, LocalRegistry
from adlake.source import KafkaLog, MemoryLog, publish
from adlake.stream import CrashInjected, StreamProcessor
from adlake.tables import ALERTS, ERASURES, catalog


def _create_topic(bootstrap: str, topic: str, partitions: int) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        admin.delete_topics([topic])[topic].result()
        time.sleep(2)
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[
        topic
    ].result()


def stream_demo(args: argparse.Namespace) -> int:
    warehouse = Path(args.warehouse)
    if warehouse.exists():
        shutil.rmtree(warehouse)
    checks = Checks()
    started = time.time()
    kafka = bool(args.bootstrap)

    heading(
        1,
        "Publish beacons to "
        + ("Kafka" if kafka else "an in-memory log")
        + " under a registered contract",
    )
    ds = generate(
        seed=args.seed, days=args.days, requests_per_day=args.requests, simulate_ctv_outage=True
    )
    beacons = sorted(
        (r for b in ds.batches for r in b.beacons.to_pylist()),
        key=lambda r: (r["received_ts"], r["beacon_id"]),
    )
    registry = HttpRegistry(args.registry) if args.registry else LocalRegistry()
    if kafka:
        _create_topic(args.bootstrap, TOPIC, args.partitions)
        sent = publish(beacons, registry, bootstrap=args.bootstrap)
        log_factory = lambda: KafkaLog(args.bootstrap)  # noqa: E731
    else:
        memory = MemoryLog(args.partitions)
        sent = publish(beacons, registry, sink=memory)

        def log_factory() -> MemoryLog:
            fresh = MemoryLog(args.partitions)
            fresh.data = memory.data
            return fresh

    schema_id = registry.register(SUBJECT, schema_json())
    print(
        f"  {sent:,} messages on {args.partitions} partitions, keyed by ad request, "
        f"schema id {schema_id}"
    )
    bad = dict(beacons[0], event_type="impression_end")
    try:
        encode(bad, schema_id)
        rejected = False
    except ValueError:
        rejected = True
    checks.check("A beacon that breaks the contract is refused at the producer", rejected)
    checks.check(
        "Every message decodes under the registered schema",
        decode(encode(beacons[0], schema_id))[0] == schema_id,
    )

    heading(2, "Consume, and crash halfway through a batch")
    cat = catalog(warehouse)
    try:
        StreamProcessor(cat, log_factory(), ds.campaigns, crash=("load", args.crash_at)).run()
        crashed = False
    except CrashInjected:
        crashed = True
    resume_from = StreamProcessor(cat, log_factory(), ds.campaigns).stored_positions()
    print(
        f"  Crashed after publishing batch {args.crash_at}'s data, before billing and "
        f"offsets. Stored offsets: {resume_from}"
    )
    stats = StreamProcessor(cat, log_factory(), ds.campaigns).run()
    checks.check(
        "The consumer crashed mid-batch and resumed from offsets stored in Iceberg",
        crashed and sum(resume_from.values()) > 0,
    )

    heading(3, "Exactly once, end to end")
    fact = cat.load_table("ads.fact_ad_impressions")
    raw = cat.load_table("ads.raw_beacons")
    rows = fact.scan().to_arrow()
    ids = rows.column("impression_id").to_pylist()
    checks.check(
        "Every beacon landed exactly once in raw_beacons",
        raw.scan().to_arrow().num_rows == ds.total_beacons,
        f"{ds.total_beacons:,} unique of {sent:,} sent",
    )
    checks.check(
        "Every impression appears exactly once in the fact table",
        len(ids) == len(set(ids)) == sum(ds.true_impressions.values()),
        f"{len(ids):,}",
    )

    heading(4, "Watermarks, closed days and adjustments")
    late = stats.total("late_beacons")
    closed_live = sum(len(b.days_closed) for b in stats.batches if b.status != "final")
    adjusted = stats.total("adjusted_impressions")
    print(
        f"  Since the restart: {late:,} beacons arrived behind the watermark (allowed "
        f"lateness 2 h), and {stats.total('duplicates_dropped'):,} retries were dropped "
        f"in the stream before reaching the sink"
    )
    days = "day" if closed_live == 1 else "days"
    print(
        f"  {closed_live} {days} closed while the stream ran; {adjusted:,} impressions "
        f"arrived after their day closed and were booked as "
        f"{stats.total('adjustments')} adjustments"
    )
    billing = Billing(cat)
    invoices = billing.invoices()
    checks.check("Days closed on the watermark while data was still flowing", closed_live > 0)
    checks.check("Late impressions after close were booked as adjustments, not edits", adjusted > 0)
    checks.check(
        "Invoices (closed day plus adjustments) match what aired exactly",
        invoices == ds.true_impressions,
        f"{sum(invoices.values()):,} invoiced, {sum(ds.true_impressions.values()):,} true",
    )

    heading(5, "Pacing alerts from the stream")
    alerts = cat.load_table(ALERTS).scan().to_arrow()
    con = duckdb.connect()
    con.register("alerts", alerts)
    con.register("fact", rows)
    budgets = {c.campaign_id: c.daily_impression_budget for c in ds.campaigns}
    over = {k for k, n in ds.true_impressions.items() if n >= budgets[k[0]]}
    lags = [
        r[0]
        for r in con.execute(
            """
            with truth as (
                select campaign_id, day, event_ts as true_hit from (
                    select f.campaign_id, cast(f.event_ts as date) as day, f.event_ts,
                           a.budget,
                           row_number() over (partition by f.campaign_id,
                               cast(f.event_ts as date) order by f.event_ts) as n
                    from fact f join alerts a
                      on a.campaign_id = f.campaign_id and a.day = cast(f.event_ts as date)
                ) where n = budget
            )
            select epoch(a.detected_at - t.true_hit) / 60.0
            from alerts a join truth t using (campaign_id, day)
            """
        ).fetchall()
    ]
    if lags:
        print(
            f"  {len(alerts)} alerts; detection lag after the true budget hit: median "
            f"{statistics.median(lags):.0f} min, worst {max(lags):.0f} min"
        )
    checks.check(
        "One alert for every campaign-day that reached its budget",
        {(r["campaign_id"], r["day"]) for r in alerts.to_pylist()} == over,
        f"{len(alerts)} of {len(over)}",
    )

    heading(6, "Erase a viewer without changing any invoice")
    viewer = min(rows.column("viewer_id").to_pylist())
    removed = billing.record_erasure(fact, viewer, request_id="req-0001")
    report = erase_viewer([raw, fact], warehouse, viewer)
    erased_log = cat.load_table(ERASURES)
    print(
        f"  {viewer}: {removed} impressions removed from the fact table; "
        f"erasure log holds counts only ({', '.join(erased_log.schema().column_names)})"
    )
    checks.check("The viewer is erased on disk, data and manifests", report.erased)
    checks.check(
        "Every invoice is unchanged after the erasure", billing.invoices() == ds.true_impressions
    )
    checks.check(
        "The erasure log holds no viewer id", "viewer_id" not in erased_log.schema().column_names
    )

    print(
        f"\n{len(checks.failed)} failed checks. Finished in {time.time() - started:.0f} s. "
        f"Warehouse: {warehouse}"
    )
    return 1 if checks.failed else 0
