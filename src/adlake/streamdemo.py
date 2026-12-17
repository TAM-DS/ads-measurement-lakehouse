"""`adlake stream-demo`: Kafka to Iceberg with a crash in the middle.

Offline it uses an in-memory log. With `--bootstrap` and `--registry` it publishes
to a real Kafka topic through a real schema registry (CI runs it against Redpanda).
"""

from __future__ import annotations

import argparse
import statistics
import time
from datetime import timedelta
from importlib.util import find_spec
from uuid import uuid4

import duckdb

from adlake.billing import Billing
from adlake.cli import Checks, heading
from adlake.contracts import TOPIC, decode, encode, schema_json
from adlake.generator import generate
from adlake.privacy import erase_viewer
from adlake.registry import HttpRegistry, LocalRegistry
from adlake.source import KafkaLog, MemoryLog, publish
from adlake.stream import CrashInjected, StreamProcessor
from adlake.tables import ALERTS, ERASURES, FACT, RAW, DemoError, demo_catalog


def _create_topic(bootstrap: str, topic: str, partitions: int) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap})
    admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[
        topic
    ].result()


def stream_demo(args: argparse.Namespace) -> int:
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
    crash_at = args.crash_at or min(20, len(ds.batches))
    if crash_at > len(ds.batches):
        raise DemoError(f"--crash-at must be between 1 and {len(ds.batches)} for this sample.")
    if kafka and find_spec("confluent_kafka") is None:
        raise DemoError("Install confluent-kafka or omit --bootstrap for the local demo.")
    warehouse, cat = demo_catalog(args.warehouse)
    beacons = sorted(
        (r for b in ds.batches for r in b.beacons.to_pylist()),
        key=lambda r: (r["received_ts"], r["beacon_id"]),
    )
    registry = HttpRegistry(args.registry) if args.registry else LocalRegistry()
    topic = f"{TOPIC}_{uuid4().hex}" if kafka or args.registry else TOPIC
    if kafka:
        _create_topic(args.bootstrap, topic, args.partitions)
        print(f"  Created demo topic: {topic}", flush=True)
        sent = publish(beacons, registry, bootstrap=args.bootstrap, topic=topic)

        def log_factory() -> KafkaLog:
            return KafkaLog(args.bootstrap, topic)
    else:
        memory = MemoryLog(args.partitions)
        sent = publish(beacons, registry, sink=memory, topic=topic)

        def log_factory() -> MemoryLog:
            fresh = MemoryLog(args.partitions)
            fresh.data = memory.data
            return fresh

    schema_id = registry.register(f"{topic}-value", schema_json())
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
        all(decode(encode(b, schema_id)) == (schema_id, b) for b in beacons),
    )

    heading(2, "Consume, and crash halfway through a batch")
    first = log_factory()
    try:
        StreamProcessor(cat, first, ds.campaigns, crash=("load", crash_at)).run()
    except CrashInjected:
        pass
    else:
        checks.check("The consumer reached the requested crash point", False)
        return 1
    finally:
        if kafka:
            first.close()

    second = log_factory()
    try:
        resumed = StreamProcessor(cat, second, ds.campaigns)
        resume_from = resumed.stored_positions()
        print(
            f"  Crashed after publishing batch {crash_at}'s data, before billing and "
            f"offsets. Stored offsets: {resume_from}"
        )
        stats = resumed.run()
    finally:
        if kafka:
            second.close()
    # Before the first commit the correct restart position is the beginning.
    expected = sum(len(b.beacons) for b in ds.batches[: crash_at - 1])
    interrupted = ds.batches[crash_at - 1].arrival_start + timedelta(hours=1)
    checks.check(
        "The consumer replayed the interrupted batch and reached the end of the log",
        sum(resume_from.values()) == expected
        and stats.batches[0].batch_id == f"s{interrupted:%Y%m%dT%H%M}"
        and sum(resumed.stored_positions().values()) == sent,
    )

    heading(3, "Exactly once, end to end")
    fact = cat.load_table(FACT)
    raw = cat.load_table(RAW)
    rows = fact.scan().to_arrow()
    ids = rows.column("impression_id").to_pylist()
    raw_ids = raw.scan(selected_fields=("beacon_id",)).to_arrow().column("beacon_id").to_pylist()
    checks.check(
        "Every beacon landed exactly once in raw_beacons",
        len(raw_ids) == ds.total_beacons and set(raw_ids) == {b["beacon_id"] for b in beacons},
        f"{ds.total_beacons:,} unique of {sent:,} sent",
    )
    checks.check(
        "Every impression appears exactly once in the fact table",
        len(ids) == len(set(ids)) == sum(ds.true_impressions.values()),
        f"{len(ids):,}",
    )

    heading(4, "Watermarks, closed days and adjustments")
    late = stats.total("late_beacons")
    # Include days and adjustments committed before a user-selected late crash.
    billing = Billing(cat)
    closed_days = set(billing.daily.scan().to_arrow().column("day").to_pylist())
    closed_live = len(closed_days - set(stats.batches[-1].days_closed))
    adjustments = billing.adjustments.scan().to_arrow()
    adjusted = sum(adjustments.column("delta_impressions").to_pylist())
    print(
        f"  Since the restart: {late:,} beacons arrived behind the watermark (allowed "
        f"lateness 2 h), and {stats.total('duplicates_dropped'):,} retries were dropped "
        f"in the stream before reaching the sink"
    )
    days = "day" if closed_live == 1 else "days"
    print(
        f"  {closed_live} {days} closed while the stream ran; {adjusted:,} impressions "
        f"arrived after their day closed and were booked as "
        f"{len(adjustments)} adjustments"
    )
    invoices = billing.invoices()
    benchmark = (args.seed, args.days, args.requests, args.partitions) == (7, 2, 4000, 3)
    if benchmark or closed_live:
        checks.check("Days closed on the watermark while data was still flowing", closed_live > 0)
    else:
        checks.check(
            "All event days closed at end of input",
            closed_days == {d for _, d in ds.true_impressions},
        )
    if benchmark or adjusted:
        checks.check("Late impressions after close were booked as adjustments", adjusted > 0)
    else:
        print("  [INFO] No post-close impressions in this sample. Checking every invoice below.")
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
        len(alerts) == len(over)
        and {(r["campaign_id"], r["day"]) for r in alerts.to_pylist()} == over,
        f"{len(alerts)} of {len(over)}",
    )

    heading(6, "Erase a viewer without changing any invoice")
    viewer = min(rows.column("viewer_id").to_pylist(), default=beacons[0]["viewer_id"])
    removed = billing.record_erasure(fact, viewer, request_id="req-0001")
    report = erase_viewer([raw, fact], viewer)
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

    cat.close()
    print(
        f"\n{len(checks.failed)} failed checks. Finished in {time.time() - started:.0f} s. "
        f"Warehouse: {warehouse}"
    )
    return 1 if checks.failed else 0
