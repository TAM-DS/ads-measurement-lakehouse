"""`adlake demo`: the whole story in one command, with a pass or fail on every claim."""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

import duckdb

from adlake.eventtime import ingestion_time_misattribution
from adlake.generator import corrupt_batch, generate
from adlake.load import load_batch
from adlake.maintenance import _fingerprint, cleanup, compact, file_stats, files_scanned
from adlake.pacing import pacing_report
from adlake.privacy import erase_viewer
from adlake.tables import DemoError, demo_catalog, ensure_tables, ledger

OK, FAIL = "PASS", "FAIL"


class Checks:
    def __init__(self) -> None:
        self.failed: list[str] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        print(f"  [{OK if ok else FAIL}] {name}" + (f": {detail}" if detail else ""))
        if not ok:
            self.failed.append(name)


def heading(n: int, text: str) -> None:
    print(f"\n{n}. {text}", flush=True)


def billing(fact_rows) -> dict:
    con = duckdb.connect()
    con.register("f", fact_rows)
    return {
        (c, d): n
        for c, d, n in con.execute(
            "select campaign_id, cast(event_ts as date), count(*) from f group by all"
        ).fetchall()
    }


def completions(fact_rows) -> dict:
    con = duckdb.connect()
    con.register("f", fact_rows)
    return {
        (c, d): n
        for c, d, n in con.execute(
            "select campaign_id, cast(event_ts as date), count(*) from f where completed "
            "group by all"
        ).fetchall()
    }


def demo(args: argparse.Namespace) -> int:
    checks = Checks()
    started = time.time()

    heading(1, "Generate synthetic ad beacons")
    ds = generate(
        seed=args.seed,
        days=args.days,
        requests_per_day=args.requests,
        simulate_ctv_outage=args.simulate_ctv_outage,
        batch_minutes=args.batch_minutes,
    )
    print(
        f"  {ds.total_beacons:,} beacons from {len(ds.campaigns)} campaigns over {args.days} "
        f"days, arriving in {len(ds.batches)} micro-batches of {args.batch_minutes} minutes"
    )
    if args.simulate_ctv_outage:
        print(
            f"  CTV outage: {ds.held_back_impressions:,} impressions held back up to 18 h, "
            f"{ds.duplicate_beacons:,} beacons resent by client retries"
        )
    print(f"  Ground truth: {sum(ds.true_impressions.values()):,} billable impressions")

    warehouse, cat = demo_catalog(args.warehouse)
    raw, fact = ensure_tables(cat)
    led = ledger(cat)

    heading(2, "Load every micro-batch through write-audit-publish")
    half = len(ds.batches) // 2
    statuses: Counter = Counter()
    for b in ds.batches[:half]:
        statuses[load_batch(raw, fact, led, b).status] += 1
    fact.refresh()
    main_before = fact.current_snapshot().snapshot_id
    bad = load_batch(raw, fact, led, corrupt_batch(ds.batches[half]))
    fact.refresh()
    checks.check(
        "A corrupted batch is rejected by the audit",
        bad.status == "rejected",
        ", ".join(f"{k} ({v})" for k, v in bad.publish.audit.failures.items()),
    )
    checks.check(
        "main did not move while the bad batch was rejected",
        fact.current_snapshot().snapshot_id == main_before,
    )
    checks.check("The rejected batch left no audit branch behind", set(fact.refs()) == {"main"})
    for b in ds.batches[half:]:
        statuses[load_batch(raw, fact, led, b).status] += 1
    checks.check(
        "Every good batch is published",
        statuses["published"] == len(ds.batches),
        f"{statuses['published']} of {len(ds.batches)}",
    )

    heading(3, "Billing against ground truth")
    fact.refresh()
    rows = fact.scan().to_arrow()
    got = billing(rows)
    checks.check(
        "Impressions per campaign per event day match ground truth exactly",
        got == ds.true_impressions,
        f"{sum(got.values()):,} billed, {sum(ds.true_impressions.values()):,} true",
    )
    checks.check(
        "Completions per campaign per event day match ground truth exactly",
        completions(rows) == ds.true_completions,
    )
    checks.check(
        "No impression is counted twice despite resent beacons",
        rows.num_rows == len(set(rows.column("impression_id").to_pylist())),
    )

    heading(4, "Rerun every batch: the load is idempotent")
    fingerprint = _fingerprint(rows)
    reruns = Counter(load_batch(raw, fact, led, b).status for b in ds.batches)
    fact.refresh()
    checks.check(
        "Every rerun is skipped by the load ledger", reruns == {"skipped": len(ds.batches)}
    )
    checks.check(
        "The billing table is unchanged after the rerun",
        _fingerprint(fact.scan().to_arrow()) == fingerprint,
    )

    heading(5, "Event time, not ingestion time")
    raw.refresh()
    raw_rows = raw.scan().to_arrow()
    mis = ingestion_time_misattribution(raw_rows)
    print(
        f"  An ingestion-time design would bill {mis.billed_to_wrong_day:,} impressions "
        f"({mis.share:.1%}) to the wrong day:"
    )
    for day, by_event, by_arrival, diff in mis.by_day:
        print(f"    {day}  aired {by_event:>6,}   arrived {by_arrival:>6,}   error {diff:+,}")
    if args.simulate_ctv_outage:
        if mis.billed_to_wrong_day or (args.seed, args.days, args.requests) == (7, 2, 4000):
            checks.check(
                "Late beacons exist, and event-time billing still matches truth",
                mis.billed_to_wrong_day > 0 and got == ds.true_impressions,
            )
        else:
            print("  [INFO] No impressions crossed midnight in this sample.")
    days = {d for _, d in ds.true_impressions}
    if days:
        one, total = files_scanned(fact, min(days))
        checks.check(
            "A one-day query reads only that day's files (hidden partition pruning)",
            0 < one < total if len(days) > 1 else one == total > 0,
            f"{one} of {total} data files across {len(days)} event day(s)",
        )
    else:
        print("  [INFO] All requests were unfilled. No impression files to prune.")

    heading(6, "Pacing signal")
    report = pacing_report(rows, ds.campaigns)
    over = [r for r in report if r["over_delivered"] > 0]
    for r in over[:6]:
        hit = r["budget_hit_at"].strftime("%H:%M") if r["budget_hit_at"] else "-"
        print(
            f"    {r['day']}  {r['campaign_id']}  {r['delivered']:>5} of {r['budget']:>4}  "
            f"budget used up at {hit}, then {r['over_delivered']} more served"
        )
    print(
        f"  {len(over)} of {len(report)} campaign-days over-delivered; "
        f"{sum(r['frequency_cap_excess'] for r in report):,} impressions over frequency caps"
    )
    checks.check(
        "Over-delivery equals impressions served after the budget-hit time",
        all(r["over_delivered"] == r["delivered"] - r["budget"] for r in over),
    )

    heading(7, "Table maintenance on raw_beacons")
    before = file_stats(raw)
    result = compact(raw)
    print(
        f"  Compaction: {before.data_files} files (avg {before.avg_kib:.0f} KiB) -> "
        f"{result.after.data_files} files (avg {result.after.avg_kib:.0f} KiB)"
    )
    checks.check("Compaction kept every row identical", result.rows_identical)
    if result.days_rewritten:
        checks.check("Compaction cut the file count", result.after.data_files < before.data_files)
    else:
        checks.check("No partition needed compaction. File count unchanged", result.after == before)
    clean_raw = cleanup(raw, older_than_seconds=0)
    clean_fact = cleanup(fact, older_than_seconds=0)
    expired = clean_raw.snapshots_expired + clean_fact.snapshots_expired
    orphans = clean_raw.orphan_files_removed + clean_fact.orphan_files_removed
    freed = (clean_raw.orphan_bytes_removed + clean_fact.orphan_bytes_removed) / 1e6
    print(f"  Expired {expired} snapshots, removed {orphans} orphan files ({freed:.1f} MB)")
    fact.refresh()
    checks.check(
        "Billing still matches ground truth after maintenance",
        billing(fact.scan().to_arrow()) == ds.true_impressions,
    )

    heading(8, "Erase one viewer, and prove it")
    # The lowest viewer id is the hardest case: it is a min value in the column
    # statistics of many files, so it lives in metadata as well as in data.
    viewer = min((rows if len(rows) else raw_rows).column("viewer_id").to_pylist())
    er = erase_viewer([raw, fact], viewer)
    print(
        f"  {viewer}: {er.rows_before} rows across both tables, and the min or max value "
        f"in {er.bounds_holding_viewer_before} file statistics"
    )
    print(
        f"  After the delete: {er.rows_in_current_after_delete} rows in the current snapshot, "
        f"but {er.rows_still_reachable_by_time_travel} still reachable by time travel and "
        f"{er.files_holding_viewer_before_cleanup} Parquet files and "
        f"{er.manifests_holding_viewer_before_cleanup} manifests on disk still holding them"
    )
    print(
        f"  After sealing the affected days, expiring {er.snapshots_expired} snapshots "
        f"and removing {er.orphan_files_removed} orphan files: "
        f"{er.files_holding_viewer_after} files hold the viewer, "
        f"{er.manifests_holding_viewer_after} manifests and "
        f"{er.bounds_holding_viewer_after} live file statistics mention it"
    )
    checks.check(
        "A delete alone is not an erasure (old snapshots still hold the rows)",
        er.rows_still_reachable_by_time_travel > 0,
    )
    checks.check(
        "After expiry and orphan removal, no Parquet file on disk holds the viewer",
        er.files_holding_viewer_after == 0,
    )
    checks.check(
        "No manifest on disk, live or old, still names the viewer",
        er.manifests_holding_viewer_before_cleanup > 0 and er.manifests_holding_viewer_after == 0,
    )
    checks.check(
        "No live file's column statistics still name the viewer",
        er.bounds_holding_viewer_before > 0 and er.bounds_holding_viewer_after == 0,
    )

    cat.close()
    print(
        f"\n{len(checks.failed)} failed checks. Finished in {time.time() - started:.0f} s. "
        f"Warehouse: {warehouse}"
    )
    return 1 if checks.failed else 0


def positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("enter a whole number greater than zero")
    return number


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="adlake")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("smoke", help="check the local installation with a temporary batch demo")
    d = sub.add_parser("demo", help="run the end-to-end demo with a check on every claim")
    d.set_defaults(batch_minutes=60)
    d.add_argument("--warehouse", default="./warehouse")
    d.add_argument("--seed", type=int, default=7)
    d.add_argument("--days", type=positive_int, default=2)
    d.add_argument("--requests", type=positive_int, default=4000, help="ad requests per day")
    d.add_argument(
        "--simulate-ctv-outage",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="hold back 10%% of impressions up to 18 h and resend 5%% of beacons (default: on)",
    )
    s = sub.add_parser("stream-demo", help="Kafka to Iceberg with watermarks and a crash")
    s.add_argument("--warehouse", default="./warehouse-stream")
    s.add_argument("--seed", type=int, default=7)
    s.add_argument("--days", type=positive_int, default=2)
    s.add_argument("--requests", type=positive_int, default=4000, help="ad requests per day")
    s.add_argument("--partitions", type=positive_int, default=3)
    s.add_argument(
        "--crash-at",
        type=positive_int,
        help="crash after publishing data (default: batch 20 or the last available batch)",
    )
    s.add_argument("--bootstrap", help="Kafka bootstrap servers; omit for an in-memory log")
    s.add_argument("--registry", help="schema registry URL; omit for an in-memory registry")
    if not (sys.argv[1:] if argv is None else argv):
        parser.print_help()
        return 0
    args = parser.parse_args(argv)
    try:
        return run(args)
    except DemoError as exc:
        parser.error(str(exc))


def run(args: argparse.Namespace) -> int:
    if args.command == "smoke":
        if os.environ.get("ADLAKE_REST_URI"):
            raise DemoError("Unset ADLAKE_REST_URI to run the local smoke check.")
        with tempfile.TemporaryDirectory(prefix="adlake-smoke-") as root:
            print("Local installation check. The temporary warehouse is removed on exit.")
            return demo(
                argparse.Namespace(
                    warehouse=str(Path(root) / "warehouse"),
                    days=2,
                    requests=120,
                    seed=7,
                    simulate_ctv_outage=True,
                    batch_minutes=720,
                )
            )
    if args.command == "demo":
        return demo(args)
    if args.command == "stream-demo":
        from adlake.streamdemo import stream_demo

        return stream_demo(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())
