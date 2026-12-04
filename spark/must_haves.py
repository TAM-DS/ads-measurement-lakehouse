"""The four must-haves, natively in Spark, on the tables PyIceberg wrote.

Runs against the Iceberg REST catalog and MinIO that the batch and stream demos
wrote to, so every check here is also a check that two engines share one copy of
the data. CI runs it after both demos:

    python spark/must_haves.py --batch-namespace batch --stream-namespace stream

Needs Java 17, PySpark 3.5 and network access to Maven for the Iceberg jars, so it
runs in CI, not offline.

1. One copy, two engines: Spark's billing equals PyIceberg's.
2. Merge-on-read erasure: DELETE writes delete files and rewrites no data, so the
   rows are hidden but still on disk. Then rewrite_data_files,
   rewrite_position_delete_files, rewrite_manifests and expire_snapshots make it
   physical, and the same on-disk proof as the PyIceberg path finds nothing.
3. Write-audit-publish with spark.wap.branch: a bad write is audited on its branch
   and dropped; a good one is fast-forwarded onto main.
4. Compaction with rewrite_data_files on the small files the stream left behind.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import UTC, datetime

from adlake.cli import Checks, heading
from adlake.maintenance import remove_orphan_files
from adlake.privacy import files_holding, in_column_bounds, manifests_holding
from adlake.tables import catalog

ICEBERG = "1.6.1"
CAT = "lake"


def spark_session():
    from pyspark.sql import SparkSession

    packages = ",".join(
        [
            f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG}",
            f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG}",
        ]
    )
    builder = (
        SparkSession.builder.appName("adlake-must-haves")
        .master("local[2]")
        .config("spark.jars.packages", packages)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config(f"spark.sql.catalog.{CAT}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CAT}.type", "rest")
        .config(f"spark.sql.catalog.{CAT}.uri", os.environ["ADLAKE_REST_URI"])
        .config(
            f"spark.sql.catalog.{CAT}.warehouse",
            os.environ.get("ADLAKE_WAREHOUSE", "s3://warehouse/"),
        )
        .config(f"spark.sql.catalog.{CAT}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CAT}.s3.endpoint", os.environ["ADLAKE_S3_ENDPOINT"])
        .config(f"spark.sql.catalog.{CAT}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{CAT}.client.region", os.environ.get("AWS_REGION", "us-east-1"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def pyiceberg_table(namespace: str, name: str):
    """The same table through PyIceberg and the same REST catalog."""
    return catalog("unused").load_table(f"{namespace}.{name}")


def billing_spark(spark, table: str) -> dict:
    rows = spark.sql(
        f"select campaign_id, cast(event_ts as date) as day, count(*) as n from {table} "
        "group by 1, 2"
    ).collect()
    return {(r["campaign_id"], r["day"]): r["n"] for r in rows}


def billing_pyiceberg(table) -> dict:
    import duckdb

    table.refresh()
    con = duckdb.connect()
    con.register("f", table.scan(selected_fields=("campaign_id", "event_ts")).to_arrow())
    return {
        (c, d): n
        for c, d, n in con.execute(
            "select campaign_id, cast(event_ts as date), count(*) from f group by all"
        ).fetchall()
    }


def file_counts(spark, table: str) -> tuple[int, int, set[str]]:
    rows = spark.sql(f"select content, file_path from {table}.files").collect()
    data = {r["file_path"] for r in rows if r["content"] == 0}
    deletes = sum(1 for r in rows if r["content"] != 0)
    return len(data), deletes, data


def now_sql() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-namespace", default="batch")
    parser.add_argument("--stream-namespace", default="stream")
    args = parser.parse_args()
    checks = Checks()
    started = time.time()
    spark = spark_session()
    ns = args.batch_namespace
    fact_name, raw_name = f"{CAT}.{ns}.fact_ad_impressions", f"{CAT}.{ns}.raw_beacons"

    heading(1, "One copy, two engines")
    fact_py = pyiceberg_table(ns, "fact_ad_impressions")
    raw_py = pyiceberg_table(ns, "raw_beacons")
    by_spark = billing_spark(spark, fact_name)
    by_py = billing_pyiceberg(fact_py)
    checks.check(
        "Spark and PyIceberg read the same billing from the same files",
        by_spark == by_py,
        f"{sum(by_spark.values()):,} impressions",
    )

    heading(2, "Merge-on-read erasure, made physical with Spark procedures")
    viewer = spark.sql(f"select min(viewer_id) as v from {fact_name}").first()["v"]
    for t in (fact_name, raw_name):
        spark.sql(
            f"alter table {t} set tblproperties ('write.delete.mode'='merge-on-read', "
            "'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read')"
        )
    before_snapshot = spark.sql(
        f"select snapshot_id from {fact_name}.snapshots order by committed_at desc limit 1"
    ).first()["snapshot_id"]
    rows_before = sum(
        spark.sql(f"select count(*) c from {t} where viewer_id = '{viewer}'").first()["c"]
        for t in (fact_name, raw_name)
    )
    data_before = {t: file_counts(spark, t)[2] for t in (fact_name, raw_name)}
    for t in (fact_name, raw_name):
        spark.sql(f"delete from {t} where viewer_id = '{viewer}'")
    after = {t: file_counts(spark, t) for t in (fact_name, raw_name)}
    delete_files = sum(a[1] for a in after.values())
    rewritten = sum(len(data_before[t] - after[t][2]) for t in after)
    visible = sum(
        spark.sql(f"select count(*) c from {t} where viewer_id = '{viewer}'").first()["c"]
        for t in (fact_name, raw_name)
    )
    tables = [fact_py, raw_py]
    for t in tables:
        t.refresh()
    on_disk = files_holding(tables, viewer)
    print(
        f"  {viewer}: {rows_before} rows. DELETE wrote {delete_files} delete files and "
        f"rewrote {rewritten} data files; {on_disk} data files still hold the rows"
    )
    checks.check(
        "Merge-on-read DELETE writes delete files and rewrites no data files",
        delete_files > 0 and rewritten == 0,
    )
    checks.check(
        "The viewer is hidden from queries but still on disk", visible == 0 and on_disk > 0
    )
    travel = spark.sql(
        f"select count(*) c from {fact_name} version as of {before_snapshot} "
        f"where viewer_id = '{viewer}'"
    ).first()["c"]
    checks.check(
        "Time travel to before the delete still finds the viewer", travel > 0, f"{travel} rows"
    )

    for t in (fact_name, raw_name):
        short = t.split(".", 1)[1]
        spark.sql(
            f"call {CAT}.system.rewrite_data_files(table => '{short}', "
            "options => map('delete-file-threshold', '1'))"
        )
        spark.sql(
            f"call {CAT}.system.rewrite_position_delete_files(table => '{short}', "
            "options => map('rewrite-all', 'true'))"
        )
        spark.sql(f"call {CAT}.system.rewrite_manifests(table => '{short}')")
        spark.sql(
            f"call {CAT}.system.expire_snapshots(table => '{short}', "
            f"older_than => timestamp '{now_sql()}', retain_last => 1)"
        )
    removed = sum(remove_orphan_files(t, older_than_seconds=0).orphan_files_removed for t in tables)
    for t in tables:
        t.refresh()
    files_after = files_holding(tables, viewer)
    manifests_after = manifests_holding(tables, viewer)
    bounds_after = sum(in_column_bounds(t, viewer) for t in tables)
    print(
        f"  After rewrite_data_files, rewrite_position_delete_files, rewrite_manifests and "
        f"expire_snapshots ({removed} leftover orphans removed): {files_after} data files, "
        f"{manifests_after} manifests and {bounds_after} file statistics hold the viewer"
    )
    checks.check(
        "After the Spark maintenance procedures, nothing on disk holds the viewer",
        files_after == 0 and manifests_after == 0 and bounds_after == 0,
    )
    try:
        spark.sql(f"select count(*) from {fact_name} version as of {before_snapshot}").collect()
        travel_gone = False
    except Exception:  # noqa: BLE001 - Spark raises a JVM exception for a missing snapshot
        travel_gone = True
    checks.check("Time travel to before the erasure is no longer possible", travel_gone)
    checks.check(
        "Billing in Spark still matches PyIceberg after the erasure",
        billing_spark(spark, fact_name) == billing_pyiceberg(fact_py),
    )

    heading(3, "Write-audit-publish with spark.wap.branch")
    spark.sql(f"alter table {fact_name} set tblproperties ('write.wap.enabled'='true')")
    main_count = spark.sql(f"select count(*) c from {fact_name}").first()["c"]
    spark.sql(f"alter table {fact_name} create branch audit_bad")
    spark.conf.set("spark.wap.branch", "audit_bad")
    spark.sql(
        f"insert into {fact_name} select concat(impression_id, '_bad'), ad_request_id, "
        f"null, viewer_id, device_type, event_ts, first_received_ts, reached_q25, reached_q50, "
        f"reached_q75, completed, skipped, watched_ms from {fact_name} limit 5"
    )
    spark.conf.unset("spark.wap.branch")
    bad = spark.sql(
        f"select count(*) c from {fact_name} version as of 'audit_bad' where campaign_id is null"
    ).first()["c"]
    if bad:
        spark.sql(f"alter table {fact_name} drop branch audit_bad")
    after_bad = spark.sql(f"select count(*) c from {fact_name}").first()["c"]
    checks.check(
        "A bad write is caught on its branch and never reaches main",
        bad == 5 and after_bad == main_count,
        f"{bad} rows without a campaign",
    )

    spark.sql(f"alter table {fact_name} create branch audit_good")
    spark.conf.set("spark.wap.branch", "audit_good")
    spark.sql(
        f"insert into {fact_name} select concat(impression_id, '_wap'), ad_request_id, "
        f"campaign_id, viewer_id, device_type, event_ts, first_received_ts, reached_q25, "
        f"reached_q50, reached_q75, completed, skipped, watched_ms from {fact_name} limit 3"
    )
    spark.conf.unset("spark.wap.branch")
    clean = spark.sql(
        f"select count(*) c from {fact_name} version as of 'audit_good' where campaign_id is null"
    ).first()["c"]
    if clean == 0:
        spark.sql(
            f"call {CAT}.system.fast_forward('{ns}.fact_ad_impressions', 'main', 'audit_good')"
        )
    published = spark.sql(f"select count(*) c from {fact_name}").first()["c"]
    checks.check(
        "A clean write is fast-forwarded onto main", clean == 0 and published == main_count + 3
    )

    heading(4, "Compaction with rewrite_data_files")
    # The stream demo's erasure already rewrote its days, so build the small-file
    # problem the way a stream does: one append per hour of arrivals.
    source = f"{CAT}.{args.stream_namespace}.raw_beacons"
    hourly = f"{CAT}.{args.stream_namespace}.raw_beacons_hourly"
    spark.sql(f"drop table if exists {hourly}")
    spark.sql(
        f"create table {hourly} using iceberg partitioned by (days(event_ts)) "
        f"as select * from {source} where false"
    )
    hours = [
        r["h"]
        for r in spark.sql(
            f"select distinct date_trunc('hour', received_ts) as h from {source} "
            "order by h limit 24"
        ).collect()
    ]
    for h in hours:
        spark.sql(
            f"insert into {hourly} select * from {source} "
            f"where date_trunc('hour', received_ts) = timestamp '{h}'"
        )
    files_before = file_counts(spark, hourly)[0]
    fingerprint = f"select count(*) c, sum(hash(*)) h from {hourly}"
    before = spark.sql(fingerprint).first()
    spark.sql(
        f"call {CAT}.system.rewrite_data_files(table => "
        f"'{args.stream_namespace}.raw_beacons_hourly', strategy => 'binpack', "
        "options => map('min-input-files', '2'))"
    )
    files_after_compaction = file_counts(spark, hourly)[0]
    after_fp = spark.sql(fingerprint).first()
    print(
        f"  {len(hours)} hourly appends of the stream's beacons ({before['c']:,} rows): "
        f"{files_before} data files -> {files_after_compaction}"
    )
    checks.check("Compaction cut the file count", files_after_compaction < files_before)
    checks.check(
        "Compaction kept every row identical",
        (before["c"], before["h"]) == (after_fp["c"], after_fp["h"]),
    )

    print(f"\n{len(checks.failed)} failed checks. Finished in {time.time() - started:.0f} s.")
    spark.stop()
    return 1 if checks.failed else 0


if __name__ == "__main__":
    sys.exit(main())
