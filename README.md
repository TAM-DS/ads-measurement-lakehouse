# ads-measurement-lakehouse

**Ad impression billing you can audit, on Apache Iceberg.** Late connected-TV beacons are billed to the day the ad aired. Bad batches never reach the billing table. Small files get compacted. A viewer's erasure is proven on disk, not just in a query.

```bash
pip install git+https://github.com/TAM-DS/ads-measurement-lakehouse
adlake demo
```

It needs Python 3.11 or later. No Java, no cloud account and no API key. The demo takes about a minute and reports a pass or fail on every claim on this page. The output of a full run is in [`docs/demo-output.txt`](docs/demo-output.txt).

## What one run shows

The generator simulates two days of ad traffic, 39,393 beacons from 6 campaigns arriving in 66 hourly micro-batches, then adds a connected-TV outage: 701 impressions held back for up to 18 hours and 1,969 beacons resent by client retries. It also records the true answer before any of that happens. The pipeline never sees the true answer, but the demo checks against it.

| Claim | Result | Check |
| --- | --- | --- |
| Billing matches what aired, through the outage | 7,212 impressions billed, 7,212 true, per campaign per day | Demo step 3, `test_load.py` |
| A batch with bad data never reaches the billing table | Rejected for missing campaign ids and an impression that both completed and skipped. `main` did not move | Demo step 2 |
| Rerunning every batch changes nothing | All 66 skipped; billing table identical, row for row | Demo step 4 |
| Arrival order doesn't matter | Batches shuffled at random, billing identical | `test_billing_does_not_depend_on_arrival_order` |
| An ingestion-time design would get billing wrong | 255 impressions (3.5%) on the wrong day, including 124 on a day nothing aired | Demo step 5 |
| Queries read only the days they need | A one-day query opens 4 of 8 data files | Demo step 5 |
| Small files are compacted without changing data | 83 files (avg 12 KiB) became 3 files (avg 319 KiB), rows fingerprinted identical | Demo step 7 |
| An erased viewer is gone from disk, metadata included | 92 rows, 9 data files and 4 manifests before; 0 after | Demo step 8 |

19 checks in the demo, 19 tests in `pytest`. CI runs both on every push.

## The problem

When a viewer watches an ad-supported stream, the device fires beacons: `ad_request`, `impression_start`, quartiles at 25, 50 and 75 percent, then `ad_complete` or `ad_skip`. A billing pipeline has to cope with three facts of life:

- **Late and out-of-order beacons.** Connected TVs buffer and lose connectivity. A beacon can arrive hours after the ad aired, after midnight, in a later batch than the beacons around it.
- **Duplicates.** Clients retry. The same beacon arrives twice with the same id.
- **Privacy.** A viewer can ask to be erased, and in a lakehouse a delete isn't an erasure.

## How it fits together

```mermaid
flowchart LR
    G[Device beacons<br/>late, out of order, duplicated] --> L[Idempotent load<br/>ledger + beacon_id dedupe]
    L --> R[(raw_beacons<br/>day event_ts)]
    R --> B[Rebuild affected event days]
    B --> W[Write to audit branch]
    W --> A{Audit SQL<br/>on the branch}
    A -- pass --> P[Fast-forward main]
    A -- fail --> X[Drop branch<br/>main never sees it]
    P --> F[(fact_ad_impressions<br/>day event_ts, bucket campaign)]
    F --> PC[Pacing and billing]
    F --> M[Compaction, expiry, orphan cleanup]
    M --> E[Erasure proof:<br/>Parquet and manifests on disk]
    PC -. evidence .-> A
```

| Module | What it does |
| --- | --- |
| [`generator.py`](src/adlake/generator.py) | Synthetic beacons with ground truth, plus `--simulate-ctv-outage` |
| [`tables.py`](src/adlake/tables.py) | Iceberg tables with hidden partitioning, and the load ledger |
| [`load.py`](src/adlake/load.py) | Idempotent micro-batch loading and the crash-safe commit order |
| [`transform.py`](src/adlake/transform.py) | Beacons to billable impressions, independent of arrival order |
| [`wap.py`](src/adlake/wap.py) | Write-audit-publish on Iceberg branches |
| [`maintenance.py`](src/adlake/maintenance.py) | Compaction, snapshot expiry, orphan cleanup |
| [`privacy.py`](src/adlake/privacy.py) | Viewer erasure and the on-disk proof |
| [`eventtime.py`](src/adlake/eventtime.py), [`pacing.py`](src/adlake/pacing.py) | Ingestion-time comparison, pacing signal |

## Four design decisions

### 1. Partition by when the ad aired, not when the beacon arrived

Advertisers pay for when an ad aired. Both tables use Iceberg hidden partitioning on `day(event_ts)`. There is no `event_date` column for a writer to get wrong, and queries filter on `event_ts` while Iceberg prunes files by day.

A late beacon lands in the day it aired. When a batch arrives, the loader rebuilds each event day it touches, plus the day before (an ad that starts at 23:59:50 sends its quartiles after midnight), from every beacon seen so far. The fact table adds `bucket(8, campaign_id)` so a one-campaign query also skips files.

An ingestion-time design would have billed 255 impressions to the wrong day in the demo run, and invoiced 124 impressions for a day on which nothing aired.

### 2. Write-audit-publish on Iceberg branches

Each batch's rebuilt days are written to a branch named for the batch. SQL audits run against the branch:
- no duplicate impression ids
- every impression has a campaign
- watched time between 0 and 120 seconds
- completion rate at most 1
- no impression both completed and skipped
- the impression count reconciles with the raw `impression_start` beacons

If every audit passes, `main` is fast-forwarded to the branch head in one metadata commit. If any fails, the branch is dropped and nothing that reads `main` ever saw the data. A publish is refused if `main` moved while the batch was being audited, so one writer can't silently discard another's commit.

### 3. Compaction, snapshot expiry, orphan cleanup, in that order

Hourly loads leave dozens of small files per day in `raw_beacons`. Maintenance rewrites each crowded day into one file per partition, fingerprints every row before and after, and rolls back if anything differs. Then it expires old snapshots and deletes files that no remaining snapshot references. The order matters: a file only looks orphaned once the snapshots that point at it are gone. Orphan cleanup has a three-day age guard by default, so it can't delete a file a concurrent writer hasn't committed yet. The demo sets it to zero because it is the only writer.

### 4. Erasure is a lifecycle, and the proof reads the disk

A delete removes a viewer's rows from the current snapshot. Time travel still finds them, because old snapshots point at old Parquet files. Erasure in this project has five steps:

1. **Delete** the viewer's rows from every table.
2. **Seal:** rewrite the affected days once more (explained below).
3. **Expire** the snapshots from before the delete.
4. **Remove** orphaned Parquet files *and* manifests.
5. **Prove it:** read every Parquet file and decode every manifest still on disk, and find the viewer in none of them.

The proof found two things that a query-level check would have missed:

- **Old manifests hold viewer ids.** Iceberg manifests store each data file's min and max values per column, so a viewer id can be the min of a file's `viewer_id` column. During development, after snapshots were expired, 142 orphaned manifests on disk still named the erased viewer. Cleanup now removes unreferenced manifests and manifest lists as well as data files.
- **The delete commit records what it removed.** Its own manifests keep entries for the deleted files, with their old min and max values, as long as it's the current snapshot. The seal step, one more rewrite of the affected days, moves the table past it. It costs a rewrite of those days, so in production you'd batch erasure requests and seal once a day.

Expiring snapshots also ends time travel and rollback to before the erasure, for everyone. That is the point of an erasure, and it's why snapshot retention belongs in the privacy policy, not just in a config file.

## Idempotent by construction

- A **load ledger** table records every finished batch. A rerun of a recorded batch is skipped.
- Within and across batches, beacons are **deduplicated by `beacon_id`**.
- Each batch **rebuilds whole event days** from all beacons seen so far, so a replay produces the same rows whatever happened before it.
- **Commit order is chosen for crashes.** Fact table first, then raw beacons, then the ledger. Iceberg has no multi-table transactions, so this order is what makes every crash point safe to rerun; `test_a_crash_before_the_ledger_row_is_safe_to_rerun` covers the hardest one.

## Engineering trade-offs

| Decision | Why | What it costs |
| --- | --- | --- |
| PyIceberg and DuckDB for Phase 1, not Spark | Anyone can run it with `pip install`: no JVM, no cluster | No merge-on-read deletes, no built-in `rewrite_data_files`, one writer. Phase 2 adds Spark |
| Copy-on-write deletes | The only delete mode PyIceberg writes today; also simpler to prove erased | Rewrites whole files per erasure. Merge-on-read writes small delete files instead, but the rows stay in the data files until compaction |
| Rebuild whole event days, not row-level merge | Replays and late data give identical results by construction | Rewrites a day per batch. At real scale you'd rebuild per partition or use merge-on-read upserts |
| `bucket(8, campaign_id)`, not identity | Partition count stays bounded as campaigns grow | One campaign shares files with others in its bucket |
| A ledger table, not snapshot summaries, for idempotency | Found in testing: expiring snapshots erases their summaries, and with them the record of which batches loaded | One extra small table |
| Timezone-aware expiry cutoff | Found in testing: PyIceberg reads a naive datetime as UTC, so "now" in Central time expired nothing. Expiry now refuses naive datetimes | None |
| Seal step after an erasure | Removes the delete commit's record of erased files | Rewrites the affected days. Spark's `rewrite_manifests` does it without rewriting data |
| Pacing is a signal, not a control | This project computes when each budget ran out and how much was served after | It doesn't run an ad server. A real-time pacing service would act on the signal |

## Honest limits

- **Synthetic data.** The generator models beacon behavior. It isn't production traffic.
- **Batch, not streaming.** Micro-batches stand in for a stream. Kafka and a streaming engine are Phase 2.
- **One process, local storage.** A SQLite catalog on local disk. Phase 2 moves to a REST catalog and object storage.
- **Billing after an erasure.** Erasing a viewer removes their impressions from the fact table, so billing recomputed afterwards drops too. A production system would bill from a finalized daily ledger of aggregates, which hold no viewer ids. That ledger is on the roadmap.
- **Netflix patterns, as described publicly.** Write-audit-publish was popularized by a Netflix talk in 2017, and Iceberg itself began at Netflix. Nothing here describes Netflix's internal systems.

## Roadmap

- **Phase 2:** Kafka ingestion with schema contracts, streaming with event-time watermarks and deduplication, a REST catalog on object storage, Spark for merge-on-read deletes and `rewrite_data_files`, a finalized billing ledger.
- **Phase 3:** a Flink version of the stream join, with a trade-off write-up against Spark Structured Streaming, and a pacing dashboard.

## Development

```bash
pip install -e ".[dev]"
pytest -q          # 19 tests, about 90 seconds
ruff check . && ruff format --check .
adlake demo --warehouse ./warehouse
```

## Licence

Apache 2.0. See [LICENSE](LICENSE).
