# Ads Measurement Lakehouse

[![CI](https://github.com/TAM-DS/ads-measurement-lakehouse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/TAM-DS/ads-measurement-lakehouse/actions/workflows/ci.yml)

**Would you approve an invoice if the total matched but 255 impressions landed on the wrong day?** This Python project reconciles connected-TV ad events by campaign and air date. It rejects bad writes, recovers from a consumer crash and preserves invoice totals through viewer erasure.

**[Open the two-minute walkthrough on GitHub](docs/walkthrough.md)** · [Run the demos locally](#run-it-locally) · [Check the latest test runs](https://github.com/TAM-DS/ads-measurement-lakehouse/actions/workflows/ci.yml)

The walkthrough uses saved results and requires no installation. The executable demos run in a terminal. All data is synthetic. The architecture is illustrative and independent of Netflix.

## Run it locally

Use Python 3.11 or 3.12 in a new, writable folder. These commands use Python 3.12 on macOS, Linux or Windows Subsystem for Linux. Substitute `python3.11` for `python3.12` if needed. Installing the package requires internet access. The local demos then run offline without Java, Docker, API keys or a cloud account.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install "https://github.com/TAM-DS/ads-measurement-lakehouse/archive/refs/heads/main.zip"
python -m adlake smoke
```

The quick check loads a temporary Iceberg warehouse, rejects a corrupt batch, retries the load and checks erasure. Look for **216 billed, 216 true** and **0 failed checks**. The temporary warehouse is removed on exit.

Run either full demo in the same terminal. Allow about a minute or more per demo, depending on the machine.

```bash
python -m adlake demo
python -m adlake stream-demo
```

| Command | What to look for | Recorded output |
| --- | --- | --- |
| `demo` | 7,212 billed, 7,212 true. A bad batch never reaches billing. | [Batch output](docs/demo-output.txt) |
| `stream-demo` | An intentional crash at batch 20, automatic recovery and 7,212 invoiced. | [Stream output](docs/stream-demo-output.txt) |

Each successful run ends with `0 failed checks`. A failed check returns a nonzero exit code. The local stream uses an in-memory log. [GitHub Actions](.github/workflows/ci.yml) also runs Redpanda with a schema registry, an Iceberg REST catalog, S3-compatible storage and [Spark checks](docs/spark-output.txt).

<details>
<summary><strong>Setup help, custom runs and safe reruns</strong></summary>

- If you already downloaded and extracted the project, open the folder containing `pyproject.toml`. Use `python -m pip install .` in place of the ZIP install.
- If the shell cannot find `adlake`, use `python -m adlake`. If the module is missing, reactivate the environment with `source .venv/bin/activate` and repeat the install in that terminal.
- Try `python -m adlake demo --days 1 --requests 30` or `python -m adlake stream-demo --days 1 --requests 30 --crash-at 1`. Small samples may have no post-close adjustments or budget hits. Each run still reconciles to its own source data.
- The full demos use `./warehouse` and `./warehouse-stream`. A rerun creates a fresh subfolder and prints its path. `--warehouse` selects another location. Use a dedicated demo location because the pipeline exercises data erasure and snapshot expiration.
- Leave `ADLAKE_REST_URI` unset for local runs. Remote demos require a fresh `ADLAKE_NAMESPACE` per run. Use a disposable test broker for Kafka. Each run creates a separate topic and schema subject and leaves them for inspection.

</details>

## Phase 1: what one run shows

The generator simulates two days of ad traffic, 39,393 beacons from 6 campaigns arriving in 66 hourly micro-batches, then adds a connected-TV outage: 701 impressions held back for up to 18 hours and 1,969 beacons resent by client retries. It also records the true answer before any of that happens. The pipeline never sees the true answer, but the demo checks against it.

| Claim | Result | Check |
| --- | --- | --- |
| Billing matches what aired, through the outage | 7,212 impressions billed, 7,212 true, per campaign per day | Demo step 3, `test_load.py` |
| A batch with bad data never reaches the billing table | Rejected for missing campaign ids and an impression that both completed and skipped. `main` did not move | Demo step 2 |
| Rerunning every batch changes nothing | All 66 skipped; billing table identical, row for row | Demo step 4 |
| Arrival order doesn't matter | Batches shuffled at random, billing identical | `test_billing_does_not_depend_on_arrival_order` |
| An ingestion-time design would get billing wrong | 255 impressions (3.5%) on the wrong day, including 124 on a day nothing aired | Demo step 5 |
| Queries read only the days they need | A one-day query opens 4 of 8 data files | Demo step 5 |
| Small files are compacted without changing data | 83 files (avg 13 KiB) became 3 files (avg 319 KiB), rows fingerprinted identical | Demo step 7 |
| An erased viewer is gone from disk, metadata included | 92 rows, 9 data files and 4 manifests before; 0 after | Demo step 8 |

19 checks in this demo. CI runs the offline suite, two Kafka integration tests, both demos on local disk and on a REST catalog with S3-compatible storage, and 11 Spark checks.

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
| [`contracts.py`](src/adlake/contracts.py), [`registry.py`](src/adlake/registry.py) | Phase 2: the Avro contract, wire format and schema-registry clients |
| [`source.py`](src/adlake/source.py) | Phase 2: Kafka and in-memory logs behind one interface, and the producer |
| [`stream.py`](src/adlake/stream.py) | Phase 2: triggers, watermark, offsets in the sink, pacing alerts |
| [`billing.py`](src/adlake/billing.py) | Phase 2: closed days, adjustments, erasure log |
| [`storage.py`](src/adlake/storage.py) | Phase 3: one view of local disk and S3, for maintenance and the erasure proof |
| [`spark/must_haves.py`](spark/must_haves.py) | Phase 3: the four must-haves natively in Spark, on the same tables |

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

## Phase 2: streaming from Kafka

```mermaid
flowchart LR
    P[Producer<br/>Avro, registered schema] --> K[(Kafka topic<br/>3 partitions, keyed by ad request)]
    K --> C[Consumer<br/>seeks to offsets stored in Iceberg]
    C --> T[Deterministic micro-batch<br/>fixed processing-time grid]
    T --> WM[Event-time watermark<br/>slowest partition minus 2 h]
    T --> L[Phase 1 load:<br/>dedupe, rebuild days, WAP]
    L --> BL[Billing: close days on the watermark,<br/>late data booked as adjustments]
    L --> PA[Pacing alerts]
    BL --> O[Store offsets and watermark<br/>after the data]
    PA --> O
    O -. restart .-> C
```

### What one run shows

The same two days of traffic, with the same outage, published to a three-partition log as 41,362 messages under a registered Avro contract. The consumer is killed after publishing batch 20's data, before billing and before its offsets are saved, and a new consumer picks up from the offsets stored in Iceberg.

| Claim | Result | Check |
| --- | --- | --- |
| The contract is enforced at the producer | A beacon with an unknown event type is refused before it's sent | Stream demo step 1, `test_contracts.py` |
| The schema registry refuses breaking changes | A new optional field is accepted; a new required field is rejected | `test_registry_enforces_backward_compatibility`, against Redpanda in CI |
| A crash mid-batch changes nothing | Every beacon landed once (39,393 of 41,362 sent), every impression once (7,212) | Stream demo steps 2 and 3, crash tests after both the load and billing steps |
| Batches don't depend on how polls split | Poll size 37 and 5,000 produce identical batches | `test_batches_do_not_depend_on_poll_size` |
| Days close on the watermark, and late data doesn't edit them | 1 day closed mid-stream; 98 impressions arrived after it closed and became 53 adjustment lines | Stream demo step 4 |
| Invoices match what aired | Closed days plus adjustments: 7,212 invoiced, 7,212 true | Stream demo step 4 |
| Pacing alerts fire once per campaign-day over budget | 8 of 8. Median detection lag 84 minutes after the true budget hit, worst 124 | Stream demo step 5 |
| Erasure doesn't change an invoice | 14 impressions erased from the fact table; every invoice unchanged; the erasure log holds counts, no viewer id | Stream demo step 6 |

### Design decisions

**A contract, checked at both ends.** Beacons are Avro, registered in a schema registry with BACKWARD compatibility, in the Confluent wire format (magic byte, schema id, payload). A beacon that breaks the schema fails at the producer. The demo verifies that every generated message round-trips through the registered schema.

**Every beacon of an ad on one partition.** Messages are keyed by ad request id, so a device's beacons for one ad stay in order on one partition.

**Deterministic micro-batches.** A trigger fires on a fixed hourly grid of processing time. A batch holds, from every partition, the beacons received before the trigger, and it only fires once every partition has data past the trigger or has nothing left to give. The same offsets always make the same batch, whatever the poll size or restart point, so the batch id doubles as the idempotency key.

**A watermark that one quiet partition can't freeze.** Each partition's watermark is the latest event time it has seen, minus 2 hours of allowed lateness. The stream's watermark is the slowest partition's. A partition with no data for 2 hours of processing time stops holding it back. The watermark is saved with the offsets, so it never moves backwards, even across a restart.

**Late data is processed, never dropped.** A beacon behind the watermark still reaches the lakehouse, because billing must match what aired. The watermark decides when a day's invoice closes, not whether data counts.

**Offsets live in the sink, after the data.** Offsets are never committed to Kafka. After each batch, the next offset of every partition is written to an Iceberg table, after the data, billing and alerts. On start, the consumer seeks there. A crash anywhere replays at most one batch, and every step is idempotent: the load ledger skips a batch already loaded, billing compares against what's already booked, and alerts fire once per campaign-day.

**Invoices are immutable.** When the watermark passes the end of a day, that day's billing is written once to `billing_daily`. Impressions arriving afterwards are booked to `billing_adjustments`, with the batch that carried them. A day's invoice is its closed row plus its adjustments.

**Erasure doesn't un-bill.** An ad that aired was delivered. Before a viewer's rows are erased, the counts being removed go to `erasure_log`, keyed by an opaque request id, never the viewer id. Billing reads fact counts plus erased counts, so the fact table changes and the invoice doesn't. This closes the limit Phase 1 listed.

**Pacing is measured honestly.** The alert records when the budget was really hit (event time) and when the stream noticed (processing time). The 84-minute median lag comes from the hourly trigger plus beacons delayed on the device. A shorter trigger cuts the first part; nothing a consumer does fixes the second, which is why the signal reports both times.

## Phase 3: object storage, a REST catalog, and Spark on the same tables

Phases 1 and 2 ran on a local disk. Phase 3 moves the warehouse to S3-compatible object storage behind an [Iceberg REST catalog](https://iceberg.apache.org/), the setup production lakehouses use, and brings in Spark, the most widely used engine for Iceberg tables. Nothing is copied between engines: PyIceberg writes the tables, Spark reads and maintains the same files through the same catalog.

```mermaid
flowchart LR
    PY[PyIceberg + DuckDB<br/>batch and stream demos] --> RC[Iceberg REST catalog]
    SP[Spark 3.5 + Iceberg 1.6<br/>procedures, WAP, MoR] --> RC
    RC --> S3[(S3-compatible object storage<br/>one copy of every table)]
    PROOF[On-disk erasure proof<br/>lists and reads objects] --> S3
```

### What one run shows

In CI, both demos run against the REST catalog and object storage, and pass every check: 19 for the batch demo and 12 for the stream demo, including the crash and restart. Then Spark runs [`spark/must_haves.py`](spark/must_haves.py) on those same tables:

| Claim | Result |
| --- | --- |
| Two engines, one copy | Spark and PyIceberg read identical billing per campaign per day from the same files: 7,198 impressions |
| Merge-on-read DELETE hides rows but doesn't remove them | Erasing a viewer wrote 9 delete files and rewrote 0 data files. Queries return nothing, yet 9 data files on disk still hold the viewer's rows, and time travel still finds them |
| Spark procedures make the erasure physical | After `rewrite_data_files`, `rewrite_position_delete_files`, `rewrite_manifests` and `expire_snapshots`: 0 data files, 0 manifests and 0 file statistics hold the viewer, and time travel to before the erasure fails |
| Billing survives the erasure in both engines | Spark and PyIceberg still agree afterwards |
| Write-audit-publish with `spark.wap.branch` | A write with 5 rows missing a campaign was caught on its branch and never reached `main`; a clean write was fast-forwarded onto `main` |
| Compaction with `rewrite_data_files` | 24 hourly appends (18,987 rows) went from 24 data files to 1, rows fingerprinted identical |

All 11 Spark checks pass; the run takes about 40 seconds.

### Design decisions

**Storage is behind one interface, including for the proof.** Maintenance and the erasure proof work below Iceberg: they list, read and delete the actual files. [`storage.py`](src/adlake/storage.py) gives them the same calls for local disk and S3, built from each table's own FileIO settings, so the proof reads exactly the storage the catalog writes to. The proof now scans each table's own location rather than a folder on disk.

**Copy-on-write and merge-on-read, both shown.** PyIceberg can only write copy-on-write deletes, which rewrite every file that held the viewer. Spark writes merge-on-read deletes: small delete files, no data rewritten, so a delete is cheap. The cost appears later. The rows stay in the data files, which is exactly what the on-disk proof catches. They're only gone after compaction applies the deletes and snapshot expiry drops the old files. Phase 3 shows both paths reaching the same proven result.

**`rewrite_manifests` replaces the seal step.** On PyIceberg, erasure needed a "seal" (one more rewrite of the affected days) to get rid of manifest entries that still held the viewer's min and max values. On Spark, `rewrite_manifests` does the same job without rewriting any data.

**Configuration, not code, picks the backend.** `ADLAKE_REST_URI`, `ADLAKE_S3_ENDPOINT` and the standard AWS variables switch the full demos to the REST catalog and object storage. Each run reserves a fresh `ADLAKE_NAMESPACE` and refuses to reuse an existing one.

## Engineering trade-offs

| Decision | Why | What it costs |
| --- | --- | --- |
| PyIceberg and DuckDB for the pipeline, not Spark | Anyone can run it with `pip install`: no JVM, no cluster | No merge-on-read deletes, no built-in `rewrite_data_files`, one writer. Phase 3 adds Spark on the same tables for those |
| Copy-on-write deletes | The only delete mode PyIceberg writes today; also simpler to prove erased | Rewrites whole files per erasure. Merge-on-read writes small delete files instead, but the rows stay in the data files until compaction |
| Rebuild whole event days, not row-level merge | Replays and late data give identical results by construction | Rewrites a day per batch. At real scale you'd rebuild per partition or use merge-on-read upserts |
| `bucket(8, campaign_id)`, not identity | Partition count stays bounded as campaigns grow | One campaign shares files with others in its bucket |
| A ledger table, not snapshot summaries, for idempotency | Found in testing: expiring snapshots erases their summaries, and with them the record of which batches loaded | One extra small table |
| Timezone-aware expiry cutoff | Found in testing: PyIceberg reads a naive datetime as UTC, so "now" in Central time expired nothing. Expiry now refuses naive datetimes | None |
| Seal step after an erasure | Removes the delete commit's record of erased files | Rewrites the affected days. Spark's `rewrite_manifests` does it without rewriting data |
| Pacing is a signal, not a control | This project computes when each budget ran out and how much was served after | It doesn't run an ad server. A real-time pacing service would act on the signal |
| A Python consumer, not Flink or Spark Structured Streaming | Watermarks, triggers and exactly-once are written out where a reviewer can read them, and it runs without a JVM | One process, no parallel operators, no managed state backend. Porting the stream to an engine is on the roadmap |
| Offsets in Iceberg, not committed to Kafka | Data and position are written by the same writer in a fixed order, so they can't disagree | Consumer-lag tools that read committed offsets see none |
| Hourly triggers | Each trigger is one Iceberg publish; hourly keeps the demo fast | Up to an hour of detection lag on pacing. A real pacing path would run on a faster trigger or a separate low-latency counter |
| Stream dedupe forgets ids a day behind the watermark | Bounds memory | The sink still dedupes by beacon id, so this only reduces work. It isn't what makes the result correct |
| An S3 emulator in CI, not MinIO | The `minio/minio` image could not be pulled in CI ("repository does not exist"); moto's S3 server installs from PyPI and speaks the same S3 API to the REST catalog, Spark and PyIceberg | It's an emulator. Behavior under real S3 latency, consistency limits and throttling isn't tested |
| Spark 3.5 with Iceberg 1.6.1 | A well-established pairing with every procedure used here | Pinned versions; newer Iceberg adds features such as deletion vectors that this doesn't use |
| Our orphan cleanup after Spark's maintenance | Spark's `expire_snapshots` already deletes the files it unreferences, so cleanup finds nothing left. It stays as a check | One more listing of the table's files |
| Watermark bug found in testing | The "before" watermark was recomputed at the new trigger time, where every partition looked idle, so late beacons were never counted. It now carries forward from the previous batch | None |

## Honest limits

- **Synthetic data.** The generator models beacon behavior. It isn't production traffic.
- **One consumer process.** The stream reads every partition in one process. Scaling out means a consumer per partition group, each with its own offsets, and a watermark combined across them.
- **The production stack runs in CI, not in the offline demos.** Offline, an in-memory log stands in for Kafka and a local folder stands in for the warehouse. Kafka, the REST catalog, object storage and Spark run in CI. The registry's compatibility rules and every Spark claim are only checked there.
- **Object storage is an emulator.** CI uses an S3-compatible emulator, not AWS S3 or MinIO.
- **Netflix patterns, as described publicly.** Write-audit-publish was popularized by a Netflix talk in 2017, and Iceberg itself began at Netflix. Nothing here describes Netflix's internal systems.

## Roadmap

- **Phase 2 (done):** Kafka ingestion with a registered Avro contract, event-time watermarks, exactly-once into Iceberg, a finalized billing ledger with adjustments, streaming pacing alerts.
- **Phase 3 (done):** a REST catalog on object storage, and Spark on the same tables: merge-on-read deletes, `rewrite_data_files`, `rewrite_manifests`, write-audit-publish with `spark.wap.branch`.
- **Next:** the stream ported to Flink or Spark Structured Streaming, with a trade-off write-up against the Python consumer; a pacing dashboard; real S3 instead of an emulator.

## Development

```bash
pip install -e ".[dev]"
python -m pytest -q  # the two broker tests run separately in CI
ruff check . && ruff format --check .
adlake demo --warehouse ./warehouse
pip install -e ".[kafka]"   # the Kafka client, only needed for a real broker
adlake stream-demo --bootstrap localhost:19092 --registry http://localhost:18081

# REST catalog and S3: see the object-storage job in .github/workflows/ci.yml
export ADLAKE_REST_URI=http://localhost:8181 ADLAKE_S3_ENDPOINT=http://localhost:9000
ADLAKE_NAMESPACE=batch adlake demo --warehouse s3://warehouse
ADLAKE_NAMESPACE=stream adlake stream-demo --warehouse s3://warehouse
python spark/must_haves.py --batch-namespace batch --stream-namespace stream
```

## Licence

Apache 2.0. See [LICENSE](LICENSE).
