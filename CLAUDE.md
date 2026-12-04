# ads-measurement-lakehouse: instructions for Claude Code

An ad measurement lakehouse on Apache Iceberg. Read the README before changing
behaviour; every claim in it is backed by a demo check or a test.

## Never break these

- **Billing matches ground truth.** `adlake demo` and `tests/test_load.py` compare
  billed impressions per campaign per event day against the generator's truth. A
  change that makes them differ is a bug, never a test to update.
- **Never weaken an audit to get a batch through.** The audits in `wap.py` protect
  the billing table. If good data fails an audit, fix the data path or explain why
  the audit is wrong, and ask Tracy before changing it.
- **Erasure is proven on disk.** `privacy.py` reads every Parquet file and decodes
  every manifest. Don't replace that proof with a query against the current snapshot.
- **Storage goes through `storage.py`.** Maintenance and the erasure proof must work
  on local disk and S3 alike. Never use `os`, `pathlib` or `open()` on table files.
- **Expiry cutoffs are timezone-aware.** PyIceberg reads naive datetimes as UTC.
- **Invoices are immutable.** A closed day in `billing_daily` is never updated; late
  data is booked to `billing_adjustments`. Erasure never un-bills.
- **Offsets are written last.** In the stream, data, billing and alerts come first,
  offsets and watermark after. Every step must stay idempotent so a replay is safe.
- **Generator truth is computed before delays and duplicates.** The outage uses its
  own random stream so it changes arrival, never which ads aired.

## Commands

```bash
pip install -e ".[dev]"
pytest -q                          # offline, about 5 minutes
ruff check . && ruff format --check .
adlake demo --warehouse ./warehouse   # exits non-zero if any check fails
adlake stream-demo                     # in-memory log; add --bootstrap/--registry for Kafka
```

Kafka, the REST catalog with S3, and Spark (`spark/must_haves.py`) run in CI; see
`.github/workflows/ci.yml` for how to start them.

## Conventions

- Python 3.11+, ruff (line length 100). Tests stay offline and use small datasets.
- When a number in the README changes, rerun the demo, update
  `docs/demo-output.txt`, and update the README from that file.
- Report results as they came out, and keep "Honest limits" current.
