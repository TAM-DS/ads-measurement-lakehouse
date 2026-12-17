# Would you approve this invoice?

A connected TV goes offline during an ad break. It sends its playback events hours later and retries some of them. The advertiser wants to know how many impressions actually aired on Monday.

**The answer is 3,605.** Monday's incoming events suggest 3,474. The difference matters even when the grand total balances.

This walkthrough uses recorded results from two days of synthetic traffic. The [Python demos](../README.md#run-it-locally) reproduce the data and check the answers. This is an independent engineering project. It makes no claims about Netflix’s internal systems.

## 1. Reconcile the day

| Event day | Impressions aired | Starts received that day | Billing error if billed on receipt |
| --- | ---: | ---: | ---: |
| Monday, Nov 2 | 3,605 | 3,474 | −131 |
| Tuesday, Nov 3 | 3,607 | 3,614 | +7 |
| Wednesday, Nov 4 | 0 | 124 | +124 |
| **Total** | **7,212** | **7,212** | **0** |

<details>
<summary><strong>If both totals agree, how many impressions would have been billed to the wrong day?</strong></summary>

**255 impressions, or 3.5%.** Net differences hide arrivals that offset one another. The pipeline compares the first arrival of each impression with its event date. Then it reconciles every campaign and day against the generator’s independent record of what aired.

[Inspect batch steps 3 and 5](demo-output.txt) · [Read the comparison query](../src/adlake/eventtime.py)

</details>

## 2. Build for the 1%

| Failure injected | What the system did | What to inspect |
| --- | --- | --- |
| Missing campaign IDs and conflicting playback outcomes | The audit rejected the write. The published Iceberg snapshot stayed unchanged. | [Batch step 2](demo-output.txt) |
| 1,969 retries | 41,362 messages became 39,393 unique beacons. Several beacons can describe one impression. | [Stream step 3](stream-demo-output.txt) |
| Consumer failure after writing batch 20 | The next consumer replayed the interrupted batch. All 7,212 impressions were invoiced once. | [Stream steps 2–4](stream-demo-output.txt) |
| 98 impressions arrived after close | Billing added 53 adjustment lines. The closed invoice rows stayed intact. | [Reconciliation code](../src/adlake/billing.py) |
| A viewer asked for erasure | The pipeline checked the remaining Parquet files and manifests for the viewer. The invoice totals stayed the same. | [Stream step 6](stream-demo-output.txt) |

<details>
<summary><strong>Why does Spark see 7,198 rows after the demos?</strong></summary>

The demo erased 14 impression rows for one synthetic viewer. Both engines read 7,198 remaining fact rows. An erasure ledger preserves the removed counts by campaign and day without storing the viewer ID. The invoice still reconciles to **7,198 + 14 = 7,212**.

[Inspect Spark's results](spark-output.txt) · [Inspect the erasure proof](../src/adlake/privacy.py)

</details>

## 3. Decide when to act

| | Batch | Streaming |
| --- | --- | --- |
| Question | What should each advertiser pay? | When should serving slow down or stop? |
| Method | Rebuild affected event days, audit, then publish. | Read hourly windows, issue budget alerts and close days as the event-time watermark advances. |
| Evidence | All 66 batches could be replayed without changing billing. | 8 of 8 budget hits produced alerts. The median delay was 84 minutes and the worst was 124 minutes. |

Hourly processing and delayed beacons both contribute to the lag. A shorter processing interval could reduce the wait for the next run. A disconnected TV still has to send its events before the system can act on them.

**Kafka** supplies an ordered, replayable log per partition. The local run uses an in-memory log. GitHub Actions tests a Kafka-compatible Redpanda broker and schema registry. **Iceberg** stores the tables, audit branches and snapshots. **Spark** reads those same tables and tests maintenance and erasure in the integration run.

[See GitHub test runs](https://github.com/TAM-DS/ads-measurement-lakehouse/actions/workflows/ci.yml) · [Run the project](../README.md#run-it-locally) · [Back to the project](../README.md)
