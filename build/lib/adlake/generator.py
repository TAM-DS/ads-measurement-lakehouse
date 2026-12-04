"""Synthetic ad beacons with a known ground truth.

Each ad request may fill an impression. A filled impression fires
`impression_start`, then quartile beacons with drop-off, then `ad_complete` or
`ad_skip`. Beacons travel from the device with a small delay, so each one has an
event time (when the ad aired) and a received time (when the server got it).

Billing truth is computed here, from the events as they happened, before any
delay, duplicate or outage touches them. The pipeline never sees this truth; the
tests and the demo compare the pipeline's output against it.

`simulate_ctv_outage` reproduces two things connected TVs do:
- hold back 10% of impressions, so their beacons arrive 5 minutes to 18 hours late
  (some cross midnight and land in the next day's arrival batches)
- resend 5% of beacons with the same beacon_id, as client retries do
"""

from __future__ import annotations

import random
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

import pyarrow as pa

BEACON_SCHEMA = pa.schema(
    [
        pa.field("beacon_id", pa.string(), nullable=False),
        pa.field("impression_id", pa.string()),
        pa.field("ad_request_id", pa.string(), nullable=False),
        pa.field("campaign_id", pa.string()),
        pa.field("viewer_id", pa.string()),
        pa.field("device_type", pa.string()),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("event_ts", pa.timestamp("us"), nullable=False),
        pa.field("received_ts", pa.timestamp("us"), nullable=False),
    ]
)

EVENT_TYPES = (
    "ad_request",
    "impression_start",
    "quartile_25",
    "quartile_50",
    "quartile_75",
    "ad_complete",
    "ad_skip",
)
DEVICES = ("ctv", "mobile", "web")
AD_SECONDS = 30


@dataclass(frozen=True)
class Campaign:
    campaign_id: str
    daily_impression_budget: int
    frequency_cap: int  # impressions per viewer per day


@dataclass
class Batch:
    batch_id: str
    arrival_start: datetime
    beacons: pa.Table


@dataclass
class Dataset:
    campaigns: list[Campaign]
    batches: list[Batch]
    # (campaign_id, event day) -> billable impressions / completions
    true_impressions: dict[tuple[str, date], int] = field(default_factory=dict)
    true_completions: dict[tuple[str, date], int] = field(default_factory=dict)
    total_beacons: int = 0
    duplicate_beacons: int = 0
    held_back_impressions: int = 0


def generate(
    seed: int = 7,
    start: date = date(2026, 11, 2),
    days: int = 2,
    requests_per_day: int = 4000,
    viewers: int = 600,
    campaigns: int = 6,
    batch_minutes: int = 60,
    simulate_ctv_outage: bool = False,
) -> Dataset:
    rng = random.Random(seed)
    # A separate stream for the outage, so turning it on changes how beacons
    # arrive but never which ads aired.
    net = random.Random(seed + 1_000_003)
    camps = [
        Campaign(
            f"cmp_{i:02d}",
            daily_impression_budget=rng.choice([300, 450, 600, 900]),
            frequency_cap=rng.choice([2, 3, 4]),
        )
        for i in range(campaigns)
    ]
    weights = [rng.uniform(0.5, 2.0) for _ in camps]
    viewer_ids = [f"vwr_{i:05d}" for i in range(viewers)]
    viewer_device = {v: rng.choice(DEVICES) for v in viewer_ids}

    rows: list[dict] = []
    true_imp: Counter = Counter()
    true_cmp: Counter = Counter()
    held_back = 0
    seq = 0

    def beacon(kind, req_id, imp_id, camp, viewer, ts, delay_s):
        nonlocal seq
        seq += 1
        rows.append(
            {
                "beacon_id": f"bcn_{seq:08d}",
                "impression_id": imp_id,
                "ad_request_id": req_id,
                "campaign_id": camp,
                "viewer_id": viewer,
                "device_type": viewer_device[viewer],
                "event_type": kind,
                "event_ts": ts,
                "received_ts": ts + timedelta(seconds=delay_s),
            }
        )

    for d in range(days):
        day0 = datetime.combine(start + timedelta(days=d), datetime.min.time())
        for r in range(requests_per_day):
            ts = day0 + timedelta(seconds=rng.uniform(0, 86_400 - 1))
            camp = rng.choices(camps, weights)[0].campaign_id
            viewer = rng.choice(viewer_ids)
            req_id = f"req_{d}_{r:06d}"
            base_delay = rng.uniform(0.2, 8.0)
            beacon("ad_request", req_id, None, camp, viewer, ts, base_delay)
            if rng.random() > 0.9:  # unfilled request: no impression
                continue
            imp_id = f"imp_{d}_{r:06d}"
            delay = base_delay
            if simulate_ctv_outage and net.random() < 0.10:
                delay += net.uniform(300, 18 * 3600)  # 5 minutes to 18 hours late
                held_back += 1
            true_imp[(camp, ts.date())] += 1
            beacon("impression_start", req_id, imp_id, camp, viewer, ts, delay)
            offset = 0.0
            completed = True
            for q, kind in ((0.25, "quartile_25"), (0.5, "quartile_50"), (0.75, "quartile_75")):
                if rng.random() < 0.12:
                    completed = False
                    break
                offset = AD_SECONDS * q
                beacon(kind, req_id, imp_id, camp, viewer, ts + timedelta(seconds=offset), delay)
            if completed and rng.random() < 0.95:
                end = ts + timedelta(seconds=AD_SECONDS)
                beacon("ad_complete", req_id, imp_id, camp, viewer, end, delay)
                true_cmp[(camp, ts.date())] += 1
            else:
                skip = ts + timedelta(seconds=offset + rng.uniform(1, 5))
                beacon("ad_skip", req_id, imp_id, camp, viewer, skip, delay)

    total = len(rows)
    dupes = 0
    if simulate_ctv_outage:
        for row in net.sample(rows, k=int(total * 0.05)):
            retry = dict(row)
            retry["received_ts"] = row["received_ts"] + timedelta(seconds=net.uniform(1, 900))
            rows.append(retry)
            dupes += 1

    return Dataset(
        campaigns=camps,
        batches=_into_batches(rows, batch_minutes),
        true_impressions=dict(true_imp),
        true_completions=dict(true_cmp),
        total_beacons=total,
        duplicate_beacons=dupes,
        held_back_impressions=held_back,
    )


def _into_batches(rows: list[dict], minutes: int) -> list[Batch]:
    """Group beacons by when the server received them, one batch per window."""
    buckets: dict[datetime, list[dict]] = defaultdict(list)
    width = timedelta(minutes=minutes)
    epoch = datetime(2000, 1, 1)
    for row in rows:
        window = epoch + ((row["received_ts"] - epoch) // width) * width
        buckets[window].append(row)
    batches = []
    for window in sorted(buckets):
        part = sorted(buckets[window], key=lambda r: (r["received_ts"], r["beacon_id"]))
        table = pa.Table.from_pylist(part, schema=BEACON_SCHEMA)
        batches.append(Batch(f"b{window:%Y%m%dT%H%M}", window, table))
    return batches


def corrupt_batch(batch: Batch) -> Batch:
    """A bad batch for the audit demo: impressions that lost their campaign id, and an
    impression that reports both completing and skipping."""
    rows = batch.beacons.to_pylist()
    starts = [r for r in rows if r["event_type"] == "impression_start"][:5]
    for row in starts:
        row["campaign_id"] = None
    t0, rcv = rows[0]["event_ts"], rows[0]["received_ts"]
    for i, (kind, offset) in enumerate(
        (("impression_start", 0), ("ad_complete", 30), ("ad_skip", 31))
    ):
        rows.append(
            {
                "beacon_id": f"bad_{i}",
                "impression_id": "imp_conflict",
                "ad_request_id": "req_conflict",
                "campaign_id": "cmp_00",
                "viewer_id": "vwr_00000",
                "device_type": "ctv",
                "event_type": kind,
                "event_ts": t0 + timedelta(seconds=offset),
                "received_ts": rcv,
            }
        )
    return Batch(
        batch.batch_id + "_corrupt",
        batch.arrival_start,
        pa.Table.from_pylist(rows, schema=BEACON_SCHEMA),
    )
