from datetime import datetime, timedelta

import pytest

from adlake.billing import Billing
from adlake.generator import generate
from adlake.privacy import erase_viewer
from adlake.registry import LocalRegistry
from adlake.source import MemoryLog, publish
from adlake.stream import CrashInjected, StreamConfig, StreamProcessor, Watermark
from adlake.tables import catalog

SMALL = dict(seed=5, days=2, requests_per_day=300, viewers=60, simulate_ctv_outage=True)


def published(partitions=3):
    ds = generate(**SMALL)
    rows = sorted(
        (r for b in ds.batches for r in b.beacons.to_pylist()),
        key=lambda r: (r["received_ts"], r["beacon_id"]),
    )
    log = MemoryLog(partitions)
    publish(rows, LocalRegistry(), sink=log)
    return ds, log


def fresh(log):
    copy = MemoryLog(log.partitions)
    copy.data = log.data
    return copy


def fact_rows(cat):
    return cat.load_table("ads.fact_ad_impressions").scan().to_arrow()


# -- watermark ---------------------------------------------------------------------------

T = datetime(2026, 11, 2, 12)


def test_watermark_is_the_slowest_partition_minus_lateness():
    wm = Watermark(2, timedelta(hours=2), timedelta(hours=1))
    wm.observe(0, T, T)
    assert wm.current(T) is None  # partition 1 hasn't reported and isn't idle yet
    wm.observe(1, T - timedelta(minutes=30), T)
    assert wm.current(T) == T - timedelta(hours=2, minutes=30)


def test_an_idle_partition_stops_holding_the_watermark_back():
    wm = Watermark(2, timedelta(hours=2), timedelta(hours=1))
    wm.observe(0, T, T)
    wm.observe(1, T - timedelta(hours=5), T - timedelta(hours=3))
    assert wm.current(T) == T - timedelta(hours=2)


def test_watermark_never_moves_backwards():
    wm = Watermark(1, timedelta(hours=2), timedelta(hours=1))
    wm.floor = T
    wm.observe(0, T - timedelta(hours=1), T)
    assert wm.current(T) == T


# -- the stream ------------------------------------------------------------------------


def test_stream_invoices_match_truth_and_late_data_becomes_adjustments(tmp_path):
    ds, log = published()
    cat = catalog(tmp_path / "wh")
    stats = StreamProcessor(cat, log, ds.campaigns).run()
    assert Billing(cat).invoices() == ds.true_impressions
    assert stats.total("late_beacons") > 0
    assert stats.total("adjusted_impressions") > 0
    ids = fact_rows(cat).column("impression_id").to_pylist()
    assert len(ids) == len(set(ids)) == sum(ds.true_impressions.values())


def test_batches_do_not_depend_on_poll_size(tmp_path):
    ds, log = published()
    small = StreamProcessor(
        catalog(tmp_path / "a"), fresh(log), ds.campaigns, StreamConfig(poll_size=37)
    ).run()
    large = StreamProcessor(
        catalog(tmp_path / "b"), fresh(log), ds.campaigns, StreamConfig(poll_size=5000)
    ).run()
    assert [(b.batch_id, b.beacons) for b in small.batches] == [
        (b.batch_id, b.beacons) for b in large.batches
    ]


@pytest.mark.parametrize("step", ["load", "billing"])
def test_a_crash_at_any_step_resumes_to_the_same_result(tmp_path, step):
    ds, log = published()
    cat = catalog(tmp_path / "wh")
    with pytest.raises(CrashInjected):
        StreamProcessor(cat, fresh(log), ds.campaigns, crash=(step, 12)).run()
    StreamProcessor(cat, fresh(log), ds.campaigns).run()
    assert Billing(cat).invoices() == ds.true_impressions
    ids = fact_rows(cat).column("impression_id").to_pylist()
    assert len(ids) == len(set(ids))
    raw = cat.load_table("ads.raw_beacons").scan().to_arrow()
    assert raw.num_rows == ds.total_beacons


def test_rerunning_a_finished_stream_changes_nothing(tmp_path):
    ds, log = published()
    cat = catalog(tmp_path / "wh")
    StreamProcessor(cat, fresh(log), ds.campaigns).run()
    before = Billing(cat).invoices()
    adjustments = cat.load_table("ads.billing_adjustments").scan().to_arrow().num_rows
    again = StreamProcessor(cat, fresh(log), ds.campaigns).run()
    assert all(b.beacons == 0 for b in again.batches)
    assert Billing(cat).invoices() == before
    assert cat.load_table("ads.billing_adjustments").scan().to_arrow().num_rows == adjustments


def test_one_pacing_alert_per_campaign_day_over_budget(tmp_path):
    ds, log = published()
    cat = catalog(tmp_path / "wh")
    StreamProcessor(cat, log, ds.campaigns).run()
    budgets = {c.campaign_id: c.daily_impression_budget for c in ds.campaigns}
    over = {k for k, n in ds.true_impressions.items() if n >= budgets[k[0]]}
    alerts = cat.load_table("ads.pacing_alerts").scan().to_arrow().to_pylist()
    assert {(a["campaign_id"], a["day"]) for a in alerts} == over
    assert all(a["detected_at"] >= a["hit_at"] for a in alerts)


def test_erasure_changes_the_fact_table_but_no_invoice(tmp_path):
    ds, log = published()
    warehouse = tmp_path / "wh"
    cat = catalog(warehouse)
    StreamProcessor(cat, log, ds.campaigns).run()
    billing = Billing(cat)
    fact = cat.load_table("ads.fact_ad_impressions")
    raw = cat.load_table("ads.raw_beacons")
    viewer = min(fact.scan().to_arrow().column("viewer_id").to_pylist())
    removed = billing.record_erasure(fact, viewer, "req-1")
    assert removed > 0
    assert billing.record_erasure(fact, viewer, "req-1") == 0  # rerun books nothing twice
    assert erase_viewer([raw, fact], warehouse, viewer).erased
    assert fact_rows(cat).num_rows == sum(ds.true_impressions.values()) - removed
    assert billing.invoices() == ds.true_impressions
    # a later reconcile must not mistake the erasure for a correction
    assert billing.reconcile(fact, None, "after-erasure").adjustments == 0
