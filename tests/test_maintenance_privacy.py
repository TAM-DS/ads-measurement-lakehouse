from datetime import datetime

import pytest

from adlake.eventtime import ingestion_time_misattribution
from adlake.maintenance import (
    _fingerprint,
    cleanup,
    compact,
    expire_snapshots,
    file_stats,
    files_scanned,
)
from adlake.pacing import pacing_report
from adlake.privacy import erase_viewer, files_holding, in_column_bounds, manifests_holding
from tests.conftest import billing


def test_compaction_keeps_rows_and_cuts_files(loaded):
    raw, fact, led, ds = loaded
    raw.refresh()
    before_rows = _fingerprint(raw.scan().to_arrow())
    before = file_stats(raw)
    result = compact(raw, min_files_per_day=2)
    raw.refresh()
    assert result.rows_identical
    assert result.after.data_files < before.data_files
    assert _fingerprint(raw.scan().to_arrow()) == before_rows


def test_cleanup_removes_orphans_and_keeps_billing(loaded):
    raw, fact, led, ds = loaded
    compact(raw, min_files_per_day=2)
    result = cleanup(raw, older_than_seconds=0)
    assert result.snapshots_expired > 0 and result.orphan_files_removed > 0
    assert billing(fact) == ds.true_impressions


def test_expiry_refuses_a_naive_datetime(loaded):
    raw, *_ = loaded
    with pytest.raises(ValueError):
        expire_snapshots(raw, older_than=datetime(2030, 1, 1))


def test_one_day_query_is_pruned_to_that_day(loaded):
    raw, fact, led, ds = loaded
    day = min(d for _, d in ds.true_impressions)
    one, total = files_scanned(fact, day)
    assert 0 < one < total


def test_ingestion_time_would_misbill_late_impressions(loaded):
    raw, fact, led, ds = loaded
    raw.refresh()
    mis = ingestion_time_misattribution(raw.scan().to_arrow())
    assert mis.impressions == sum(ds.true_impressions.values())
    assert mis.billed_to_wrong_day > 0
    assert sum(diff for *_, diff in mis.by_day) == 0  # misplaced, not lost


def test_pacing_over_delivery_is_delivered_minus_budget(loaded):
    raw, fact, led, ds = loaded
    fact.refresh()
    report = pacing_report(fact.scan().to_arrow(), ds.campaigns)
    for r in report:
        assert r["over_delivered"] == max(r["delivered"] - r["budget"], 0)
        assert (r["budget_hit_at"] is not None) == (r["delivered"] >= r["budget"])


def test_erasure_is_logical_first_and_physical_only_after_cleanup(loaded, warehouse):
    raw, fact, led, ds = loaded
    fact.refresh()
    viewer = min(fact.scan().to_arrow().column("viewer_id").to_pylist())
    assert files_holding(warehouse, viewer) > 0
    assert in_column_bounds(fact, viewer) > 0  # the hard case: a min value in metadata

    import duckdb

    con = duckdb.connect()
    con.register("f", fact.scan().to_arrow())
    theirs = {
        (c, d): n
        for c, d, n in con.execute(
            "select campaign_id, cast(event_ts as date), count(*) from f "
            "where viewer_id = ? group by all",
            [viewer],
        ).fetchall()
    }

    report = erase_viewer([raw, fact], warehouse, viewer)

    assert report.rows_before > 0
    assert report.rows_in_current_after_delete == 0
    assert report.rows_still_reachable_by_time_travel == report.rows_before
    assert report.manifests_holding_viewer_before_cleanup > 0
    assert report.erased
    assert files_holding(warehouse, viewer) == 0
    assert manifests_holding(warehouse, viewer) == 0
    # everyone else's impressions are untouched
    expected = {k: v - theirs.get(k, 0) for k, v in ds.true_impressions.items()}
    assert billing(fact) == {k: v for k, v in expected.items() if v}
