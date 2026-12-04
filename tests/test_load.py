import random

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from adlake.generator import corrupt_batch, generate
from adlake.load import load_batch
from adlake.maintenance import _fingerprint
from adlake.tables import catalog, ensure_tables, ledger
from tests.conftest import SMALL, billing


def test_event_time_billing_matches_ground_truth_through_an_outage(loaded):
    raw, fact, led, ds = loaded
    assert billing(fact) == ds.true_impressions


def test_rerunning_every_batch_changes_nothing(loaded):
    raw, fact, led, ds = loaded
    fact.refresh()
    before = _fingerprint(fact.scan().to_arrow())
    assert {load_batch(raw, fact, led, b).status for b in ds.batches} == {"skipped"}
    fact.refresh()
    assert _fingerprint(fact.scan().to_arrow()) == before


def test_a_crash_before_the_ledger_row_is_safe_to_rerun(tables, outage):
    """Simulate a crash after beacons were appended but before the ledger row:
    rerun the batch with a fresh ledger and check billing is unchanged."""
    raw, fact, led = tables
    for b in outage.batches:
        load_batch(raw, fact, led, b)
    expected = billing(fact)
    led.delete("batch_id IS NOT NULL")
    for b in outage.batches:
        assert load_batch(raw, fact, led, b).status == "published"
    assert billing(fact) == expected


def test_a_corrupt_batch_is_rejected_and_main_does_not_move(tables, outage):
    raw, fact, led = tables
    for b in outage.batches[:2]:
        load_batch(raw, fact, led, b)
    fact.refresh()
    main = fact.current_snapshot().snapshot_id
    result = load_batch(raw, fact, led, corrupt_batch(outage.batches[2]))
    fact.refresh()
    assert result.status == "rejected"
    assert "campaign_id_present" in result.publish.audit.failures
    assert "completed_implies_not_skipped" in result.publish.audit.failures
    assert fact.current_snapshot().snapshot_id == main
    assert set(fact.refs()) == {"main"}
    # the good version of the same batch still loads afterwards
    assert load_batch(raw, fact, led, outage.batches[2]).status == "published"


@settings(
    max_examples=3, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture]
)
@given(seed=st.integers(min_value=0, max_value=10_000))
def test_billing_does_not_depend_on_arrival_order(tmp_path_factory, seed):
    """Shuffle the batches, as a backfill or a replay might: billing is the same."""
    ds = generate(simulate_ctv_outage=True, **{**SMALL, "requests_per_day": 150})
    batches = list(ds.batches)
    random.Random(seed).shuffle(batches)
    cat = catalog(tmp_path_factory.mktemp("wh"))
    raw, fact = ensure_tables(cat)
    led = ledger(cat)
    for b in batches:
        assert load_batch(raw, fact, led, b).status == "published"
    assert billing(fact) == ds.true_impressions
