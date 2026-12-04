from adlake.generator import generate
from tests.conftest import SMALL


def test_generation_is_deterministic():
    a = generate(simulate_ctv_outage=True, **SMALL)
    b = generate(simulate_ctv_outage=True, **SMALL)
    assert a.true_impressions == b.true_impressions
    assert [x.beacons.num_rows for x in a.batches] == [x.beacons.num_rows for x in b.batches]


def test_outage_adds_late_and_duplicate_beacons():
    calm = generate(simulate_ctv_outage=False, **SMALL)
    storm = generate(simulate_ctv_outage=True, **SMALL)
    assert calm.true_impressions == storm.true_impressions  # same ads aired
    assert storm.held_back_impressions > 0
    assert storm.duplicate_beacons == int(storm.total_beacons * 0.05)
    rows = sum(b.beacons.num_rows for b in storm.batches)
    assert rows == storm.total_beacons + storm.duplicate_beacons


def test_batches_are_grouped_by_arrival_time():
    ds = generate(simulate_ctv_outage=True, **SMALL)
    for b in ds.batches:
        received = b.beacons.column("received_ts").to_pylist()
        assert all(b.arrival_start <= r for r in received)
