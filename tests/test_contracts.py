import struct

import pytest

from adlake.contracts import decode, encode
from adlake.generator import generate
from adlake.registry import LocalRegistry
from adlake.source import MemoryLog, partition_for, publish


def beacons():
    ds = generate(days=1, requests_per_day=80, simulate_ctv_outage=True)
    return [r for b in ds.batches for r in b.beacons.to_pylist()]


def test_every_beacon_round_trips_through_the_wire_format():
    rows = beacons()
    assert all(decode(encode(r, 7)) == (7, r) for r in rows)


def test_wire_format_is_magic_byte_then_schema_id():
    msg = encode(beacons()[0], 42)
    assert struct.unpack(">bI", msg[:5]) == (0, 42)


def test_unknown_event_type_is_refused_at_the_producer():
    bad = dict(beacons()[0], event_type="impression_end")
    with pytest.raises(ValueError):
        encode(bad, 1)


def test_unknown_magic_byte_is_refused_at_the_consumer():
    msg = bytearray(encode(beacons()[0], 1))
    msg[0] = 1
    with pytest.raises(ValueError):
        decode(bytes(msg))


def test_publish_keeps_every_beacon_of_an_ad_on_one_partition_in_order():
    rows = sorted(beacons(), key=lambda r: (r["received_ts"], r["beacon_id"]))
    log = MemoryLog(3)
    assert publish(rows, LocalRegistry(), sink=log) == len(rows)
    for partition in log.data:
        decoded = [decode(v)[1] for _, v in partition]
        received = [b["received_ts"] for b in decoded]
        assert received == sorted(received)
        assert all(
            partition_for(b["ad_request_id"].encode(), 3) == log.data.index(partition)
            for b in decoded
        )
