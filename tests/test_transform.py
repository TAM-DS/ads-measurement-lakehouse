from datetime import datetime, timedelta

import pyarrow as pa

from adlake.generator import BEACON_SCHEMA
from adlake.transform import build_impressions, dedupe

T0 = datetime(2026, 11, 2, 23, 59, 50)


def beacon(bid, kind, offset, imp="imp_1", received_offset=1):
    ts = T0 + timedelta(seconds=offset)
    return {
        "beacon_id": bid,
        "impression_id": imp,
        "ad_request_id": "req_1",
        "campaign_id": "cmp_01",
        "viewer_id": "vwr_1",
        "device_type": "ctv",
        "event_type": kind,
        "event_ts": ts,
        "received_ts": ts + timedelta(seconds=received_offset),
    }


def table(rows):
    return pa.Table.from_pylist(rows, schema=BEACON_SCHEMA)


def test_impression_day_is_the_day_the_start_aired_even_across_midnight():
    rows = [
        beacon("b1", "impression_start", 0),
        beacon("b2", "quartile_25", 7.5),
        beacon("b3", "ad_complete", 30),
    ]
    imp = build_impressions(table(rows)).to_pylist()[0]
    assert imp["event_ts"].date() == T0.date()
    assert imp["completed"] and imp["reached_q25"] and not imp["skipped"]
    assert imp["watched_ms"] == 30_000


def test_quartiles_without_a_start_are_not_billable_yet():
    rows = [beacon("b2", "quartile_25", 7.5), beacon("b3", "ad_complete", 30)]
    assert build_impressions(table(rows)).num_rows == 0


def test_arrival_order_does_not_change_the_impression():
    rows = [
        beacon("b1", "impression_start", 0, received_offset=3600),
        beacon("b2", "quartile_25", 7.5),
        beacon("b3", "ad_skip", 9),
    ]
    forward = build_impressions(table(rows)).to_pylist()
    backward = build_impressions(table(list(reversed(rows)))).to_pylist()
    assert forward == backward


def test_dedupe_keeps_one_copy_per_beacon_id():
    first = beacon("b1", "impression_start", 0)
    retry = {**first, "received_ts": first["received_ts"] + timedelta(minutes=5)}
    out = dedupe(table([retry, first]))
    assert out.num_rows == 1
    assert out.column("received_ts")[0].as_py() == first["received_ts"]
