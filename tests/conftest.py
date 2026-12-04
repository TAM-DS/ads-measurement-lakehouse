from __future__ import annotations

from pathlib import Path

import pytest

from adlake.generator import Dataset, generate
from adlake.load import load_batch
from adlake.tables import catalog, ensure_tables, ledger

SMALL = dict(seed=11, days=2, requests_per_day=400, viewers=80, batch_minutes=240)


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    return tmp_path / "wh"


@pytest.fixture
def tables(warehouse: Path):
    cat = catalog(warehouse)
    raw, fact = ensure_tables(cat)
    return raw, fact, ledger(cat)


@pytest.fixture
def outage() -> Dataset:
    return generate(simulate_ctv_outage=True, **SMALL)


@pytest.fixture
def loaded(tables, outage):
    raw, fact, led = tables
    for b in outage.batches:
        assert load_batch(raw, fact, led, b).status == "published"
    return raw, fact, led, outage


def billing(fact) -> dict:
    import duckdb

    fact.refresh()
    rows = fact.scan().to_arrow()
    con = duckdb.connect()
    con.register("f", rows)
    return {
        (c, d): n
        for c, d, n in con.execute(
            "select campaign_id, cast(event_ts as date), count(*) from f group by all"
        ).fetchall()
    }
