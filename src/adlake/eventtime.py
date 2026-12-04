"""Event time against ingestion time.

Advertisers are billed for when an ad aired. A pipeline partitioned by arrival
time puts a late connected-TV beacon in the day it reached the server, so that
day's invoice is too high and the previous day's too low. This module measures
how many impressions an ingestion-time design would have billed to the wrong day.
"""

from __future__ import annotations

from dataclasses import dataclass

import duckdb
import pyarrow as pa


@dataclass
class Misattribution:
    impressions: int
    billed_to_wrong_day: int
    by_day: list[tuple]  # (day, by event time, by arrival time, difference)

    @property
    def share(self) -> float:
        return self.billed_to_wrong_day / max(self.impressions, 1)


def ingestion_time_misattribution(raw: pa.Table) -> Misattribution:
    con = duckdb.connect()
    con.register("raw", raw)
    starts = """
        select impression_id, min(event_ts) as event_ts, min(received_ts) as received_ts
        from raw where event_type = 'impression_start' group by impression_id
    """
    total, wrong = con.execute(
        f"select count(*), count(*) filter (where cast(event_ts as date) "
        f"<> cast(received_ts as date)) from ({starts})"
    ).fetchone()
    by_day = con.execute(
        f"""
        with s as ({starts}),
        e as (select cast(event_ts as date) d, count(*) n from s group by 1),
        a as (select cast(received_ts as date) d, count(*) n from s group by 1)
        select coalesce(e.d, a.d) as day, coalesce(e.n, 0), coalesce(a.n, 0),
               coalesce(a.n, 0) - coalesce(e.n, 0)
        from e full join a using (d) order by 1
        """
    ).fetchall()
    return Misattribution(int(total), int(wrong), by_day)
