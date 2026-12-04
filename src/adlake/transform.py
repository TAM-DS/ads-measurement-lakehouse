"""Beacons to billable impressions.

An impression is billable once its `impression_start` has arrived. Its event day
is the day that start aired. Quartile and completion beacons may arrive before
or after the start, in any order, and in any batch; grouping by impression_id
over all beacons seen so far gives the same answer whatever the arrival order.
"""

from __future__ import annotations

import duckdb
import pyarrow as pa

from adlake.tables import FACT_SCHEMA

IMPRESSIONS_SQL = """
with b as (select * from beacons where impression_id is not null),
starts as (
    select impression_id,
           min(event_ts) as event_ts
    from b where event_type = 'impression_start'
    group by impression_id
)
select
    s.impression_id,
    any_value(b.ad_request_id)                       as ad_request_id,
    first(b.campaign_id order by b.event_type = 'impression_start' desc, b.received_ts)
        as campaign_id,
    first(b.viewer_id order by b.event_type = 'impression_start' desc, b.received_ts)
        as viewer_id,
    first(b.device_type order by b.event_type = 'impression_start' desc, b.received_ts)
        as device_type,
    s.event_ts,
    min(b.received_ts)                               as first_received_ts,
    bool_or(b.event_type = 'quartile_25')            as reached_q25,
    bool_or(b.event_type = 'quartile_50')            as reached_q50,
    bool_or(b.event_type = 'quartile_75')            as reached_q75,
    bool_or(b.event_type = 'ad_complete')            as completed,
    bool_or(b.event_type = 'ad_skip')                as skipped,
    cast(epoch_ms(max(b.event_ts)) - epoch_ms(s.event_ts) as bigint) as watched_ms
from starts s join b using (impression_id)
group by s.impression_id, s.event_ts
order by s.event_ts, s.impression_id
"""


def build_impressions(beacons: pa.Table) -> pa.Table:
    con = duckdb.connect()
    con.register("beacons", beacons)
    out = con.sql(IMPRESSIONS_SQL).to_arrow_table()
    return out.cast(FACT_SCHEMA.as_arrow())


def dedupe(beacons: pa.Table) -> pa.Table:
    """Keep the first copy of each beacon_id (client retries resend the same id)."""
    con = duckdb.connect()
    con.register("beacons", beacons)
    return (
        con.sql(
            """
        select * exclude (rn) from (
            select *, row_number() over (partition by beacon_id order by received_ts) as rn
            from beacons
        ) where rn = 1
        """
        )
        .to_arrow_table()
        .cast(beacons.schema)
    )
