"""Pacing: the signal an ad server needs to stop over-delivery.

This project computes the signal; it does not run an ad server. For each campaign
and event day it reports delivery against the daily budget, the hour the budget
was used up (when a real-time pacing service should have told the ad server to
stop), the impressions served after that, and frequency-cap breaches.
"""

from __future__ import annotations

import duckdb
import pyarrow as pa

from adlake.generator import Campaign

PACING_SQL = """
with f as (
    select fact.campaign_id, viewer_id, event_ts, cast(event_ts as date) as day,
           c.daily_impression_budget as budget, c.frequency_cap as cap
    from fact join campaigns c using (campaign_id)
),
r as (
    select *, row_number() over (partition by campaign_id, day order by event_ts) as n from f
),
caps as (
    select campaign_id, day, sum(greatest(cnt - cap, 0)) as cap_excess
    from (select campaign_id, day, viewer_id, any_value(cap) as cap, count(*) as cnt
          from f group by campaign_id, day, viewer_id)
    group by campaign_id, day
)
select
    r.campaign_id,
    r.day,
    count(*)                                            as delivered,
    any_value(r.budget)                                 as budget,
    round(count(*) * 1.0 / any_value(r.budget), 3)      as pacing,
    min(r.event_ts) filter (where r.n = r.budget)       as budget_hit_at,
    greatest(count(*) - any_value(r.budget), 0)         as over_delivered,
    coalesce(any_value(caps.cap_excess), 0)             as frequency_cap_excess
from r left join caps using (campaign_id, day)
group by r.campaign_id, r.day
order by r.day, r.campaign_id
"""


def pacing_report(fact: pa.Table, campaigns: list[Campaign]) -> list[dict]:
    con = duckdb.connect()
    con.register("fact", fact)
    con.register(
        "campaigns",
        pa.Table.from_pylist(
            [
                {
                    "campaign_id": c.campaign_id,
                    "daily_impression_budget": c.daily_impression_budget,
                    "frequency_cap": c.frequency_cap,
                }
                for c in campaigns
            ]
        ),
    )
    cols = [d[0] for d in con.execute(PACING_SQL).description]
    return [dict(zip(cols, row, strict=True)) for row in con.execute(PACING_SQL).fetchall()]
