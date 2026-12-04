"""Write-audit-publish on Iceberg branches.

1. Write: the new state goes to a branch named for the batch. `main`, which every
   report reads, does not change.
2. Audit: SQL assertions run against the branch.
3. Publish: if every assertion passes, `main` is fast-forwarded to the branch
   head in one metadata commit. If any fails, the branch is dropped and `main`
   never saw the data.

Fast-forward is only allowed when `main` has not moved since the branch was cut,
so a publish can never silently discard someone else's commit.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass, field

import duckdb
import pyarrow as pa
from pyiceberg.expressions import BooleanExpression
from pyiceberg.table import Table

# Each audit returns one row per violation. Zero rows means the check passes.
AUDITS: dict[str, str] = {
    "no_duplicate_impression_ids": """
        select impression_id, count(*) n from fact group by impression_id having count(*) > 1
    """,
    "campaign_id_present": """
        select impression_id from fact where campaign_id is null
    """,
    "watched_ms_in_range": """
        select impression_id, watched_ms from fact where watched_ms < 0 or watched_ms > 120000
    """,
    "completion_rate_at_most_one": """
        select campaign_id, cast(event_ts as date) d,
               sum(completed::int) * 1.0 / count(*) as completion_rate
        from fact group by 1, 2 having sum(completed::int) * 1.0 / count(*) > 1.0
    """,
    "completed_implies_not_skipped": """
        select impression_id from fact where completed and skipped
    """,
    "reconciles_with_raw_starts": """
        select 'raw starts' as side, count(distinct impression_id) as n from raw
        where event_type = 'impression_start'
        except
        select 'raw starts', count(*) from fact
    """,
}


@dataclass
class AuditResult:
    passed: bool
    failures: dict[str, int] = field(default_factory=dict)


@dataclass
class PublishResult:
    batch_id: str
    published: bool
    snapshot_id: int | None
    audit: AuditResult


def run_audits(fact: pa.Table, raw_in_scope: pa.Table) -> AuditResult:
    con = duckdb.connect()
    con.register("fact", fact)
    con.register("raw", raw_in_scope)
    failures = {}
    for name, sql in AUDITS.items():
        n = len(con.execute(sql).fetchall())
        if n:
            failures[name] = n
    return AuditResult(passed=not failures, failures=failures)


def write_audit_publish(
    table: Table,
    rows: pa.Table,
    scope: BooleanExpression,
    raw_in_scope: pa.Table,
    batch_id: str,
) -> PublishResult:
    """Replace the rows inside `scope` with `rows`, but only if the audits pass."""
    table.refresh()
    base = table.current_snapshot()
    assert base is not None, "tables are created with an empty first snapshot"
    branch = f"wap_{batch_id}"
    if branch in table.refs():  # left over from a crashed run: start clean
        table.manage_snapshots().remove_branch(branch).commit()
    table.manage_snapshots().create_branch(base.snapshot_id, branch).commit()

    with warnings.catch_warnings():
        # an overwrite of a day with no rows yet is normal here, not worth a warning
        warnings.filterwarnings("ignore", message="Delete operation did not match any records")
        table.overwrite(
            rows,
            overwrite_filter=scope,
            snapshot_properties={"adlake.batch-id": batch_id},
            branch=branch,
        )
    table.refresh()
    head = table.refs()[branch].snapshot_id
    audited = table.scan(row_filter=scope, snapshot_id=head).to_arrow()
    result = run_audits(audited, raw_in_scope)

    if not result.passed:
        table.manage_snapshots().remove_branch(branch).commit()
        return PublishResult(batch_id, False, None, result)

    _fast_forward(table, branch, expected_base=base.snapshot_id)
    return PublishResult(batch_id, True, head, result)


def _fast_forward(table: Table, branch: str, expected_base: int) -> None:
    table.refresh()
    head = table.refs()[branch].snapshot_id
    current = table.current_snapshot()
    if current is None or current.snapshot_id != expected_base:
        raise RuntimeError("main moved while the batch was being audited; refusing to publish")
    if not _is_ancestor(table, expected_base, head):
        raise RuntimeError("branch does not descend from main; refusing to publish")
    (table.manage_snapshots().set_current_snapshot(snapshot_id=head).remove_branch(branch).commit())


def _is_ancestor(table: Table, ancestor: int, snapshot_id: int) -> bool:
    current = table.snapshot_by_id(snapshot_id)
    while current is not None:
        if current.snapshot_id == ancestor:
            return True
        parent = current.parent_snapshot_id
        current = table.snapshot_by_id(parent) if parent is not None else None
    return False
