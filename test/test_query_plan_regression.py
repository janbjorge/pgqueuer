"""EXPLAIN guards that the dequeue path still hits the entrypoint-leading indexes (#668)."""

from __future__ import annotations

import json
import uuid
from datetime import timedelta
from typing import Any

import pytest

from pgqueuer import db, queries
from pgqueuer.adapters.persistence import qb
from pgqueuer.adapters.persistence.query_helpers import cell
from pgqueuer.domain.types import QueueEntrypoint, QueueManagerId


def queue_table() -> str:
    return qb.DBSettings().queue_table


def entrypoint_names() -> list[str]:
    return ["a", "b", "c", "d"]


def entrypoints() -> list[QueueEntrypoint]:
    return [QueueEntrypoint(name) for name in entrypoint_names()]


# Large enough that the planner prefers the index over a Seq Scan.
def seed_rows() -> int:
    return 3000


def _flatten(node: dict[str, Any]) -> list[dict[str, Any]]:
    out = [node]
    children = node.get("Plans")
    if isinstance(children, list):
        for child in children:
            out.extend(_flatten(child))
    return out


async def _plan_nodes(driver: db.Driver, sql: str, *args: object) -> list[dict[str, Any]]:
    rows = await driver.fetch("EXPLAIN (FORMAT JSON) " + sql, *args)
    raw = rows[0]["QUERY PLAN"]
    assert isinstance(raw, str)
    plan = json.loads(raw)
    return _flatten(plan[0]["Plan"])


async def _analyze_nodes(driver: db.Driver, sql: str, *args: object) -> list[dict[str, Any]]:
    # EXPLAIN ANALYZE executes the query; dequeue mutates (UPDATE + log INSERT),
    # so run inside a transaction we roll back to keep the guard side-effect-free.
    await driver.execute("BEGIN")
    try:
        rows = await driver.fetch("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, *args)
    finally:
        await driver.execute("ROLLBACK")
    raw = rows[0]["QUERY PLAN"]
    assert isinstance(raw, str)
    plan = json.loads(raw)
    return _flatten(plan[0]["Plan"])


async def _seed(driver: db.Driver) -> queries.Queries:
    q = queries.Queries(driver)
    names = entrypoint_names()
    eps = [names[i % len(names)] for i in range(seed_rows())]
    await q.enqueue(eps, [None] * seed_rows(), [i % 7 for i in range(seed_rows())])
    await driver.execute(f"ANALYZE {queue_table()};")
    return q


# Bulk backlog large enough that a regressed global scan is unmistakable next to a
# proportional per-entrypoint plan. Raw INSERT (not enqueue) keeps seeding cheap.
def bulk_rows() -> int:
    return 50_000


def bulk_eps() -> int:
    return 8


def batch() -> int:
    return 10


async def _bulk_seed(driver: db.Driver, rows: int, n_eps: int) -> None:
    await driver.execute(f"TRUNCATE {queue_table()};")
    await driver.execute(
        f"""
        INSERT INTO {queue_table()} (priority, entrypoint, status, execute_after)
        SELECT g % 32, 'ep_' || (g % {n_eps}), 'queued', NOW() - interval '1 second'
        FROM generate_series(1, {rows}) g;
        """
    )
    await driver.execute(f"ANALYZE {queue_table()};")


def _queue_scans(nodes: list[dict[str, Any]]) -> list[dict[str, Any]]:
    table = queue_table()
    return [n for n in nodes if n.get("Relation Name") == table]


def _rows_scanned(nodes: list[dict[str, Any]]) -> int:
    # Under a Nested Loop / LATERAL, EXPLAIN reports `Actual Rows` as a per-loop
    # average, not the total. Multiply by `Actual Loops` so the bound counts the
    # real rows the scan touched across all entrypoints.
    return sum(
        round((n.get("Actual Rows") or 0) * (n.get("Actual Loops") or 1))
        for n in _queue_scans(nodes)
    )


def _scan_summary(nodes: list[dict[str, Any]]) -> list[tuple[object, ...]]:
    return [
        (n.get("Node Type"), n.get("Actual Rows"), n.get("Actual Loops"))
        for n in _queue_scans(nodes)
    ]


# Every dequeue shape: capacity-gated shapes render `LIMIT LEAST(batch, remaining)`
# in the LATERAL, ungated ones a plain `LIMIT batch` — the planner must stay on the
# partial index for both variants.
def dequeue_shapes() -> list[object]:
    return [
        pytest.param(0, None, id="no_gates"),
        pytest.param(1000, None, id="entrypoint_gate"),
        pytest.param(0, 1000, id="global_gate"),
        pytest.param(1000, 1000, id="both_gates"),
    ]


@pytest.mark.parametrize(("concurrency_limit", "global_limit"), dequeue_shapes())
async def test_dequeue_uses_entrypoint_priority_index(
    apgdriver: db.Driver,
    concurrency_limit: int,
    global_limit: int | None,
) -> None:
    """Each shape's LATERAL reads the (entrypoint, priority, id) index, not a Seq Scan (#667)."""
    q = await _seed(apgdriver)
    query = q.qbq.build_dequeue_query(
        batch_size=10,
        entrypoints=entrypoints(),
        concurrency_limits=[concurrency_limit] * len(entrypoints()),
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=global_limit,
        heartbeat_timeout=timedelta(seconds=30),
    )
    nodes = await _plan_nodes(apgdriver, query.sql, *query.args)
    ep_prio_id_idx = f"{queue_table()}_ep_prio_id_idx"
    used = [
        n
        for n in nodes
        if "Index" in (n.get("Node Type") or "") and n.get("Index Name") == ep_prio_id_idx
    ]
    assert used, (
        f"dequeue plan no longer uses {ep_prio_id_idx}; "
        f"nodes={[(n.get('Node Type'), n.get('Index Name')) for n in nodes]}"
    )


async def test_next_deferred_eta_uses_execute_after_index(apgdriver: db.Driver) -> None:
    """next_deferred_eta reads the (entrypoint, execute_after) index with a LIMIT (#668)."""
    q = await _seed(apgdriver)
    await q.enqueue(
        entrypoint_names(),
        [None] * len(entrypoints()),
        [0] * len(entrypoints()),
        [timedelta(seconds=60)] * len(entrypoints()),
    )
    await apgdriver.execute(f"ANALYZE {queue_table()};")
    nodes = await _plan_nodes(apgdriver, q.qbq.build_next_deferred_eta_query(), entrypoints())
    ep_ea_idx = f"{queue_table()}_ep_ea_idx"
    assert any(n.get("Index Name") == ep_ea_idx for n in nodes), (
        f"eta plan no longer uses {ep_ea_idx}; "
        f"nodes={[(n.get('Node Type'), n.get('Index Name')) for n in nodes]}"
    )
    assert any(n.get("Node Type") == "Limit" for n in nodes), "eta lost its LIMIT shape"


async def test_next_deferred_eta_reads_one_row_per_entrypoint(apgdriver: db.Driver) -> None:
    """next_deferred_eta reads one index entry per entrypoint, not the whole deferred backlog."""
    q = queries.Queries(apgdriver)
    await apgdriver.execute(
        f"""
        INSERT INTO {queue_table()} (priority, entrypoint, status, execute_after)
        SELECT 0, 'a', 'queued', NOW() + g * interval '1 second'
        FROM generate_series(1, {seed_rows()}) g;
        """
    )
    await apgdriver.execute(f"ANALYZE {queue_table()};")
    nodes = await _analyze_nodes(apgdriver, q.qbq.build_next_deferred_eta_query(), entrypoints())
    scanned = _rows_scanned(nodes)
    assert scanned <= len(entrypoints()), (
        f"eta scanned {scanned} rows; one per entrypoint expected. nodes={_scan_summary(nodes)}"
    )


async def test_has_queued_work_is_existence_probe(apgdriver: db.Driver) -> None:
    """has_queued_work keeps its LIMIT 1 existence shape, not a full COUNT(*) (#668)."""
    q = await _seed(apgdriver)
    nodes = await _plan_nodes(apgdriver, q.qbq.build_has_queued_work(), entrypoints())
    assert any(n.get("Node Type") == "Limit" for n in nodes), (
        "has_queued_work lost its LIMIT 1 existence-probe shape; "
        f"nodes={[n.get('Node Type') for n in nodes]}"
    )


@pytest.mark.parametrize(("concurrency_limit", "global_limit"), dequeue_shapes())
async def test_dequeue_plan_scans_proportional_to_batch(
    apgdriver: db.Driver,
    concurrency_limit: int,
    global_limit: int | None,
) -> None:
    """Each dequeue shape scans O(entrypoints*batch) rows, not the whole backlog (#668).

    The gated shapes matter most: their worker_load/picked probes must stay on
    index scans, or every production dequeue walks the backlog.
    """
    await _bulk_seed(apgdriver, bulk_rows(), bulk_eps())
    q = queries.Queries(apgdriver)
    eps = [QueueEntrypoint(f"ep_{i}") for i in range(bulk_eps())]
    query = q.qbq.build_dequeue_query(
        batch_size=batch(),
        entrypoints=eps,
        concurrency_limits=[concurrency_limit] * bulk_eps(),
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=global_limit,
        heartbeat_timeout=timedelta(seconds=30),
    )
    nodes = await _analyze_nodes(apgdriver, query.sql, *query.args)

    # Matches "Seq Scan" and "Parallel Seq Scan" — any full-table walk.
    seq = [n for n in _queue_scans(nodes) if (n.get("Node Type") or "").endswith("Seq Scan")]
    assert not seq, (
        f"dequeue fell back to a Seq Scan on {queue_table()}; nodes={_scan_summary(nodes)}"
    )

    scanned = _rows_scanned(nodes)
    row_bound = bulk_eps() * batch() * 4
    assert scanned <= row_bound, (
        f"dequeue scanned {scanned} rows (bound {row_bound}); a proportional plan reads "
        f"~entrypoints*batch, a regressed global scan reads ~{bulk_rows()}. "
        f"nodes={_scan_summary(nodes)}"
    )


@pytest.mark.parametrize(("concurrency_limit", "global_limit"), dequeue_shapes())
async def test_dequeue_reads_past_no_deferred_jobs(
    apgdriver: db.Driver,
    concurrency_limit: int,
    global_limit: int | None,
) -> None:
    """A dequeue does not read past the jobs a retry storm put in backoff (#1132)."""
    await apgdriver.execute(
        f"""
        INSERT INTO {queue_table()} (priority, entrypoint, status, execute_after)
        SELECT 0, 'ep_0', 'queued', NOW() - interval '1 second'
        FROM generate_series(1, {bulk_rows() + batch()}) g;
        """
    )
    await apgdriver.execute(f"ANALYZE {queue_table()};")
    # The statistics still say every job is due, as they do until the next ANALYZE.
    await apgdriver.execute(
        f"UPDATE {queue_table()} SET execute_after = NOW() + interval '1 hour' "
        f"WHERE id <= {bulk_rows()};"
    )
    await apgdriver.execute(f"VACUUM {queue_table()};")
    query = queries.Queries(apgdriver).qbq.build_dequeue_query(
        batch_size=batch(),
        entrypoints=[QueueEntrypoint("ep_0")],
        concurrency_limits=[concurrency_limit],
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=global_limit,
        heartbeat_timeout=timedelta(seconds=30),
    )
    nodes = await _analyze_nodes(apgdriver, query.sql, *query.args)
    read = sum(
        (n.get("Actual Rows", 0) + n.get("Rows Removed by Filter", 0)) * n.get("Actual Loops", 1)
        for n in _queue_scans(nodes)
    )
    assert read <= batch() * 4, f"dequeue read {read} rows; nodes={_scan_summary(nodes)}"


@pytest.mark.parametrize("global_limit", [None, 1000], ids=["entrypoint_gate", "both_gates"])
async def test_dequeue_gate_skips_saturated_entrypoints(
    apgdriver: db.Driver,
    global_limit: int | None,
) -> None:
    """Saturated entrypoints are gated out by the CTE, not by scanning their queued rows (#668)."""
    await _bulk_seed(apgdriver, bulk_rows(), bulk_eps())
    # One picked job per entrypoint puts each at concurrency_limit=1, so the
    # `available` CTE empties and the per-entrypoint LATERAL is never entered.
    await apgdriver.execute(
        f"""
        INSERT INTO {queue_table()}
            (priority, entrypoint, status, execute_after, queue_manager_id, heartbeat)
        SELECT 31, 'ep_' || (e % {bulk_eps()}), 'picked', NOW() - interval '1 second',
               gen_random_uuid(), NOW()
        FROM generate_series(1, {bulk_eps()}) e;
        """
    )
    await apgdriver.execute(f"ANALYZE {queue_table()};")

    q = queries.Queries(apgdriver)
    eps = [QueueEntrypoint(f"ep_{i}") for i in range(bulk_eps())]
    query = q.qbq.build_dequeue_query(
        batch_size=batch(),
        entrypoints=eps,
        concurrency_limits=[1] * bulk_eps(),
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=global_limit,
        heartbeat_timeout=timedelta(seconds=30),
    )
    nodes = await _analyze_nodes(apgdriver, query.sql, *query.args)

    # Only the picked aggregate and stale probe touch the table (~bulk_eps() rows each);
    # the queued LATERAL must read nothing because every entrypoint is gated out.
    scanned = _rows_scanned(nodes)
    bound = bulk_eps() * 4
    assert scanned <= bound, (
        f"saturated-gate dequeue scanned {scanned} queue rows (bound {bound}); "
        f"the concurrency gate should exclude every entrypoint before the LATERAL fires. "
        f"nodes={_scan_summary(nodes)}"
    )


@pytest.mark.parametrize("concurrency_limit", [10, 5000], ids=["small", "huge"])
async def test_dequeue_plan_is_independent_of_concurrency_limit(
    apgdriver: db.Driver,
    concurrency_limit: int,
) -> None:
    """Slot bookkeeping costs the same at any concurrency_limit (#761).

    A naive free-slot search materializes one row per configured seat, which
    makes every poll O(concurrency_limit). The row bound here is what catches
    that: _rows_scanned counts only queue-table scans, so it stays flat while
    generated rows explode.
    """
    await _bulk_seed(apgdriver, bulk_rows(), bulk_eps())
    q = queries.Queries(apgdriver)
    eps = [QueueEntrypoint(f"ep_{i}") for i in range(bulk_eps())]
    query = q.qbq.build_dequeue_query(
        batch_size=batch(),
        entrypoints=eps,
        concurrency_limits=[concurrency_limit] * bulk_eps(),
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )
    nodes = await _analyze_nodes(apgdriver, query.sql, *query.args)
    produced = sum(round((n.get("Actual Rows") or 0) * (n.get("Actual Loops") or 1)) for n in nodes)
    bound = bulk_eps() * batch() * 40
    assert produced <= bound, (
        f"dequeue produced {produced} rows at concurrency_limit={concurrency_limit} "
        f"(bound {bound}); slot bookkeeping is scaling with the limit rather than "
        f"the batch. nodes={_scan_summary(nodes)}"
    )


async def _dequeue_picked_backlog(driver: db.Driver, stale: int) -> tuple[set[object], int]:
    """Dequeue from a backlog of picked jobs, *stale* of them with a timed-out heartbeat.

    Returns the ids dequeued and the rows the plan read to find them.
    """
    await driver.execute(
        f"""
        INSERT INTO {queue_table()} (priority, entrypoint, status)
        SELECT 0, 'ep_' || (g % {bulk_eps()}), 'picked'
        FROM generate_series(1, 20000) g;
        """
    )
    await driver.execute(
        f"UPDATE {queue_table()} SET heartbeat = NOW() - interval '1 hour' WHERE id <= {stale};"
    )
    await driver.execute(f"ANALYZE {queue_table()};")
    query = queries.Queries(driver).qbq.build_dequeue_query(
        batch_size=batch(),
        entrypoints=[QueueEntrypoint(f"ep_{i}") for i in range(bulk_eps())],
        concurrency_limits=[0] * bulk_eps(),
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )
    nodes = await _analyze_nodes(driver, query.sql, *query.args)
    read = sum(
        (n.get("Actual Rows", 0) + n.get("Rows Removed by Filter", 0)) * n.get("Actual Loops", 1)
        for n in nodes
    )
    rows = await driver.fetch(query.sql, *query.args)
    return {row["id"] for row in rows}, read  # ty: ignore[unsound-return]


async def test_dequeue_stale_scan_skips_live_picked_jobs(apgdriver: db.Driver) -> None:
    """With no stale job, dequeue reads next to nothing, not every picked row (#904)."""
    dequeued, read = await _dequeue_picked_backlog(apgdriver, stale=0)
    assert dequeued == set()
    assert read < 100, f"dequeue read {read} rows to find no stale job"


async def test_dequeue_stale_scan_finds_stale_jobs(apgdriver: db.Driver) -> None:
    """Stale jobs among many live ones are still re-picked, cheaply (#904)."""
    dequeued, read = await _dequeue_picked_backlog(apgdriver, stale=3)
    assert dequeued == {1, 2, 3}
    assert read < 100, f"dequeue read {read} rows to find 3 stale jobs"


async def test_throughput_timeseries_range_scans_created(apgdriver: db.Driver) -> None:
    """The window is read through the created index, not by walking the history."""
    stats_table = qb.DBSettings().statistics_table
    stats_created_idx = f"{stats_table}_created"
    # A minute apart, so 200k rows span about 139 days of history.
    history_rows = 200_000
    await apgdriver.execute(
        f"""
        INSERT INTO {stats_table} (created, count, priority, status, entrypoint)
        SELECT date_trunc('sec', NOW()) - g * interval '1 minute', 1, 0, 'successful',
               'ep_' || (g % 4)
        FROM generate_series(1, {history_rows}) g;
        """
    )
    await apgdriver.execute(f"ANALYZE {stats_table};")
    last = timedelta(hours=1)
    (row,) = await apgdriver.fetch(
        f"SELECT COUNT(*) AS n FROM {stats_table} WHERE created > NOW() - $1::interval", last
    )
    window = cell(row, "n", int)
    (row,) = await apgdriver.fetch(
        "SELECT relpages FROM pg_class WHERE oid = $1::regclass", stats_table
    )
    pages = cell(row, "relpages", int)
    query = queries.Queries(apgdriver).qbq.build_throughput_timeseries_query()
    nodes = await _analyze_nodes(apgdriver, query, last, timedelta(minutes=1))

    summary = [(n.get("Node Type"), n.get("Relation Name"), n.get("Index Name")) for n in nodes]
    assert any(
        n.get("Index Name") == stats_created_idx and "created" in n.get("Index Cond", "")
        for n in nodes
    ), f"throughput_timeseries no longer range-scans {stats_created_idx}; nodes={summary}"
    stats_scans = [n for n in nodes if n.get("Relation Name") == stats_table]
    read = sum(
        (
            n.get("Actual Rows", 0)
            + n.get("Rows Removed by Filter", 0)
            + n.get("Rows Removed by Index Recheck", 0)
        )
        * n.get("Actual Loops", 1)
        for n in stats_scans
    )
    bound = window + 10
    assert read <= bound, (
        f"throughput_timeseries read {read} statistics rows for a {window}-row window "
        f"(bound {bound}) out of {history_rows}; nodes={summary}"
    )
    blocks = nodes[0].get("Shared Hit Blocks", 0) + nodes[0].get("Shared Read Blocks", 0)
    assert blocks < pages // 10, (
        f"throughput_timeseries touched {blocks} buffers; the table has "
        f"{pages} pages. nodes={summary}"
    )


@pytest.mark.parametrize("global_limit", [None, 1000], ids=["entrypoint_gate", "both_gates"])
async def test_limited_dequeue_cost_is_independent_of_backlog(
    apgdriver: db.Driver,
    global_limit: int | None,
) -> None:
    """The limited dequeue's estimated cost does not grow with the backlog (#1071).

    A cost that follows the backlog ends above jit_above_cost, and every poll is compiled.
    """
    query = queries.Queries(apgdriver).qbq.build_dequeue_query(
        batch_size=batch(),
        entrypoints=[QueueEntrypoint(f"ep_{i}") for i in range(bulk_eps())],
        concurrency_limits=[1] * bulk_eps(),
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=global_limit,
        heartbeat_timeout=timedelta(seconds=30),
    )
    small_backlog = bulk_rows() // 50
    costs = dict[int, float]()
    for rows in (small_backlog, bulk_rows()):
        await _bulk_seed(apgdriver, rows, bulk_eps())
        nodes = await _plan_nodes(apgdriver, query.sql, *query.args)
        costs[rows] = nodes[0]["Total Cost"]

    assert costs[bulk_rows()] <= 2 * costs[small_backlog], (
        f"dequeue cost grew from {costs[small_backlog]} at {small_backlog} queued rows "
        f"to {costs[bulk_rows()]} at {bulk_rows()}; the estimate is following the backlog"
    )


async def _generic_plan_cost(driver: db.Driver, sql: str, args: tuple[object, ...]) -> float:
    await driver.execute("SET plan_cache_mode = force_generic_plan")
    await driver.execute("PREPARE dequeue_1071 AS " + sql)
    try:
        # EXPLAIN EXECUTE takes no bind parameters, so the server quotes each arg as a literal.
        (row,) = await driver.fetch(
            """
            SELECT parameter_types::text[] AS types
            FROM pg_prepared_statements WHERE name = 'dequeue_1071'
            """
        )
        types = row["types"]
        assert isinstance(types, list)
        quoted = ", ".join(
            f"format('%L::%s', ${n}::{kind}, '{kind}')" for n, kind in enumerate(types, 1)
        )
        (row,) = await driver.fetch(f"SELECT concat_ws(', ', {quoted}) AS call_args", *args)
        nodes = await _plan_nodes(driver, f"EXECUTE dequeue_1071({row['call_args']})")
    finally:
        await driver.execute("DEALLOCATE dequeue_1071")
        await driver.execute("RESET plan_cache_mode")
    cost = nodes[0]["Total Cost"]
    assert isinstance(cost, float)
    return cost


@pytest.mark.parametrize("global_limit", [None, 1000], ids=["entrypoint_gate", "both_gates"])
async def test_limited_dequeue_generic_plan_cost_is_independent_of_backlog(
    apgdriver: db.Driver,
    global_limit: int | None,
) -> None:
    """The prepared dequeue's generic plan does not grow with the backlog (#1071).

    A generic plan cannot see a bound LIMIT, so it loses to the custom plan and every poll re-plans.
    """
    query = queries.Queries(apgdriver).qbq.build_dequeue_query(
        batch_size=batch(),
        entrypoints=[QueueEntrypoint(f"ep_{i}") for i in range(bulk_eps())],
        concurrency_limits=[1] * bulk_eps(),
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=global_limit,
        heartbeat_timeout=timedelta(seconds=30),
    )
    small_backlog = bulk_rows() // 50
    costs = dict[int, float]()
    for rows in (small_backlog, bulk_rows()):
        await _bulk_seed(apgdriver, rows, bulk_eps())
        costs[rows] = await _generic_plan_cost(apgdriver, query.sql, query.args)

    assert costs[bulk_rows()] <= 2 * costs[small_backlog], (
        f"generic dequeue plan cost grew from {costs[small_backlog]} at {small_backlog} "
        f"queued rows to {costs[bulk_rows()]} at {bulk_rows()}; the plan cannot see the batch limit"
    )


@pytest.mark.parametrize(
    ("successful_rows", "exception_rows"),
    [(50_000, 50), (50_000, 5_000)],
    ids=["rare_exceptions", "burst_exceptions"],
)
async def test_exception_logs_uses_partial_exception_created_index(
    apgdriver: db.Driver,
    successful_rows: int,
    exception_rows: int,
) -> None:
    """exception_logs reads O(limit) rows through a partial exception index with no Sort."""
    log_table = qb.DBSettings().queue_table_log
    total_rows = successful_rows + exception_rows
    limit = 25
    await apgdriver.execute(
        f"""
        INSERT INTO {log_table} (created, job_id, status, priority, entrypoint)
        SELECT NOW() - g * interval '1 second',
               g,
               CASE
                   WHEN g > {successful_rows} THEN 'exception'::pgqueuer_status
                   ELSE 'successful'::pgqueuer_status
               END,
               0,
               'ep_' || (g % 4)
        FROM generate_series(1, {total_rows}) g;
        """
    )
    await apgdriver.execute(f"ANALYZE {log_table};")
    (page_row,) = await apgdriver.fetch(
        "SELECT relpages FROM pg_class WHERE oid = $1::regclass", log_table
    )
    pages = cell(page_row, "relpages", int)

    sql = queries.Queries(apgdriver).qbq.build_failed_jobs_query()
    nodes = await _analyze_nodes(apgdriver, sql, limit)
    summary = [
        (
            n.get("Node Type"),
            n.get("Index Name"),
            n.get("Actual Rows"),
            n.get("Rows Removed by Filter"),
        )
        for n in nodes
    ]

    assert not any(n.get("Node Type") == "Sort" for n in nodes), (
        f"exception_logs sorted instead of reading in created DESC order; nodes={summary}"
    )

    index_scans = [
        n
        for n in nodes
        if n.get("Relation Name") == log_table and "Index" in (n.get("Node Type") or "")
    ]
    assert index_scans, f"exception_logs did not use an index scan; nodes={summary}"
    used_index = index_scans[0].get("Index Name")
    assert isinstance(used_index, str)
    (idx_row,) = await apgdriver.fetch(
        """
        SELECT idx.indpred IS NOT NULL AS is_partial
        FROM pg_index idx
        JOIN pg_class cls ON cls.oid = idx.indexrelid
        WHERE cls.relname = $1
        """,
        used_index,
    )
    assert cell(idx_row, "is_partial", bool), (
        f"exception_logs used non-partial index {used_index}; nodes={summary}"
    )

    log_scans = [n for n in nodes if n.get("Relation Name") == log_table]
    read = sum(
        (
            n.get("Actual Rows", 0)
            + n.get("Rows Removed by Filter", 0)
            + n.get("Rows Removed by Index Recheck", 0)
        )
        * n.get("Actual Loops", 1)
        for n in log_scans
    )
    assert read <= limit, (
        f"exception_logs read {read} rows for limit={limit} out of {total_rows}; nodes={summary}"
    )
    blocks = nodes[0].get("Shared Hit Blocks", 0) + nodes[0].get("Shared Read Blocks", 0)
    assert blocks < pages // 10, (
        f"exception_logs touched {blocks} buffers on a {pages}-page table; nodes={summary}"
    )
