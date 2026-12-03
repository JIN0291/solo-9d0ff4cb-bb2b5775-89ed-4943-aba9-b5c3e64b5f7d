"""Report query execution on top of the two-connection pool.

Prepare/reuse contract (mirrors what is visible in PostgreSQL itself):

* The report statement :data:`app.calibers.REPORT_PREPARE_SQL` is prepared at
  most once per physical connection, under the stable name
  ``report_daily(text, text)``.
* Its ``$2`` parameter carries the **admission-time caliber metric**. Switching
  caliber or publishing a new version therefore never requires a new PREPARE on
  a healthy connection — the same statement is EXECUTE'd with the new metric
  literal. A fresh physical connection (first open, or replacement after a
  failure) starts with empty bookkeeping and prepares once.
* ``prepares`` / ``executions`` on :class:`PooledConnection` count the actual
  PREPARE / report-EXECUTE statements issued on that physical connection, and
  ``prepared_statement_reused`` tells the caller whether this execution hit an
  already-prepared statement. ``/debug/pool`` cross-checks the bookkeeping
  against the server-side ``pg_prepared_statements`` view.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from psycopg import sql

from .calibers import REPORT_PREPARE_SQL, REPORT_STATEMENT_NAME, Caliber
from .pool import PooledConnection, TwoConnectionPool

logger = logging.getLogger("report.service")


@dataclass
class ReportResult:
    value: Decimal
    caliber: Caliber
    conn_no: int
    backend_pid: int | None
    prepared_reused: bool
    prepares: int
    executions: int


async def ensure_report_prepared(pc: PooledConnection) -> bool:
    """Ensure the stable report statement is prepared on ``pc``.

    Returns True when the statement was already prepared on this physical
    connection (reuse), False when a fresh PREPARE was issued. There is no
    deallocate/re-prepare on caliber or version switches: the single
    parameterized statement serves every caliber.
    """
    if pc.report_statement == REPORT_STATEMENT_NAME:
        return True

    await pc.conn.execute(REPORT_PREPARE_SQL)
    pc.report_statement = REPORT_STATEMENT_NAME
    pc.prepares += 1
    logger.info(
        "conn#%s (pid=%s) PREPARE %s once for all calibers",
        pc.conn_no,
        pc.backend_pid,
        REPORT_STATEMENT_NAME,
    )
    return False


def _build_execute_sql(site_code: str, metric: str) -> sql.Composed:
    """Build ``EXECUTE report_daily ('<site>', '<metric>')``.

    The arguments are inlined as safely-quoted literals (the site code is
    external input; the metric comes from the caliber row / CHECK constraint).
    SQL-level EXECUTE plans with the literal values folded, which is what makes
    a piece-count execution plan exactly the count(*) / site-index plan.
    """
    return sql.SQL("EXECUTE {} ({}, {})").format(
        sql.SQL(REPORT_STATEMENT_NAME),
        sql.Literal(site_code),
        sql.Literal(metric),
    )


async def run_report(
    pool: TwoConnectionPool,
    caliber: Caliber,
    site_code: str,
    delay_ms: int = 0,
    fail: bool = False,
) -> ReportResult:
    async with pool.acquire() as pc:
        reused = await ensure_report_prepared(pc)

        if delay_ms:
            # Hold the connection while sleeping, so callers can reproduce
            # queueing (and publish a new caliber while queries wait).
            await pc.conn.execute("SELECT pg_sleep(%s)", (delay_ms / 1000.0,))

        if fail:
            # Deterministic failure path for self-testing slot recovery.
            await pc.conn.execute("SELECT 1 / 0")

        cur = await pc.conn.execute(_build_execute_sql(site_code, caliber.metric))
        row = await cur.fetchone()
        pc.executions += 1
        value: Any = row[0]
        logger.info(
            "conn#%s EXECUTE %s site=%s metric=%s version=v%s reused=%s "
            "prepares=%s executions=%s value=%s",
            pc.conn_no,
            REPORT_STATEMENT_NAME,
            site_code,
            caliber.metric,
            caliber.version,
            reused,
            pc.prepares,
            pc.executions,
            value,
        )
        return ReportResult(
            value=Decimal(str(value)),
            caliber=caliber,
            conn_no=pc.conn_no,
            backend_pid=pc.backend_pid,
            prepared_reused=reused,
            prepares=pc.prepares,
            executions=pc.executions,
        )


async def explain_report(
    pool: TwoConnectionPool,
    site_code: str,
    metric: str,
    analyze: bool = True,
    buffers: bool = True,
) -> dict:
    """Run EXPLAIN (ANALYZE, BUFFERS) of the real prepared statement.

    Uses a pooled physical connection and its actual ``report_daily``
    statement, so the returned plan is the genuine execution plan for the
    selected metric/site. This is a debug-only probe and does not advance the
    report execution counter.
    """
    async with pool.acquire() as pc:
        reused = await ensure_report_prepared(pc)
        opts = []
        if analyze:
            opts.append("ANALYZE")
        if buffers:
            opts.append("BUFFERS")
        opts.append("VERBOSE")
        explain_sql = sql.SQL("EXPLAIN ({}) {}").format(
            sql.SQL(", ".join(opts)),
            _build_execute_sql(site_code, metric),
        )
        cur = await pc.conn.execute(explain_sql)
        rows = await cur.fetchall()
        plan_lines = [r[0] for r in rows]
        server_stmts = await pc.inspect()
        return {
            "site_code": site_code,
            "metric": metric,
            "connection": {
                "conn_no": pc.conn_no,
                "backend_pid": pc.backend_pid,
            },
            "prepared_statement_reused": reused,
            "prepares_on_connection": pc.prepares,
            "executions_on_connection": pc.executions,
            "server_prepared_statements": server_stmts["server_prepared_statements"],
            "plan": plan_lines,
        }
