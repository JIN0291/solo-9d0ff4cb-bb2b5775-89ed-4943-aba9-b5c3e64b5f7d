"""A small async PostgreSQL connection pool with exactly two connections.

Design constraints required by the delivery-report API:

* The pool holds at most **two** connections. A third request queues and
  waits for a connection to be returned; waiters are served FIFO.
* A new-version request can take the idle connection while an old-version
  request is still running on the other one.
* Each physical connection prepares the report statement **at most once**
  (stable name ``report_daily``); switching caliber/version only changes the
  metric argument of ``EXECUTE`` and reuses the same prepared statement.
  Only when a physical connection is replaced (error recovery) does the new
  backend prepare the statement again.
* If a query raises, the error propagates to the caller and the connection
  slot is recovered (the broken connection is replaced) so later queries work.
"""
from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import Optional

import psycopg
from psycopg.pq import TransactionStatus

logger = logging.getLogger("report.pool")


class PooledConnection:
    """A single physical connection plus its per-connection bookkeeping."""

    def __init__(self, conn, conn_no: int):
        self.conn = conn
        self.conn_no = conn_no              # stable logical id (1 or 2)
        self.backend_pid: Optional[int] = None
        # Stable name of the single report statement prepared on THIS physical
        # connection, or None before the first PREPARE. It is independent of
        # caliber version/metric because one statement serves all calibers.
        self.report_statement: Optional[str] = None
        self.executions = 0                 # report EXECUTE count on this conn
        self.prepares = 0                   # report PREPARE count on this conn

    async def refresh_pid(self) -> None:
        cur = await self.conn.execute("SELECT pg_backend_pid()")
        row = await cur.fetchone()
        self.backend_pid = row[0]

    def snapshot(self) -> dict:
        return {
            "conn_no": self.conn_no,
            "backend_pid": self.backend_pid,
            "report_statement": self.report_statement,
            "prepares": self.prepares,
            "executions": self.executions,
        }

    async def inspect(self) -> dict:
        """Snapshot plus the real server-side prepared statement names."""
        cur = await self.conn.execute(
            "SELECT name FROM pg_prepared_statements ORDER BY name"
        )
        names = [row[0] for row in await cur.fetchall()]
        snap = self.snapshot()
        snap["server_prepared_statements"] = names
        return snap


class TwoConnectionPool:
    def __init__(self, dsn: str, size: int = 2):
        if size != 2:
            raise ValueError("this pool is intentionally fixed at 2 connections")
        self._dsn = dsn
        self._size = size
        self._idle: asyncio.Queue[PooledConnection] = asyncio.Queue()
        self._checked_out = 0
        self._waiters = 0
        self._lock = asyncio.Lock()
        self._opened = 0
        self._closed = False

    @property
    def size(self) -> int:
        return self._size

    @property
    def checked_out(self) -> int:
        return self._checked_out

    @property
    def idle_count(self) -> int:
        return self._idle.qsize()

    @property
    def waiters(self) -> int:
        return self._waiters

    async def _open_connection(self, conn_no: int) -> PooledConnection:
        raw = await psycopg.AsyncConnection.connect(self._dsn, autocommit=True)
        # Disable psycopg's own automatic prepared-statement caching so the
        # ONLY prepared statement on a physical connection is the report one
        # managed by this service (one-statement-per-connection requirement).
        raw.prepare_threshold = None
        # The report statement is parameterized by (site_code, metric) and the
        # sample is heavily skewed (a 10k-row hub station vs 2-row small
        # stations), plus the two metrics need different aggregate shapes.
        # Force a custom plan per EXECUTE so the planner folds the literal
        # metric/site values: a small-site piece count keeps the index-only
        # plan on idx_waybills_site (weight column never referenced) instead
        # of the cached generic plan that must also serve the weight branch.
        # This changes plan caching only; the PREPARE still happens once per
        # physical connection and the same statement name is reused.
        await raw.execute("SET plan_cache_mode = force_custom_plan")
        pc = PooledConnection(raw, conn_no)
        await pc.refresh_pid()
        logger.info("opened pool connection conn#%s backend_pid=%s", conn_no, pc.backend_pid)
        return pc

    @asynccontextmanager
    async def acquire(self):
        """Acquire a connection; queue (FIFO) when both slots are busy."""
        async with self._lock:
            if self._closed:
                raise RuntimeError("pool is closed")
            pc: Optional[PooledConnection] = None
            if not self._idle.empty():
                pc = self._idle.get_nowait()
            elif self._opened < self._size:
                conn_no = self._opened + 1
                self._opened += 1
                # Connection opening happens outside the lock below.
            else:
                conn_no = None
            self._checked_out += 1

        if pc is None and conn_no is not None:
            try:
                pc = await self._open_connection(conn_no)
            except Exception:
                async with self._lock:
                    self._opened -= 1
                    self._checked_out -= 1
                raise

        if pc is None:
            self._waiters += 1
            try:
                logger.info("no free connection, query queued (waiters=%s)", self._waiters)
                pc = await self._idle.get()
            finally:
                self._waiters -= 1

        broken = False
        try:
            yield pc
        except Exception:
            broken = True
            raise
        finally:
            await self._release(pc, broken)

    async def _release(self, pc: PooledConnection, broken: bool) -> None:
        async with self._lock:
            self._checked_out -= 1
            if broken:
                # Recover the slot: drop the broken physical connection and
                # reopen a fresh one carrying the same logical conn number.
                logger.warning("conn#%s broke; recovering slot", pc.conn_no)
                await self._safe_close(pc)
                try:
                    fresh = await self._open_connection(pc.conn_no)
                except Exception:
                    # Reopen failed: free the slot so a later acquire rebuilds it.
                    self._opened -= 1
                    logger.exception("conn#%s reopen failed; slot freed", pc.conn_no)
                    return
                pc = fresh
            else:
                # Never return a connection stuck in an aborted transaction.
                if pc.conn.info.transaction_status == TransactionStatus.INERROR:
                    await pc.conn.execute("ROLLBACK")
            await self._idle.put(pc)

    async def _safe_close(self, pc: PooledConnection) -> None:
        try:
            await pc.conn.close()
        except Exception:
            logger.debug("error closing broken conn#%s", pc.conn_no, exc_info=True)

    async def close(self) -> None:
        async with self._lock:
            self._closed = True
        while True:
            try:
                pc = self._idle.get_nowait()
            except asyncio.QueueEmpty:
                break
            await self._safe_close(pc)
            self._opened -= 1

    def status(self) -> dict:
        idle = list(self._idle._queue)  # type: ignore[attr-defined]
        return {
            "size": self._size,
            "opened": self._opened,
            "checked_out": self._checked_out,
            "waiters": self._waiters,
            "idle_connections": [pc.snapshot() for pc in idle],
        }

    async def astatus(self) -> dict:
        """Like status(), but also asks each idle connection's server for the
        real list of prepared statements (only safe on idle connections)."""
        idle = list(self._idle._queue)  # type: ignore[attr-defined]
        conns = []
        for pc in idle:
            try:
                conns.append(await pc.inspect())
            except Exception as exc:  # connection may have gone away
                snap = pc.snapshot()
                snap["server_prepared_statements"] = f"inspect failed: {exc}"
                conns.append(snap)
        return {
            "size": self._size,
            "opened": self._opened,
            "checked_out": self._checked_out,
            "waiters": self._waiters,
            "idle_connections": conns,
        }
