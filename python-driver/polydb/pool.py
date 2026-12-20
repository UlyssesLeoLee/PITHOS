"""Asyncio-compatible connection pool backed by the wire-protocol client.

``create_pool()`` returns one of these. Designed for::

    pool = polydb.create_pool(min_size=5, max_size=20, ...)
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT * FROM users")

Requires the P5.1 PG wire gateway for actual connection acquisition.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, List, Optional

from . import errors
from .connection import AsyncConnection, Connection


class Pool:
    """Async connection pool with min/max sizing and acquisition timeouts.

    Connections are created lazily up to ``max_size`` via the real
    :class:`ClientConnection`. Acquire runs the blocking connect in an
    executor so the event loop is not blocked. Raises
    ``OperationalError`` if the P5.1 gateway is unreachable.
    """

    def __init__(
        self,
        *,
        min_size: int,
        max_size: int,
        host: str,
        port: int,
        user: Optional[str],
        password: Optional[str],
        database: Optional[str],
        sslmode: str,
        connect_timeout: float = 10.0,
        **kwargs: Any,
    ):
        if min_size < 0:
            raise ValueError("min_size must be >= 0")
        if max_size < 1:
            raise ValueError("max_size must be >= 1")
        if min_size > max_size:
            raise ValueError("min_size must not exceed max_size")
        self.min_size = min_size
        self.max_size = max_size
        self._conn_kwargs = dict(
            host=host,
            port=port,
            user=user,
            password=password,
            database=database,
            sslmode=sslmode,
            connect_timeout=connect_timeout,
        )
        self._conn_kwargs.update(kwargs)
        self._closed = False
        self._queue: Optional[asyncio.Queue] = None
        self._created = 0
        self._in_use = 0
        self._available: List[Connection] = []

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def size(self) -> int:
        return self._created

    async def _ensure_queue(self) -> None:
        if self._queue is None:
            self._queue = asyncio.Queue()

    def _create_connection(self) -> Connection:
        return Connection(**self._conn_kwargs)

    async def acquire(self) -> AsyncConnection:
        """Check out a connection from the pool.

        Creates a new connection (via the real wire-protocol client) if under
        ``max_size``, otherwise waits for one to be released. Raises
        ``OperationalError`` if the P5.1 gateway is unreachable.
        """
        if self._closed:
            raise errors.InterfaceError("pool is closed")
        await self._ensure_queue()
        assert self._queue is not None

        # Reuse an available connection.
        if self._available:
            conn = self._available.pop()
            self._in_use += 1
            return AsyncConnection._wrap(conn)

        # Create a new connection if under max_size.
        if self._created < self.max_size:
            conn = await asyncio.get_event_loop().run_in_executor(
                None, self._create_connection
            )
            try:
                await asyncio.get_event_loop().run_in_executor(None, conn.connect)
            except Exception:
                raise
            self._created += 1
            self._in_use += 1
            return AsyncConnection._wrap(conn)

        # Wait for a released connection.
        await self._queue.get()
        self._in_use += 1
        # After wakeup, try the available list again (simple hand-off).
        if self._available:
            conn = self._available.pop()
            return AsyncConnection._wrap(conn)
        # Spurious wakeup — recurse once.
        return await self.acquire()

    async def release(self, conn: AsyncConnection) -> None:
        """Return a connection to the pool."""
        if self._closed:
            return
        await self._ensure_queue()
        assert self._queue is not None
        self._in_use = max(0, self._in_use - 1)
        underlying = getattr(conn, "_wrapped", None)
        if underlying is not None and not underlying.closed:
            self._available.append(underlying)
        # Signal a waiter that a connection is available.
        try:
            self._queue.put_nowait(None)
        except asyncio.QueueFull:
            pass

    async def close(self) -> None:
        """Close the pool and all connections."""
        self._closed = True
        await self._ensure_queue()
        assert self._queue is not None
        for conn in list(self._available):
            try:
                conn.close()
            except errors.OperationalError:
                pass
        self._available.clear()

    async def __aenter__(self) -> "Pool":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


__all__ = ["Pool"]
