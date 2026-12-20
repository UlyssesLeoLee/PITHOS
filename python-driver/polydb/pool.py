"""Asyncio-compatible connection pool (interface design).

``create_pool()`` returns one of these. Designed for::

    pool = polydb.create_pool(min_size=5, max_size=20, ...)
    async with pool.acquire() as conn:
        async with conn.cursor() as cur:
            await cur.execute("SELECT * FROM users")

Requires the P5.1 PG wire gateway for actual connection acquisition.
"""

from __future__ import annotations

import asyncio
from typing import Any, Dict, Optional

from . import errors
from .connection import AsyncConnection


class Pool:
    """Async connection pool with min/max sizing and acquisition timeouts."""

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
            host=host, port=port, user=user, password=password,
            database=database, sslmode=sslmode,
        )
        self._conn_kwargs.update(kwargs)
        self._closed = False
        self._queue: Optional[asyncio.Queue] = None
        self._created = 0
        self._in_use = 0

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def size(self) -> int:
        return self._created

    async def _ensure_queue(self) -> None:
        if self._queue is None:
            self._queue = asyncio.Queue()

    async def acquire(self) -> AsyncConnection:
        """Check out a connection from the pool.

        Raises ``NotImplementedError`` until the P5.1 gateway can
        provide real connections.
        """
        if self._closed:
            raise errors.InterfaceError("pool is closed")
        await self._ensure_queue()
        raise NotImplementedError(
            "Pool.acquire() requires the P5.1 PG wire gateway to "
            "establish real connections."
        )

    async def release(self, conn: AsyncConnection) -> None:
        """Return a connection to the pool."""
        if self._closed:
            return

    async def close(self) -> None:
        """Close the pool and all connections."""
        self._closed = True

    async def __aenter__(self) -> "Pool":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()
