"""DB-API 2.0 Connection and AsyncConnection (interface design).

These classes define the *contract* the driver exposes. Network
behaviour that requires a P5.1 PG wire gateway raises
``NotImplementedError`` — nothing is faked.
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Sequence, Union

from . import errors
from .cursor import Cursor, AsyncCursor


class Connection:
    """Blocking DB-API 2.0 Connection.

    ``connect()`` in :mod:`polydb` returns one of these. Until the P5.1
    gateway is available, every I/O method raises ``NotImplementedError``.
    """

    def __init__(self, *, host, port, user, password, database, sslmode, connect_timeout):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.sslmode = sslmode
        self.connect_timeout = connect_timeout
        self._closed = False
        self._autocommit = False

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def autocommit(self) -> bool:
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._autocommit = bool(value)

    def cursor(self) -> "Cursor":
        """Return a new :class:`Cursor` using this connection."""
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        return Cursor(self)

    def commit(self) -> None:
        """Commit any pending transaction."""
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "Connection.commit() requires the P5.1 PG wire gateway."
        )

    def rollback(self) -> None:
        """Roll back any pending transaction."""
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "Connection.rollback() requires the P5.1 PG wire gateway."
        )

    def close(self) -> None:
        """Close the connection (idempotent)."""
        self._closed = True

    # --- DB-API 2.0 cursor shortcuts ---

    def execute(self, operation: str, parameters: Optional[Sequence[Any]] = None) -> "Cursor":
        """Execute a statement and return a cursor (shortcut)."""
        cur = self.cursor()
        cur.execute(operation, parameters)
        return cur

    def copy_from(
        self,
        table: str,
        columns: Sequence[str],
        source: Any,
    ):
        """Bulk-load rows into ``table`` (DB-API extension).

        Parameters mirror psycopg2's copy_from. Requires P5.1 COPY
        protocol support; raises ``NotImplementedError`` until then.
        """
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "Connection.copy_from() requires the P5.1 PG wire gateway COPY protocol."
        )

    def copy_to(self, table: str, columns: Sequence[str], target: Any):
        """Bulk-export rows from ``table`` (DB-API extension)."""
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "Connection.copy_to() requires the P5.1 PG wire gateway COPY protocol."
        )


class AsyncConnection:
    """Async (asyncpg-style) Connection.

    ``connect_async()`` returns one of these. Designed for
    ``async with polydb.connect_async(...) as conn:``. Same P5.1
    dependency caveat as the blocking connection.
    """

    def __init__(self, *, host, port, user, password, database, sslmode, connect_timeout):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.sslmode = sslmode
        self.connect_timeout = connect_timeout
        self._closed = False
        self._autocommit = False

    @property
    def closed(self) -> bool:
        return self._closed

    @property
    def autocommit(self) -> bool:
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._autocommit = bool(value)

    async def cursor(self) -> "AsyncCursor":
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        return AsyncCursor(self)

    async def commit(self) -> None:
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "AsyncConnection.commit() requires the P5.1 PG wire gateway."
        )

    async def rollback(self) -> None:
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "AsyncConnection.rollback() requires the P5.1 PG wire gateway."
        )

    async def close(self) -> None:
        self._closed = True

    async def __aenter__(self) -> "AsyncConnection":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def execute(
        self, operation: str, parameters: Optional[Sequence[Any]] = None
    ) -> "AsyncCursor":
        cur = await self.cursor()
        await cur.execute(operation, parameters)
        return cur

    async def copy_from(self, table: str, columns: Sequence[str], source: Any):
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "AsyncConnection.copy_from() requires the P5.1 PG wire gateway COPY protocol."
        )

    async def copy_to(self, table: str, columns: Sequence[str], target: Any):
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "AsyncConnection.copy_to() requires the P5.1 PG wire gateway COPY protocol."
        )
