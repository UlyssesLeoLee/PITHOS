"""DB-API 2.0 Cursor and AsyncCursor (interface design).

The cursor contract: execute / executemany / fetchone / fetchall /
fetchmany / close / setinputsizes / setoutputsize / description /
rowcount / rownumber. I/O requires the P5.1 gateway.
"""

from __future__ import annotations

from typing import Any, Optional, Sequence

from . import errors


class Cursor:
    """Blocking DB-API 2.0 Cursor."""

    def __init__(self, connection):
        self.connection = connection
        self._closed = False
        self._description = None
        self._rowcount = -1
        self._rownumber = 0

    @property
    def description(self):
        """Sequence of 7-item tuples (DB-API 2.0): name, type_code,
        display_size, internal_size, precision, scale, null_ok."""
        return self._description

    @property
    def rowcount(self) -> int:
        return self._rowcount

    @property
    def rownumber(self) -> int:
        return self._rownumber

    @property
    def closed(self) -> bool:
        return self._closed

    def execute(self, operation: str, parameters: Optional[Sequence[Any]] = None) -> "Cursor":
        """Prepare and execute a database operation."""
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        if self.connection.closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "Cursor.execute() requires the P5.1 PG wire gateway."
        )

    def executemany(
        self, operation: str, seq_of_parameters: Sequence[Sequence[Any]]
    ) -> "Cursor":
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        raise NotImplementedError(
            "Cursor.executemany() requires the P5.1 PG wire gateway."
        )

    def fetchone(self) -> Optional[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        raise NotImplementedError("Cursor.fetchone() requires the P5.1 PG wire gateway.")

    def fetchall(self) -> Sequence[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        raise NotImplementedError("Cursor.fetchall() requires the P5.1 PG wire gateway.")

    def fetchmany(self, size: int = 1) -> Sequence[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        raise NotImplementedError("Cursor.fetchmany() requires the P5.1 PG wire gateway.")

    def close(self) -> None:
        self._closed = True

    def setinputsizes(self, sizes):  # noqa: D401
        pass  # DB-API 2.0 optional; no-op by design

    def setoutputsize(self, size, column):  # noqa: D401
        pass  # DB-API 2.0 optional; no-op by design

    def copy_from(self, table: str, columns: Sequence[str], source: Any):
        raise NotImplementedError(
            "Cursor.copy_from() requires the P5.1 PG wire gateway COPY protocol."
        )

    def copy_to(self, table: str, columns: Sequence[str], target: Any):
        raise NotImplementedError(
            "Cursor.copy_to() requires the P5.1 PG wire gateway COPY protocol."
        )


class AsyncCursor:
    """Async (asyncpg-style) Cursor."""

    def __init__(self, connection):
        self.connection = connection
        self._closed = False
        self._description = None
        self._rowcount = -1

    @property
    def description(self):
        return self._description

    @property
    def rowcount(self) -> int:
        return self._rowcount

    @property
    def closed(self) -> bool:
        return self._closed

    async def execute(self, operation: str, parameters: Optional[Sequence[Any]] = None) -> "AsyncCursor":
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        if self.connection.closed:
            raise errors.InterfaceError("connection is closed")
        raise NotImplementedError(
            "AsyncCursor.execute() requires the P5.1 PG wire gateway."
        )

    async def fetchone(self) -> Optional[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        raise NotImplementedError("AsyncCursor.fetchone() requires the P5.1 PG wire gateway.")

    async def fetchall(self) -> Sequence[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        raise NotImplementedError("AsyncCursor.fetchall() requires the P5.1 PG wire gateway.")

    async def fetchmany(self, size: int = 1) -> Sequence[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        raise NotImplementedError("AsyncCursor.fetchmany() requires the P5.1 PG wire gateway.")

    async def close(self) -> None:
        self._closed = True

    async def __aenter__(self) -> "AsyncCursor":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def copy_from(self, table: str, columns: Sequence[str], source: Any):
        raise NotImplementedError(
            "AsyncCursor.copy_from() requires the P5.1 PG wire gateway COPY protocol."
        )

    async def copy_to(self, table: str, columns: Sequence[str], target: Any):
        raise NotImplementedError(
            "AsyncCursor.copy_to() requires the P5.1 PG wire gateway COPY protocol."
        )
