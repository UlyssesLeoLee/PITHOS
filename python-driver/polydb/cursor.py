"""DB-API 2.0 Cursor and AsyncCursor backed by the wire-protocol client.

Executes via :class:`polydb.client.ClientConnection` (simple query path)
and returns real rows from the P5.1 gateway. Until a gateway is reachable,
I/O methods propagate :class:`errors.OperationalError` — nothing is faked.
"""

from __future__ import annotations

from typing import Any, Optional, Sequence

from . import errors
from .protocol import DataRow


class Cursor:
    """Blocking DB-API 2.0 Cursor over the PG wire protocol."""

    def __init__(self, connection):
        self.connection = connection
        self._closed = False
        self._description = None
        self._rowcount = -1
        self._rownumber = 0
        self._rows: list = []
        self._row_index = 0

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

    def execute(
        self, operation: str, parameters: Optional[Sequence[Any]] = None
    ) -> "Cursor":
        """Execute a database operation (simple query path)."""
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        if self.connection.closed:
            raise errors.InterfaceError("connection is closed")

        client = self.connection._ensure_connected()
        statuses, rows, tag = client.execute_simple(operation)
        self._rows = rows
        self._row_index = 0
        self._rowcount = len(rows)
        self._rownumber = 0
        self._description = None  # simple query does not return RowDescription
        return self

    def executemany(
        self, operation: str, seq_of_parameters: Sequence[Sequence[Any]]
    ) -> "Cursor":
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        for params in seq_of_parameters:
            self.execute(operation, params)
        return self

    def fetchone(self) -> Optional[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        if not self._rows or self._row_index >= len(self._rows):
            return None
        row = self._rows[self._row_index]
        self._row_index += 1
        self._rownumber = self._row_index
        return self._convert_row(row)

    def fetchall(self) -> Sequence[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        result = [self._convert_row(r) for r in self._rows[self._row_index :]]
        self._row_index = len(self._rows)
        self._rownumber = self._row_index
        return result

    def fetchmany(self, size: int = 1) -> Sequence[Sequence[Any]]:
        if self._closed:
            raise errors.InterfaceError("cursor is closed")
        chunk = self._rows[self._row_index : self._row_index + size]
        result = [self._convert_row(r) for r in chunk]
        self._row_index += len(chunk)
        self._rownumber = self._row_index
        return result

    def close(self) -> None:
        self._closed = True

    def setinputsizes(self, sizes):  # noqa: D401
        pass  # DB-API 2.0 optional; no-op by design

    def setoutputsize(self, size, column):  # noqa: D401
        pass  # DB-API 2.0 optional; no-op by design

    def copy_from(self, table: str, columns: Sequence[str], source: Any):
        self.connection.copy_from(table, columns, source)

    def copy_to(self, table: str, columns: Sequence[str], target: Any):
        self.connection.copy_to(table, columns, target)

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _convert_row(self, row: DataRow) -> tuple:
        values = []
        for val in row.values:
            if val is None:
                values.append(None)
            else:
                values.append(val.decode("utf-8"))
        return tuple(values)


class AsyncCursor:
    """Async (asyncpg-style) Cursor."""

    def __init__(self, connection):
        self._conn = connection

    @property
    def description(self):
        return None  # simple-query path; extended path can populate later

    @property
    def rowcount(self) -> int:
        return -1

    @property
    def closed(self) -> bool:
        return self._conn.closed

    async def execute(
        self, operation: str, parameters: Optional[Sequence[Any]] = None
    ) -> "AsyncCursor":
        if self._conn.closed:
            raise errors.InterfaceError("connection is closed")
        import asyncio

        await asyncio.get_event_loop().run_in_executor(
            None, lambda: self._conn.execute(operation, parameters)
        )
        return self

    async def fetchone(self) -> Optional[Sequence[Any]]:
        import asyncio

        return await asyncio.get_event_loop().run_in_executor(
            None, self._conn.cursor().fetchone
        )

    async def fetchall(self) -> Sequence[Sequence[Any]]:
        import asyncio

        return await asyncio.get_event_loop().run_in_executor(
            None, self._conn.cursor().fetchall
        )

    async def fetchmany(self, size: int = 1) -> Sequence[Sequence[Any]]:
        import asyncio

        return await asyncio.get_event_loop().run_in_executor(
            None, lambda: self._conn.cursor().fetchmany(size)
        )

    async def close(self) -> None:
        pass

    async def __aenter__(self) -> "AsyncCursor":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def copy_from(self, table: str, columns: Sequence[str], source: Any):
        import asyncio

        if self._conn.closed:
            raise errors.InterfaceError("connection is closed")
        await asyncio.get_event_loop().run_in_executor(
            None, lambda: self._conn.copy_from(table, columns, source)
        )

    async def copy_to(self, table: str, columns: Sequence[str], target: Any):
        raise errors.NotSupportedError("copy_to() not yet exposed as a pull API.")
