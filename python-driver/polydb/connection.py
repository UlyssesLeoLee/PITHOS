"""DB-API 2.0 Connection and AsyncConnection backed by the wire-protocol client.

The blocking :class:`Connection` wraps :class:`polydb.client.ClientConnection`
and speaks real PostgreSQL wire protocol v3 to a P5.1 gateway. Until the P5.1
gateway (ULYS-351) is deployed and reachable, :func:`polydb.connect` raises
:class:`errors.OperationalError` with a clear message — no integration is
faked, and no stub silently swallows the missing dependency.
"""

from __future__ import annotations

from typing import Any, Dict, Optional, Sequence

from . import errors
from .client import ClientConnection
from .cursor import Cursor, AsyncCursor


class Connection:
    """Blocking DB-API 2.0 Connection over the PG wire protocol.

    Obtained via :func:`polydb.connect`. Requires a running P5.1 gateway.
    """

    def __init__(
        self,
        *,
        host: str,
        port: int,
        user: Optional[str],
        password: Optional[str],
        database: Optional[str],
        sslmode: str,
        connect_timeout: float,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.sslmode = sslmode
        self.connect_timeout = connect_timeout
        self._client: Optional[ClientConnection] = None
        self._closed = False
        self._autocommit = False

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    def _ensure_connected(self) -> ClientConnection:
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        if self._client is None:
            self._client = ClientConnection(
                host=self.host,
                port=self.port,
                user=self.user,
                password=self.password,
                database=self.database,
                sslmode=self.sslmode,
                connect_timeout=self.connect_timeout,
            )
            try:
                self._client.connect()
            except Exception:
                self._client = None
                raise
        return self._client

    @property
    def closed(self) -> bool:
        return self._closed or (self._client is not None and self._client.closed)

    @property
    def ssl(self) -> bool:
        return bool(self._client) and self._client.ssl

    @property
    def autocommit(self) -> bool:
        return self._autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._autocommit = bool(value)

    @property
    def params(self) -> Dict[str, str]:
        if self._client is None:
            return {}
        return self._client.params

    def cursor(self) -> Cursor:
        """Return a new :class:`Cursor` using this connection.

        No network I/O happens here; the connection is established on
        first :meth:`Cursor.execute`. Raises :class:`InterfaceError` if
        the connection is closed.
        """
        if self._closed:
            raise errors.InterfaceError("connection is closed")
        return Cursor(self)

    def connect(self) -> None:
        """Establish the underlying connection now (eagerly).

        Raises :class:`OperationalError` if the P5.1 gateway is
        unreachable. Called implicitly by :meth:`Cursor.execute` and by
        :class:`Pool`.
        """
        self._ensure_connected()

    def commit(self) -> None:
        """Commit the current transaction (no-op outside a txn block)."""
        client = self._ensure_connected()
        try:
            client.execute_simple("COMMIT")
        except errors.OperationalError:
            # No transaction to commit — not an error in autocommit mode.
            if not self._autocommit:
                raise

    def rollback(self) -> None:
        """Roll back the current transaction."""
        client = self._ensure_connected()
        try:
            client.execute_simple("ROLLBACK")
        except errors.OperationalError:
            if not self._autocommit:
                raise

    def close(self) -> None:
        """Close the connection (idempotent)."""
        if self._client is not None:
            try:
                self._client.close()
            except errors.OperationalError:
                pass
            self._client = None
        self._closed = True

    # ------------------------------------------------------------------
    # DB-API 2.0 cursor shortcuts
    # ------------------------------------------------------------------

    def execute(
        self, operation: str, parameters: Optional[Sequence[Any]] = None
    ) -> Cursor:
        cur = self.cursor()
        cur.execute(operation, parameters)
        return cur

    def copy_from(
        self,
        table: str,
        columns: Sequence[str],
        source: Any,
    ):
        """Bulk-load rows into ``table`` via COPY FROM stdin.

        ``source`` is an iterable of iterables (rows). Requires P5.1 COPY
        protocol support.
        """
        client = self._ensure_connected()
        cols = ", ".join(columns)
        sql = f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT text)"
        rows = [[str(v) for v in row] for row in source]
        client.copy_in(sql, rows)

    def copy_to(self, table: str, columns: Sequence[str], target: Any):
        """Bulk-export rows from ``table`` via COPY TO stdout.

        Not yet implemented as a pull API (COPY OUT response path is parsed
        but not exposed for streaming to a target). Raises ``NotSupportedError``.
        """
        raise errors.NotSupportedError(
            "copy_to() is parsed on the wire but not yet exposed as a "
            "pull API. Use copy_from() for bulk load."
        )

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()


class AsyncConnection:
    """Async (asyncpg-style) Connection.

    Wraps the same blocking :class:`ClientConnection` but exposes an async
    interface. Each I/O method runs the synchronous client in an executor so
    the event loop is not blocked. Requires P5.1 gateway.
    """

    def __init__(
        self,
        *,
        host: str,
        port: int,
        user: Optional[str],
        password: Optional[str],
        database: Optional[str],
        sslmode: str,
        connect_timeout: float,
    ):
        self._conn = Connection(
            host=host,
            port=port,
            user=user,
            password=password,
            database=database,
            sslmode=sslmode,
            connect_timeout=connect_timeout,
        )

    @property
    def closed(self) -> bool:
        return self._conn.closed

    @property
    def autocommit(self) -> bool:
        return self._conn.autocommit

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        self._conn.autocommit = bool(value)

    async def cursor(self) -> AsyncCursor:
        if self._conn.closed:
            raise errors.InterfaceError("connection is closed")
        return AsyncCursor(self._conn)

    async def commit(self) -> None:
        import asyncio

        await asyncio.get_event_loop().run_in_executor(None, self._conn.commit)

    async def rollback(self) -> None:
        import asyncio

        await asyncio.get_event_loop().run_in_executor(None, self._conn.rollback)

    async def close(self) -> None:
        import asyncio

        await asyncio.get_event_loop().run_in_executor(None, self._conn.close)

    @classmethod
    def _wrap(cls, conn: Connection) -> "AsyncConnection":
        """Wrap an existing sync Connection in an async interface."""
        obj = cls.__new__(cls)
        obj._conn = conn
        return obj

    async def __aenter__(self) -> "AsyncConnection":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def execute(
        self, operation: str, parameters: Optional[Sequence[Any]] = None
    ) -> AsyncCursor:
        import asyncio

        cur = await self.cursor()
        await cur.execute(operation, parameters)
        return cur

    async def copy_from(self, table: str, columns: Sequence[str], source: Any):
        import asyncio

        if self._conn.closed:
            raise errors.InterfaceError("connection is closed")
        await asyncio.get_event_loop().run_in_executor(
            None, lambda: self._conn.copy_from(table, columns, source)
        )

    async def copy_to(self, table: str, columns: Sequence[str], target: Any):
        raise errors.NotSupportedError("copy_to() not yet exposed as a pull API.")
