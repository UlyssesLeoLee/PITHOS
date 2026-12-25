"""polydb — PolyDB Python driver (DB-API 2.0 / PEP 249).

Pure standard-library implementation of a DB-API 2.0 compliant Python driver
with async support (asyncpg-style), connection pooling, and COPY support.

The driver speaks PostgreSQL wire protocol v3 directly to a P5.1 gateway
(ULYS-351). Until the gateway is deployed and reachable, :func:`connect`,
:func:`connect_async`, and :func:`create_pool` raise
:class:`OperationalError` with a clear message — no integration is faked.

Public API (PEP 249):
    connect(...)          -> Connection        (blocking)
    connect_async(...)    -> AsyncConnection   (asyncio)
    create_pool(...)      -> Pool              (asyncio connection pool)
    apilevel              = "2.0"
    threadsafety          = 1
    paramstyle            = "pyformat"
"""

from . import errors
from .connection import AsyncConnection, Connection
from .cursor import AsyncCursor, Cursor
from .pool import Pool
from .protocol import (
    FMT_BINARY,
    FMT_TEXT,
    RowDescription,
    bind_message,
    close_message,
    copy_done_message,
    copy_fail_message,
    copy_data_message,
    describe_message,
    execute_message,
    md5_password,
    parse_message,
    password_message,
    query_message,
    read_message,
    scram_client_final_message,
    scram_client_first_message,
    ssl_request,
    startup_message,
    sync_message,
    terminate_message,
)
from .types import pg_type_to_python, python_to_pg_type

# PEP 249 module-level attributes
apilevel = "2.0"
threadsafety = 1  # Threads may share the module, not connections
paramstyle = "pyformat"  # Python extended format codes, e.g. "...WHERE name=%s"

# Re-export the DB-API 2.0 exception hierarchy.
Warning = errors.Warning
Error = errors.Error
InterfaceError = errors.InterfaceError
DatabaseError = errors.DatabaseError
DataError = errors.DataError
OperationalError = errors.OperationalError
IntegrityError = errors.IntegrityError
InternalError = errors.InternalError
ProgrammingError = errors.ProgrammingError
NotSupportedError = errors.NotSupportedError

__all__ = [
    "apilevel",
    "threadsafety",
    "paramstyle",
    "connect",
    "connect_async",
    "create_pool",
    "Connection",
    "AsyncConnection",
    "Cursor",
    "AsyncCursor",
    "Pool",
    "Warning",
    "Error",
    "InterfaceError",
    "DatabaseError",
    "DataError",
    "OperationalError",
    "IntegrityError",
    "InternalError",
    "ProgrammingError",
    "NotSupportedError",
    "pg_type_to_python",
    "python_to_pg_type",
    # Wire protocol (advanced / testing use)
    "FMT_TEXT",
    "FMT_BINARY",
    "ssl_request",
    "startup_message",
    "password_message",
    "query_message",
    "parse_message",
    "bind_message",
    "describe_message",
    "execute_message",
    "sync_message",
    "close_message",
    "copy_data_message",
    "copy_done_message",
    "copy_fail_message",
    "terminate_message",
    "read_message",
    "scram_client_first_message",
    "scram_client_final_message",
    "md5_password",
    "RowDescription",
]


def connect(
    host="localhost",
    port=5432,
    user=None,
    password=None,
    database=None,
    sslmode="prefer",
    connect_timeout=30,
    **kwargs,
):
    """Open a blocking DB-API 2.0 Connection to PolyDB.

    Requires P5.1 (PostgreSQL Wire Protocol Gateway) to be running and
    reachable at ``host:port``. If the gateway is unavailable, raises
    :class:`OperationalError` — never faked.
    """
    conn = Connection(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        sslmode=sslmode,
        connect_timeout=float(connect_timeout),
    )
    # Force connection now so failures surface immediately.
    conn._ensure_connected()
    return conn


def connect_async(
    host="localhost",
    port=5432,
    user=None,
    password=None,
    database=None,
    sslmode="prefer",
    connect_timeout=30,
    **kwargs,
):
    """Open an async (asyncpg-style) Connection to PolyDB.

    Same dependency caveat as :func:`connect`. The underlying connection is
    established lazily on first operation.
    """
    return AsyncConnection(
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        sslmode=sslmode,
        connect_timeout=float(connect_timeout),
    )


def create_pool(
    min_size=1,
    max_size=10,
    host="localhost",
    port=5432,
    user=None,
    password=None,
    database=None,
    sslmode="prefer",
    **kwargs,
):
    """Create an asyncio-compatible connection pool.

    Same dependency caveat as :func:`connect`. Connections are created
    lazily on :meth:`Pool.acquire`.
    """
    return Pool(
        min_size=min_size,
        max_size=max_size,
        host=host,
        port=port,
        user=user,
        password=password,
        database=database,
        sslmode=sslmode,
        **kwargs,
    )
