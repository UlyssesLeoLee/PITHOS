"""polydb — PolyDB Python driver (DB-API 2.0 / PEP 249).

This package is the *interface design* layer for P5.2 (Python Driver).
It is intentionally dependency-free (Python standard library only) and
contains no live PostgreSQL wire-protocol or P5.1 gateway integration.
Runtime behaviour that requires a running PolyDB PG wire gateway
(P5.1, ULYS-351) is clearly marked and raises ``NotImplementedError``
so that no integration is ever faked.

Public API (PEP 249):
    connect(...)          -> Connection        (blocking)
    connect_async(...)    -> AsyncConnection   (asyncio)
    create_pool(...)      -> Pool              (asyncio connection pool)
    apilevel              = "2.0"
    threadsafety          = 1
    paramstyle            = "pyformat"
"""

from . import errors
from .connection import Connection, AsyncConnection
from .cursor import Cursor, AsyncCursor
from .pool import Pool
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
    reachable. Until P5.1 is merged and available, this raises
    ``NotImplementedError`` so the missing dependency is explicit.
    """
    raise NotImplementedError(
        "polydb.connect() requires the P5.1 PG wire protocol gateway "
        "(ULYS-351) to be deployed and reachable. Not implemented yet — "
        "see P5.1 acceptance criteria (psql/py-format connectivity)."
    )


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

    Same dependency caveat as :func:`connect`.
    """
    raise NotImplementedError(
        "polydb.connect_async() requires the P5.1 PG wire protocol gateway "
        "(ULYS-351) to be deployed and reachable. Not implemented yet."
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

    Same dependency caveat as :func:`connect`.
    """
    raise NotImplementedError(
        "polydb.create_pool() requires the P5.1 PG wire protocol gateway "
        "(ULYS-351) to be deployed and reachable. Not implemented yet."
    )
