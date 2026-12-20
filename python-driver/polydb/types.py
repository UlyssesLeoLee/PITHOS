"""PostgreSQL <-> Python type mapping.

Maps PostgreSQL OIDs to Python types and vice-versa. This is a pure
offline contract: it depends only on the stdlib and does not require a
running gateway. The mapping follows the PostgreSQL wire protocol type
registry and is the same surface SQLAlchemy / ORM dialects will rely on.

Known limitation: this is the *design* map. Actual OIDs returned by a
particular PolyDB deployment must be confirmed against the P5.1 gateway
once it is available.
"""

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Dict, Optional
import json
import uuid

# PostgreSQL OIDs (subset relevant to the driver design). Source:
# https://www.postgresql.org/docs/current/datatype-oid.html
OID_BOOL = 16
OID_BYTEA = 17
OID_INT8 = 20
OID_INT2 = 21
OID_INT4 = 23
OID_TEXT = 25
OID_OID = 26
OID_FLOAT4 = 700
OID_FLOAT8 = 701
OID_NUMERIC = 1700
OID_DATE = 1082
OID_TIME = 1083
OID_TIMESTAMP = 1114
OID_TIMESTAMPTZ = 1184
OID_INTERVAL = 1186
OID_CHAR = 1842
OID_VARCHAR = 1043
OID_UUID = 2950
OID_JSON = 114
OID_JSONB = 3802
OID_NAME = 19

# Arrays (simplified; real OIDs vary per element type)
OID_INT4_ARRAY = 1007
OID_TEXT_ARRAY = 1009

# Mapping: PostgreSQL OID -> (python_type, converter_fn)
_PG_TO_PYTHON: Dict[int, tuple] = {
    OID_BOOL: (bool, bool),
    OID_INT2: (int, int),
    OID_INT4: (int, int),
    OID_INT8: (int, int),
    OID_FLOAT4: (float, float),
    OID_FLOAT8: (float, float),
    OID_NUMERIC: (Decimal, Decimal),
    OID_TEXT: (str, str),
    OID_VARCHAR: (str, str),
    OID_CHAR: (str, str),
    OID_NAME: (str, str),
    OID_OID: (int, int),
    OID_DATE: (date, lambda v: date.fromisoformat(v) if isinstance(v, str) else v),
    OID_TIME: (time, lambda v: time.fromisoformat(v) if isinstance(v, str) else v),
    OID_TIMESTAMP: (
        datetime,
        lambda v: datetime.fromisoformat(v) if isinstance(v, str) else v,
    ),
    OID_TIMESTAMPTZ: (
        datetime,
        lambda v: datetime.fromisoformat(v) if isinstance(v, str) else v,
    ),
    OID_INTERVAL: (timedelta, lambda v: v),
    OID_BYTEA: (bytes, lambda v: v if isinstance(v, (bytes, bytearray)) else bytes(v)),
    OID_UUID: (uuid.UUID, lambda v: uuid.UUID(str(v)) if not isinstance(v, uuid.UUID) else v),
    OID_JSON: (Any, lambda v: json.loads(v) if isinstance(v, str) else v),
    OID_JSONB: (Any, lambda v: json.loads(v) if isinstance(v, str) else v),
}

# Mapping: Python type -> PostgreSQL OID (for parameter binding)
_PYTHON_TO_PG: Dict[type, int] = {
    bool: OID_BOOL,
    int: OID_INT8,
    float: OID_FLOAT8,
    Decimal: OID_NUMERIC,
    str: OID_TEXT,
    bytes: OID_BYTEA,
    bytearray: OID_BYTEA,
    date: OID_DATE,
    time: OID_TIME,
    datetime: OID_TIMESTAMPTZ,
    timedelta: OID_INTERVAL,
    uuid.UUID: OID_UUID,
    dict: OID_JSONB,
    list: OID_JSONB,
}


def pg_type_to_python(oid: int) -> Optional[type]:
    """Return the Python type for a PostgreSQL OID, or ``None`` if unknown."""
    entry = _PG_TO_PYTHON.get(oid)
    return entry[0] if entry else None


def pg_convert(oid: int, value: Any) -> Any:
    """Convert a PostgreSQL wire value (str/bytes) to a Python object."""
    entry = _PG_TO_PYTHON.get(oid)
    if entry is None:
        return value
    _, converter = entry
    try:
        return converter(value)
    except Exception:
        return value


def python_to_pg_type(py_type: type) -> Optional[int]:
    """Return the PostgreSQL OID for a Python type, or ``None`` if unknown."""
    return _PYTHON_TO_PG.get(py_type)
