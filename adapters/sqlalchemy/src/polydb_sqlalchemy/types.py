"""
PolyDB SQLAlchemy Type Mappings

Maps SQLAlchemy types to PolyDB/PostgreSQL wire protocol types.
"""
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects.postgresql import UUID as PGUUID, JSONB as PGJSONB, ARRAY as PGARRAY
from sqlalchemy.dialects.postgresql import TIMESTAMP as PGTIMESTAMP
from sqlalchemy.dialects.postgresql import TIME as PGTIME
from sqlalchemy.dialects.postgresql import INTERVAL as PGINTERVAL


class PolydbUUID(PGUUID):
    """PolyDB UUID type - uses gen_random_uuid() by default."""
    
    def __init__(self, as_uuid=True, native_uuid=True):
        super().__init__(as_uuid=as_uuid)
        self.native_uuid = native_uuid


class PolydbJSONB(PGJSONB):
    """PolyDB JSONB type."""
    pass


class PolydbArray(PGARRAY):
    """PolyDB Array type."""
    
    def __init__(self, item_type, dimensions=None, zero_indexes=True):
        super().__init__(item_type, dimensions=dimensions, zero_indexes=zero_indexes)


# Type mapping from SQLAlchemy generic types to PolyDB-specific types
POLYDB_TYPE_MAPPING = {
    # Numeric
    sqltypes.Integer: "INTEGER",
    sqltypes.BigInteger: "BIGINT",
    sqltypes.SmallInteger: "SMALLINT",
    sqltypes.Numeric: "NUMERIC",
    sqltypes.Float: "REAL",
    sqltypes.Double: "DOUBLE PRECISION",
    sqltypes.REAL: "REAL",
    
    # String
    sqltypes.String: "VARCHAR",
    sqltypes.Text: "TEXT",
    sqltypes.Unicode: "VARCHAR",
    sqltypes.UnicodeText: "TEXT",
    sqltypes.CHAR: "CHAR",
    sqltypes.NCHAR: "CHAR",
    
    # Boolean
    sqltypes.Boolean: "BOOLEAN",
    
    # Date/Time
    sqltypes.Date: "DATE",
    sqltypes.DateTime: "TIMESTAMPTZ",  # Default to timezone-aware
    sqltypes.Time: "TIMETZ",
    sqltypes.Interval: "INTERVAL",
    
    # Binary
    sqltypes.LargeBinary: "BYTEA",
    sqltypes.Binary: "BYTEA",
    sqltypes.VarBinary: "BYTEA",
    
    # UUID
    sqltypes.UUID: "UUID",
    
    # JSON
    sqltypes.JSON: "JSONB",
    
    # Enum (emulated via VARCHAR + CHECK)
    sqltypes.Enum: "VARCHAR",
}


def get_polydb_type(sqlalchemy_type):
    """Get PolyDB type name for a SQLAlchemy type."""
    for sa_type, pg_type in POLYDB_TYPE_MAPPING.items():
        if isinstance(sqlalchemy_type, sa_type):
            return pg_type
    return "TEXT"  # fallback


def compile_type(dialect, type_):
    """Compile a SQLAlchemy type to PolyDB DDL type."""
    if isinstance(type_, sqltypes.String) and type_.length:
        return f"VARCHAR({type_.length})"
    elif isinstance(type_, sqltypes.Unicode) and type_.length:
        return f"VARCHAR({type_.length})"
    elif isinstance(type_, sqltypes.Numeric) and type_.precision and type_.scale:
        return f"NUMERIC({type_.precision}, {type_.scale})"
    elif isinstance(type_, sqltypes.Numeric) and type_.precision:
        return f"NUMERIC({type_.precision})"
    elif isinstance(type_, PolydbArray):
        item_type = compile_type(dialect, type_.item_type)
        dims = "[]" * (type_.dimensions or 1)
        return f"{item_type}{dims}"
    else:
        return get_polydb_type(type_)


__all__ = [
    "PolydbUUID",
    "PolydbJSONB", 
    "PolydbArray",
    "POLYDB_TYPE_MAPPING",
    "get_polydb_type",
    "compile_type",
]