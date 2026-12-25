"""
PolyDB SQLAlchemy Dialect Implementation

Custom Dialect class for PolyDB PostgreSQL-compatible database.
"""
from sqlalchemy.dialects.postgresql import PGDialect
from sqlalchemy.engine import URL
from sqlalchemy import types as sqltypes
from sqlalchemy.sql import compiler
from sqlalchemy.engine.default import DefaultDialect

from .types import (
    POLYDB_TYPE_MAPPING,
    PolydbUUID,
    PolydbJSONB,
    PolydbArray,
)
from .execution_context import PolydbExecutionContext
from .ddl import PolydbDDLCompiler
from .reflection import PolydbInspector


class PolydbDialect(PGDialect):
    """
    SQLAlchemy dialect for PolyDB.
    
    Inherits from PostgreSQL dialect since PolyDB implements
    PostgreSQL wire protocol v3.
    """
    
    name = "polydb"
    driver = "polydb"
    
    # Connection & Transaction
    supports_sequences = True
    sequences_optional = False
    supports_identity_columns = True
    supports_native_enum = False
    supports_native_boolean = True
    supports_sane_multi_rowcount = True
    supports_sane_rowcount_returning = True
    
    # DDL
    supports_comments = True
    supports_default_values = True
    supports_empty_insert = True
    
    # Execution
    execution_context_cls = PolydbExecutionContext
    ddl_compiler_cls = PolydbDDLCompiler
    
    # Type mapping
    colspecs = {
        sqltypes.UUID: PolydbUUID,
        sqltypes.JSON: PolydbJSONB,
        sqltypes.ARRAY: PolydbArray,
    }
    
    # Default isolation level
    default_isolation_level = "READ COMMITTED"
    
    @classmethod
    def import_dbapi(cls):
        """Import the DBAPI module (polydb-client)."""
        return __import__("polydb.client")
    
    def create_connect_args(self, url: URL):
        """Create connection arguments from SQLAlchemy URL."""
        # Translate SQLAlchemy URL to polydb-client connection parameters
        # polydb://user:pass@host:port/dbname?param=value
        opts = url.translate_connect_args(username="user", password="password")
        
        # Handle query parameters
        query = url.query or {}
        connect_args = {
            "host": opts.get("host", "localhost"),
            "port": int(opts.get("port", 5432)),
            "user": opts.get("user", "postgres"),
            "password": opts.get("password", ""),
            "database": opts.get("database", "postgres"),
            "ssl": query.get("ssl", "prefer"),
        }
        
        # Remove None values
        connect_args = {k: v for k, v in connect_args.items() if v is not None}
        
        return ([], connect_args)
    
    def get_isolation_level_values(self, dbapi_connection):
        """Return supported isolation levels."""
        return [
            "READ UNCOMMITTED",
            "READ COMMITTED", 
            "REPEATABLE READ",
            "SERIALIZABLE",
        ]
    
    def set_isolation_level(self, dbapi_connection, level):
        """Set transaction isolation level."""
        # Map to polydb-client isolation level setting
        cursor = dbapi_connection.cursor()
        cursor.execute(f"SET TRANSACTION ISOLATION LEVEL {level}")
        cursor.close()
    
    def do_rollback(self, dbapi_connection):
        """Rollback transaction."""
        dbapi_connection.rollback()
    
    def do_commit(self, dbapi_connection):
        """Commit transaction."""
        dbapi_connection.commit()
    
    def get_schema_names(self, connection, **kw):
        """Return list of schema names."""
        # Delegate to inspector
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_schema_names()
    
    def get_table_names(self, connection, schema=None, **kw):
        """Return list of table names."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_table_names(schema=schema)
    
    def get_view_names(self, connection, schema=None, **kw):
        """Return list of view names."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_view_names(schema=schema)
    
    def get_columns(self, connection, table_name, schema=None, **kw):
        """Return column information."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_columns(table_name, schema=schema)
    
    def get_primary_keys(self, connection, table_name, schema=None, **kw):
        """Return primary key columns."""
        inspector = PolydbInspector.from_engine(connection.engine)
        pk = inspector.get_pk_constraint(table_name, schema=schema)
        return pk.get("constrained_columns", [])
    
    def get_foreign_keys(self, connection, table_name, schema=None, **kw):
        """Return foreign key information."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_foreign_keys(table_name, schema=schema)
    
    def get_indexes(self, connection, table_name, schema=None, **kw):
        """Return index information."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_indexes(table_name, schema=schema)
    
    def get_unique_constraints(self, connection, table_name, schema=None, **kw):
        """Return unique constraints."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_unique_constraints(table_name, schema=schema)
    
    def get_check_constraints(self, connection, table_name, schema=None, **kw):
        """Return check constraints."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_check_constraints(table_name, schema=schema)
    
    def get_table_comment(self, connection, table_name, schema=None, **kw):
        """Return table comment."""
        inspector = PolydbInspector.from_engine(connection.engine)
        return inspector.get_table_comment(table_name, schema=schema)
    
    def _get_server_version_info(self, connection):
        """Get server version for dialect feature detection."""
        # PolyDB version - parse from server version string
        # For now, return a version compatible with PostgreSQL 15
        return (15, 0)
    
    def _detect_casing(self, connection):
        """Detect identifier casing behavior."""
        # PostgreSQL defaults to lowercase
        return True  # requires_lower = True
    
    def initialize(self, connection):
        """Initialize dialect for a connection."""
        super().initialize(connection)
        # Set up any PolyDB-specific session parameters
        connection.execute("SET timezone = 'UTC'")
    
    def on_connect(self):
        """Return a callable that runs on each new connection."""
        def connect(conn):
            # Configure connection for PolyDB
            conn.autocommit = False
        return connect


# Export for entry point registration
__all__ = ["PolydbDialect"]