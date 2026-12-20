"""
PolyDB SQLAlchemy Reflection / Inspector

Implements Inspector methods for schema introspection.
"""
from sqlalchemy.engine import reflection
from sqlalchemy.engine.reflection import Inspector
from sqlalchemy import types as sqltypes
from sqlalchemy.dialects.postgresql import UUID as PGUUID, JSONB as PGJSONB
from sqlalchemy.dialects.postgresql import ARRAY as PGARRAY

from .types import PolydbUUID, PolydbJSONB, PolydbArray


@reflection.cache
def get_schema_names(self, connection, **kw):
    """Return all schema names."""
    query = """
        SELECT schema_name 
        FROM information_schema.schemata 
        WHERE schema_name NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
        ORDER BY schema_name
    """
    result = connection.execute(query)
    return [row[0] for row in result]


@reflection.cache
def get_table_names(self, connection, schema=None, **kw):
    """Return all table names in schema."""
    if schema is None:
        schema = "public"
    query = """
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = %(schema)s 
        AND table_type = 'BASE TABLE'
        ORDER BY table_name
    """
    result = connection.execute(query, {"schema": schema})
    return [row[0] for row in result]


@reflection.cache
def get_view_names(self, connection, schema=None, **kw):
    """Return all view names in schema."""
    if schema is None:
        schema = "public"
    query = """
        SELECT table_name 
        FROM information_schema.views 
        WHERE table_schema = %(schema)s
        ORDER BY table_name
    """
    result = connection.execute(query, {"schema": schema})
    return [row[0] for row in result]


@reflection.cache
def get_columns(self, connection, table_name, schema=None, **kw):
    """Return column information for a table."""
    if schema is None:
        schema = "public"
    
    query = """
        SELECT 
            column_name,
            data_type,
            character_maximum_length,
            numeric_precision,
            numeric_scale,
            is_nullable,
            column_default,
            is_identity,
            identity_generation,
            identity_start,
            identity_increment,
            identity_minimum,
            identity_maximum,
            identity_cycle,
            udt_name
        FROM information_schema.columns
        WHERE table_schema = %(schema)s
        AND table_name = %(table_name)s
        ORDER BY ordinal_position
    """
    result = connection.execute(query, {"schema": schema, "table_name": table_name})
    
    columns = []
    for row in result:
        col_name, data_type, char_max_len, num_prec, num_scale, is_nullable, \
            col_default, is_identity, id_gen, id_start, id_inc, id_min, id_max, id_cycle, udt_name = row
        
        # Map PostgreSQL type to SQLAlchemy type
        coltype = _map_pg_type_to_sqla(data_type, udt_name, char_max_len, num_prec, num_scale)
        
        # Handle identity
        identity = None
        if is_identity == "YES":
            from sqlalchemy import Identity
            identity = Identity(
                start=id_start,
                increment=id_inc,
                minvalue=id_min,
                maxvalue=id_max,
                cycle=id_cycle,
                always=(id_gen == "ALWAYS")
            )
        
        # Handle default
        default = None
        if col_default is not None:
            # Clean up default expression
            default = col_default
        
        columns.append({
            "name": col_name,
            "type": coltype,
            "nullable": is_nullable == "YES",
            "default": default,
            "identity": identity,
            "autoincrement": is_identity == "YES",
            "comment": None,  # Would need separate query for comments
        })
    
    return columns


@reflection.cache
def get_pk_constraint(self, connection, table_name, schema=None, **kw):
    """Return primary key constraint."""
    if schema is None:
        schema = "public"
    
    query = """
        SELECT kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
        WHERE tc.table_schema = %(schema)s
        AND tc.table_name = %(table_name)s
        AND tc.constraint_type = 'PRIMARY KEY'
        ORDER BY kcu.ordinal_position
    """
    result = connection.execute(query, {"schema": schema, "table_name": table_name})
    cols = [row[0] for row in result]
    
    if cols:
        # Get constraint name
        name_query = """
            SELECT tc.constraint_name
            FROM information_schema.table_constraints tc
            WHERE tc.table_schema = %(schema)s
            AND tc.table_name = %(table_name)s
            AND tc.constraint_type = 'PRIMARY KEY'
        """
        name_result = connection.execute(name_query, {"schema": schema, "table_name": table_name})
        name_row = name_result.fetchone()
        name = name_row[0] if name_row else None
        
        return {"constrained_columns": cols, "name": name}
    
    return {"constrained_columns": [], "name": None}


@reflection.cache
def get_foreign_keys(self, connection, table_name, schema=None, **kw):
    """Return foreign key constraints."""
    if schema is None:
        schema = "public"
    
    query = """
        SELECT 
            tc.constraint_name,
            kcu.column_name,
            ccu.table_schema AS referenced_schema,
            ccu.table_name AS referenced_table,
            ccu.column_name AS referenced_column,
            rc.update_rule,
            rc.delete_rule
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
        JOIN information_schema.constraint_column_usage ccu
            ON tc.constraint_name = ccu.constraint_name
            AND tc.table_schema = ccu.table_schema
        JOIN information_schema.referential_constraints rc
            ON tc.constraint_name = rc.constraint_name
            AND tc.table_schema = rc.constraint_schema
        WHERE tc.table_schema = %(schema)s
        AND tc.table_name = %(table_name)s
        AND tc.constraint_type = 'FOREIGN KEY'
        ORDER BY tc.constraint_name, kcu.ordinal_position
    """
    result = connection.execute(query, {"schema": schema, "table_name": table_name})
    
    fkeys = {}
    for row in result:
        name, col, ref_schema, ref_table, ref_col, update_rule, delete_rule = row
        if name not in fkeys:
            fkeys[name] = {
                "name": name,
                "constrained_columns": [],
                "referred_schema": ref_schema if ref_schema != schema else None,
                "referred_table": ref_table,
                "referred_columns": [],
                "options": {
                    "onupdate": update_rule.replace("_", " ").title().replace(" ", ""),
                    "ondelete": delete_rule.replace("_", " ").title().replace(" ", ""),
                }
            }
        fkeys[name]["constrained_columns"].append(col)
        fkeys[name]["referred_columns"].append(ref_col)
    
    return list(fkeys.values())


@reflection.cache
def get_indexes(self, connection, table_name, schema=None, **kw):
    """Return indexes."""
    if schema is None:
        schema = "public"
    
    query = """
        SELECT 
            i.relname AS index_name,
            a.attname AS column_name,
            ix.indisunique AS unique,
            ix.indisprimary AS primary,
            am.amname AS index_type,
            pg_get_indexdef(ix.indexrelid) AS index_def
        FROM pg_class t
        JOIN pg_namespace n ON n.oid = t.relnamespace
        JOIN pg_index ix ON ix.indrelid = t.oid
        JOIN pg_class i ON i.oid = ix.indexrelid
        JOIN pg_am am ON am.oid = i.relam
        JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(ix.indkey)
        WHERE n.nspname = %(schema)s
        AND t.relname = %(table_name)s
        AND t.relkind = 'r'
        AND NOT ix.indisprimary
        ORDER BY i.relname, a.attnum
    """
    result = connection.execute(query, {"schema": schema, "table_name": table_name})
    
    indexes = {}
    for row in result:
        idx_name, col_name, unique, primary, idx_type, idx_def = row
        if idx_name not in indexes:
            indexes[idx_name] = {
                "name": idx_name,
                "column_names": [],
                "unique": unique,
                "type": idx_type.upper() if idx_type else "BTREE",
                "dialect_options": {},
            }
        indexes[idx_name]["column_names"].append(col_name)
    
    return list(indexes.values())


@reflection.cache
def get_unique_constraints(self, connection, table_name, schema=None, **kw):
    """Return unique constraints."""
    if schema is None:
        schema = "public"
    
    query = """
        SELECT 
            tc.constraint_name,
            kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
            ON tc.constraint_name = kcu.constraint_name
            AND tc.table_schema = kcu.table_schema
        WHERE tc.table_schema = %(schema)s
        AND tc.table_name = %(table_name)s
        AND tc.constraint_type = 'UNIQUE'
        ORDER BY tc.constraint_name, kcu.ordinal_position
    """
    result = connection.execute(query, {"schema": schema, "table_name": table_name})
    
    uqs = {}
    for row in result:
        name, col = row
        if name not in uqs:
            uqs[name] = {"name": name, "column_names": []}
        uqs[name]["column_names"].append(col)
    
    return list(uqs.values())


@reflection.cache
def get_check_constraints(self, connection, table_name, schema=None, **kw):
    """Return check constraints."""
    if schema is None:
        schema = "public"
    
    query = """
        SELECT 
            tc.constraint_name,
            cc.check_clause
        FROM information_schema.table_constraints tc
        JOIN information_schema.check_constraints cc
            ON tc.constraint_name = cc.constraint_name
            AND tc.table_schema = cc.constraint_schema
        WHERE tc.table_schema = %(schema)s
        AND tc.table_name = %(table_name)s
        AND tc.constraint_type = 'CHECK'
    """
    result = connection.execute(query, {"schema": schema, "table_name": table_name})
    
    return [
        {"name": row[0], "sqltext": row[1]}
        for row in result
    ]


@reflection.cache
def get_table_comment(self, connection, table_name, schema=None, **kw):
    """Return table comment."""
    if schema is None:
        schema = "public"
    
    query = """
        SELECT obj_description(c.oid) AS comment
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = %(schema)s
        AND c.relname = %(table_name)s
    """
    result = connection.execute(query, {"schema": schema, "table_name": table_name})
    row = result.fetchone()
    return {"text": row[0]} if row and row[0] else {"text": None}


def _map_pg_type_to_sqla(data_type, udt_name, char_max_len, num_prec, num_scale):
    """Map PostgreSQL type to SQLAlchemy type."""
    
    # Handle array types
    if udt_name.startswith("_"):
        base_type = _map_pg_type_to_sqla(data_type, udt_name[1:], char_max_len, num_prec, num_scale)
        return PolydbArray(base_type)
    
    type_map = {
        "integer": sqltypes.Integer,
        "bigint": sqltypes.BigInteger,
        "smallint": sqltypes.SmallInteger,
        "numeric": lambda: sqltypes.Numeric(num_prec, num_scale) if num_prec else sqltypes.Numeric,
        "real": sqltypes.REAL,
        "double precision": sqltypes.Double,
        "character varying": lambda: sqltypes.String(char_max_len) if char_max_len else sqltypes.Text,
        "varchar": lambda: sqltypes.String(char_max_len) if char_max_len else sqltypes.Text,
        "character": lambda: sqltypes.CHAR(char_max_len) if char_max_len else sqltypes.CHAR,
        "text": sqltypes.Text,
        "boolean": sqltypes.Boolean,
        "date": sqltypes.Date,
        "timestamp with time zone": sqltypes.DateTime(timezone=True),
        "timestamp without time zone": sqltypes.DateTime(timezone=False),
        "time with time zone": sqltypes.Time(timezone=True),
        "time without time zone": sqltypes.Time(timezone=False),
        "interval": sqltypes.Interval,
        "bytea": sqltypes.LargeBinary,
        "uuid": PolydbUUID,
        "jsonb": PolydbJSONB,
        "json": PolydbJSONB,
    }
    
    pg_type = data_type.lower()
    if pg_type in type_map:
        sa_type = type_map[pg_type]
        if callable(sa_type):
            return sa_type()
        return sa_type()
    
    # Fallback
    return sqltypes.Text


# Monkey-patch the Inspector class
def patch_inspector():
    """Patch SQLAlchemy Inspector with PolyDB methods."""
    Inspector.get_schema_names = get_schema_names
    Inspector.get_table_names = get_table_names
    Inspector.get_view_names = get_view_names
    Inspector.get_columns = get_columns
    Inspector.get_pk_constraint = get_pk_constraint
    Inspector.get_foreign_keys = get_foreign_keys
    Inspector.get_indexes = get_indexes
    Inspector.get_unique_constraints = get_unique_constraints
    Inspector.get_check_constraints = get_check_constraints
    Inspector.get_table_comment = get_table_comment


# Auto-patch on import
patch_inspector()


class PolydbInspector(Inspector):
    """PolyDB-specific Inspector (alias for patched Inspector)."""
    pass


__all__ = ["PolydbInspector", "patch_inspector"]