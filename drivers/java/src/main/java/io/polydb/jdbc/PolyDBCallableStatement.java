package io.polydb.jdbc;

import org.postgresql.jdbc.PgCallableStatement;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.sql.*;

/**
 * PolyDB CallableStatement for stored procedure support.
 */
public class PolyDBCallableStatement extends PgCallableStatement {
    
    public PolyDBCallableStatement(PolyDBConnection connection, String sql,
                                   int resultSetType, int resultSetConcurrency, int resultSetHoldability) 
            throws SQLException {
        super(connection, sql, resultSetType, resultSetConcurrency, resultSetHoldability);
    }

    @Override
    public boolean execute() throws SQLException {
        // Add PolyDB-specific pre-execution logic if needed
        return super.execute();
    }

    /**
     * Registers an OUT parameter with PolyDB-specific type handling.
     * 
     * @param parameterIndex the parameter index
     * @param sqlType the SQL type
     * @param typeName the PolyDB-specific type name (e.g., "vector", "graph")
     * @throws SQLException if a database error occurs
     */
    public void registerOutParameter(int parameterIndex, int sqlType, String typeName) throws SQLException {
        // Handle PolyDB-specific types
        if (isPolyDBType(typeName)) {
            // For PolyDB types, register as OTHER and handle conversion manually
            super.registerOutParameter(parameterIndex, Types.OTHER);
        } else {
            super.registerOutParameter(parameterIndex, sqlType, typeName);
        }
    }

    private boolean isPolyDBType(String typeName) {
        if (typeName == null) return false;
        String upper = typeName.toUpperCase();
        return upper.equals("VECTOR") || upper.equals("GRAPH") || 
               upper.startsWith("VECTOR(") || upper.startsWith("GRAPH(");
    }

    /**
     * Gets a PolyDB-specific object value.
     * 
     * @param parameterIndex the parameter index
     * @return the value as an Object
     * @throws SQLException if a database error occurs
     */
    public Object getPolyDBObject(int parameterIndex) throws SQLException {
        return getObject(parameterIndex);
    }
}