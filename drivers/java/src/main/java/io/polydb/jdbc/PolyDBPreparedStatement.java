package io.polydb.jdbc;

import org.postgresql.jdbc.PgPreparedStatement;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.sql.*;
import java.util.ArrayList;
import java.util.List;

/**
 * PolyDB PreparedStatement with extended functionality.
 */
public class PolyDBPreparedStatement extends PgPreparedStatement {
    
    private final PolyDBConnection polydbConnection;
    private final List<ParameterBinding> parameterBindings = new ArrayList<>();
    
    public PolyDBPreparedStatement(PolyDBConnection connection, String sql, 
                                   int resultSetType, int resultSetConcurrency, int resultSetHoldability) 
            throws SQLException {
        super(connection, sql, resultSetType, resultSetConcurrency, resultSetHoldability);
        this.polydbConnection = connection;
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        super.setObject(parameterIndex, x);
        recordBinding(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        super.setObject(parameterIndex, x, targetSqlType);
        recordBinding(parameterIndex, x);
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        super.setObject(parameterIndex, x, targetSqlType, scaleOrLength);
        recordBinding(parameterIndex, x);
    }

    private void recordBinding(int parameterIndex, Object value) {
        // Ensure list is large enough
        while (parameterBindings.size() < parameterIndex) {
            parameterBindings.add(null);
        }
        parameterBindings.set(parameterIndex - 1, new ParameterBinding(parameterIndex, value));
    }

    /**
     * Gets the parameter bindings for debugging/inspection.
     */
    public List<ParameterBinding> getParameterBindings() {
        return new ArrayList<>(parameterBindings);
    }

    /**
     * Executes a COPY FROM statement with the current parameter bindings.
     * This is a PolyDB-specific extension.
     */
    public long executeCopyIn(Reader reader) throws SQLException {
        if (!polydbConnection.isCopyApiEnabled()) {
            throw new PSQLException("COPY API is disabled", PSQLState.INVALID_PARAMETER_VALUE);
        }
        
        String sql = getOriginalSql();
        if (!sql.trim().toUpperCase().startsWith("COPY ") || !sql.toUpperCase().contains("FROM STDIN")) {
            throw new PSQLException("Not a COPY FROM STDIN statement", PSQLState.INVALID_PARAMETER_VALUE);
        }
        
        return polydbConnection.copyIn(sql, reader);
    }

    /**
     * Executes a COPY TO statement with the current parameter bindings.
     * This is a PolyDB-specific extension.
     */
    public long executeCopyOut(Writer writer) throws SQLException {
        if (!polydbConnection.isCopyApiEnabled()) {
            throw new PSQLException("COPY API is disabled", PSQLState.INVALID_PARAMETER_VALUE);
        }
        
        String sql = getOriginalSql();
        if (!sql.trim().toUpperCase().startsWith("COPY ") || !sql.toUpperCase().contains("TO STDOUT")) {
            throw new PSQLException("Not a COPY TO STDOUT statement", PSQLState.INVALID_PARAMETER_VALUE);
        }
        
        return polydbConnection.copyOut(sql, writer);
    }

    /**
     * Simple container for parameter binding information.
     */
    public static class ParameterBinding {
        public final int index;
        public final Object value;
        
        public ParameterBinding(int index, Object value) {
            this.index = index;
            this.value = value;
        }
    }
}