package io.polydb.jdbc;

import org.postgresql.PGConnection;
import org.postgresql.copy.CopyIn;
import org.postgresql.copy.CopyOut;
import org.postgresql.copy.CopyOperation;
import org.postgresql.jdbc.PgConnection;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.io.*;
import java.sql.*;
import java.util.Properties;
import java.util.concurrent.Executor;

/**
 * PolyDB Connection extending PostgreSQL connection with PolyDB-specific features.
 */
public class PolyDBConnection extends PgConnection implements PGConnection {
    
    private boolean copyApiEnabled = true;
    private boolean extensionsEnabled = true;
    
    public PolyDBConnection() throws SQLException {
        super();
    }

    @Override
    public void openConnection(String url, Properties info) throws SQLException {
        // Convert polydb:// to postgresql://
        String pgUrl = convertUrl(url);
        
        // Extract PolyDB-specific properties
        if (info != null) {
            String copyApi = info.getProperty("polydb.copyApiEnabled");
            if (copyApi != null) {
                this.copyApiEnabled = Boolean.parseBoolean(copyApi);
            }
            String extensions = info.getProperty("polydb.enableExtensions");
            if (extensions != null) {
                this.extensionsEnabled = Boolean.parseBoolean(extensions);
            }
        }
        
        super.openConnection(pgUrl, info);
    }

    private String convertUrl(String url) {
        if (url.startsWith("jdbc:polydb://")) {
            return "jdbc:postgresql:" + url.substring("jdbc:polydb://".length() - 1);
        }
        return url;
    }

    /**
     * PolyDB COPY API - Copy data from a reader to a table.
     * 
     * @param sql COPY FROM statement (e.g., "COPY users (name, email) FROM STDIN")
     * @param reader the reader providing the data
     * @return number of rows copied
     * @throws SQLException if a database error occurs
     */
    public long copyIn(String sql, Reader reader) throws SQLException {
        if (!copyApiEnabled) {
            throw new PSQLException("COPY API is disabled", PSQLState.INVALID_PARAMETER_VALUE);
        }
        
        try {
            CopyOperation copy = getCopyAPI().copyIn(sql, reader);
            return copy.getHandledRowCount();
        } catch (IOException e) {
            throw new PSQLException("COPY IN failed: " + e.getMessage(), PSQLState.DATA_EXCEPTION, e);
        }
    }

    /**
     * PolyDB COPY API - Copy data from a file to a table.
     * 
     * @param sql COPY FROM statement
     * @param file the file to read from
     * @return number of rows copied
     * @throws SQLException if a database error occurs
     */
    public long copyIn(String sql, File file) throws SQLException {
        try (FileReader reader = new FileReader(file)) {
            return copyIn(sql, reader);
        } catch (IOException e) {
            throw new PSQLException("Failed to read file for COPY: " + e.getMessage(), PSQLState.DATA_EXCEPTION, e);
        }
    }

    /**
     * PolyDB COPY API - Copy data to a writer from a table.
     * 
     * @param sql COPY TO statement (e.g., "COPY users TO STDOUT")
     * @param writer the writer to receive the data
     * @return number of rows copied
     * @throws SQLException if a database error occurs
     */
    public long copyOut(String sql, Writer writer) throws SQLException {
        if (!copyApiEnabled) {
            throw new PSQLException("COPY API is disabled", PSQLState.INVALID_PARAMETER_VALUE);
        }
        
        try {
            CopyOperation copy = getCopyAPI().copyOut(sql, writer);
            return copy.getHandledRowCount();
        } catch (IOException e) {
            throw new PSQLException("COPY OUT failed: " + e.getMessage(), PSQLState.DATA_EXCEPTION, e);
        }
    }

    /**
     * PolyDB COPY API - Copy data to a file from a table.
     * 
     * @param sql COPY TO statement
     * @param file the file to write to
     * @return number of rows copied
     * @throws SQLException if a database error occurs
     */
    public long copyOut(String sql, File file) throws SQLException {
        try (FileWriter writer = new FileWriter(file)) {
            return copyOut(sql, writer);
        } catch (IOException e) {
            throw new PSQLException("Failed to write file for COPY: " + e.getMessage(), PSQLState.DATA_EXCEPTION, e);
        }
    }

    /**
     * Creates a PreparedStatement with PolyDB-specific optimizations.
     */
    @Override
    public PreparedStatement prepareStatement(String sql) throws SQLException {
        return prepareStatement(sql, ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency) throws SQLException {
        return prepareStatement(sql, resultSetType, resultSetConcurrency, ResultSet.HOLD_CURSORS_OVER_COMMIT);
    }

    @Override
    public PreparedStatement prepareStatement(String sql, int resultSetType, int resultSetConcurrency, int resultSetHoldability) throws SQLException {
        // Check if this is a PolyDB-specific query that needs special handling
        if (extensionsEnabled && isPolyDBSpecificQuery(sql)) {
            return new PolyDBPreparedStatement(this, sql, resultSetType, resultSetConcurrency, resultSetHoldability);
        }
        return super.prepareStatement(sql, resultSetType, resultSetConcurrency, resultSetHoldability);
    }

    private boolean isPolyDBSpecificQuery(String sql) {
        String trimmed = sql.trim().toUpperCase();
        return trimmed.startsWith("COPY ") || 
               trimmed.startsWith("EXPLAIN ") ||
               trimmed.contains("VECTOR_") ||
               trimmed.contains("GRAPH_");
    }

    /**
     * Returns whether the COPY API is enabled.
     */
    public boolean isCopyApiEnabled() {
        return copyApiEnabled;
    }

    /**
     * Sets whether the COPY API is enabled.
     */
    public void setCopyApiEnabled(boolean enabled) {
        this.copyApiEnabled = enabled;
    }

    /**
     * Returns whether PolyDB extensions are enabled.
     */
    public boolean isExtensionsEnabled() {
        return extensionsEnabled;
    }

    /**
     * Sets whether PolyDB extensions are enabled.
     */
    public void setExtensionsEnabled(boolean enabled) {
        this.extensionsEnabled = enabled;
    }
}