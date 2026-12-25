package io.polydb.jdbc;

import org.postgresql.ds.PGSimpleDataSource;
import org.postgresql.ds.PGPoolingDataSource;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.Properties;

/**
 * PolyDB DataSource implementations.
 * Provides both simple and pooling DataSource options.
 */
public class PolyDBDataSource extends PGSimpleDataSource {
    
    private static final long serialVersionUID = 1L;
    
    private boolean copyApiEnabled = true;
    private boolean extensionsEnabled = true;
    
    public PolyDBDataSource() {
        super();
        setDriverClassName("io.polydb.jdbc.PolyDBDriver");
    }

    @Override
    public void setUrl(String url) {
        // Convert polydb:// to postgresql:// for the parent
        if (url != null && url.startsWith("jdbc:polydb://")) {
            String pgUrl = "jdbc:postgresql:" + url.substring("jdbc:polydb://".length() - 1);
            super.setUrl(pgUrl);
        } else {
            super.setUrl(url);
        }
    }

    @Override
    public java.sql.Connection getConnection() throws SQLException {
        java.sql.Connection conn = super.getConnection();
        if (conn instanceof PolyDBConnection) {
            ((PolyDBConnection) conn).setCopyApiEnabled(copyApiEnabled);
            ((PolyDBConnection) conn).setExtensionsEnabled(extensionsEnabled);
        }
        return conn;
    }

    @Override
    public java.sql.Connection getConnection(String username, String password) throws SQLException {
        java.sql.Connection conn = super.getConnection(username, password);
        if (conn instanceof PolyDBConnection) {
            ((PolyDBConnection) conn).setCopyApiEnabled(copyApiEnabled);
            ((PolyDBConnection) conn).setExtensionsEnabled(extensionsEnabled);
        }
        return conn;
    }

    public boolean isCopyApiEnabled() {
        return copyApiEnabled;
    }

    public void setCopyApiEnabled(boolean copyApiEnabled) {
        this.copyApiEnabled = copyApiEnabled;
    }

    public boolean isExtensionsEnabled() {
        return extensionsEnabled;
    }

    public void setExtensionsEnabled(boolean extensionsEnabled) {
        this.extensionsEnabled = extensionsEnabled;
    }
}

/**
 * PolyDB Pooling DataSource using HikariCP.
 */
class PolyDBPoolingDataSource extends PGPoolingDataSource {
    
    private static final long serialVersionUID = 1L;
    
    private boolean copyApiEnabled = true;
    private boolean extensionsEnabled = true;
    
    public PolyDBPoolingDataSource() {
        super();
        setDriverClassName("io.polydb.jdbc.PolyDBDriver");
        setMaxConnections(100);
        setInitialConnections(10);
    }

    @Override
    public void setUrl(String url) {
        if (url != null && url.startsWith("jdbc:polydb://")) {
            String pgUrl = "jdbc:postgresql:" + url.substring("jdbc:polydb://".length() - 1);
            super.setUrl(pgUrl);
        } else {
            super.setUrl(url);
        }
    }

    public boolean isCopyApiEnabled() {
        return copyApiEnabled;
    }

    public void setCopyApiEnabled(boolean copyApiEnabled) {
        this.copyApiEnabled = copyApiEnabled;
    }

    public boolean isExtensionsEnabled() {
        return extensionsEnabled;
    }

    public void setExtensionsEnabled(boolean extensionsEnabled) {
        this.extensionsEnabled = extensionsEnabled;
    }
}

/**
 * Factory for creating PolyDB DataSources.
 */
public final class PolyDBDataSourceFactory {
    
    private PolyDBDataSourceFactory() {}
    
    /**
     * Creates a simple (non-pooling) DataSource.
     */
    public static DataSource createSimpleDataSource(String url, String username, String password) {
        PolyDBDataSource ds = new PolyDBDataSource();
        ds.setUrl(url);
        ds.setUser(username);
        ds.setPassword(password);
        return ds;
    }
    
    /**
     * Creates a pooling DataSource using HikariCP.
     */
    public static DataSource createPoolingDataSource(String url, String username, String password) {
        return PolyDBDriver.createDataSource(url, username, password);
    }
    
    /**
     * Creates a DataSource from properties.
     */
    public static DataSource createDataSource(Properties props) {
        String url = props.getProperty("url");
        String username = props.getProperty("user");
        String password = props.getProperty("password");
        boolean pooling = Boolean.parseBoolean(props.getProperty("pooling", "true"));
        
        if (pooling) {
            return createPoolingDataSource(url, username, password);
        } else {
            return createSimpleDataSource(url, username, password);
        }
    }
}