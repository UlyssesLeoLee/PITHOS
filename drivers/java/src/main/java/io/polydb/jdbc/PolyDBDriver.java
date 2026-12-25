package io.polydb.jdbc;

import java.sql.*;
import java.util.Properties;
import java.util.logging.Logger;

/**
 * PolyDB JDBC Driver.
 * 
 * This driver implements the JDBC 4.2+ specification and is compatible with
 * PostgreSQL wire protocol. It extends the PostgreSQL JDBC driver to provide
 * PolyDB-specific functionality.
 * 
 * Usage:
 * <pre>
 * Class.forName("io.polydb.jdbc.PolyDBDriver");
 * Connection conn = DriverManager.getConnection(
 *     "jdbc:polydb://localhost:5432/polydb", "user", "password");
 * </pre>
 * 
 * Connection URL format:
 * <ul>
 *   <li>jdbc:polydb://host:port/database</li>
 *   <li>jdbc:polydb://host:port/database?ssl=true&sslmode=verify-full</li>
 *   <li>jdbc:polydb://host1:port1,host2:port2/database (for failover)</li>
 * </ul>
 */
public class PolyDBDriver extends org.postgresql.Driver {
    
    // Driver version
    public static final String VERSION = "1.0.0";
    
    // PolyDB-specific protocol prefix
    public static final String POLYDB_PROTOCOL = "jdbc:polydb:";
    public static final String POLYDB_PROTOCOL_PREFIX = "jdbc:polydb://";
    
    static {
        // Register this driver
        try {
            DriverManager.registerDriver(new PolyDBDriver());
        } catch (SQLException e) {
            throw new RuntimeException("Cannot register PolyDB driver", e);
        }
    }

    /**
     * Default constructor.
     */
    public PolyDBDriver() {
        super();
    }

    @Override
    public boolean acceptsURL(String url) throws SQLException {
        return url != null && url.startsWith(POLYDB_PROTOCOL_PREFIX);
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        
        // Convert polydb:// to postgresql:// for the parent driver
        String pgUrl = convertUrl(url);
        
        // Add PolyDB-specific properties
        Properties pgInfo = new Properties();
        if (info != null) {
            pgInfo.putAll(info);
        }
        
        // Set application name if not provided
        if (!pgInfo.containsKey("ApplicationName") && !pgInfo.containsKey("application_name")) {
            pgInfo.setProperty("ApplicationName", "PolyDB-JDBC/" + VERSION);
        }
        
        // Enable TCP keepalive by default
        if (!pgInfo.containsKey("tcpKeepAlive")) {
            pgInfo.setProperty("tcpKeepAlive", "true");
        }
        
        // Use the parent PostgreSQL driver's connect method
        return super.connect(pgUrl, pgInfo);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return new DriverPropertyInfo[0];
        }
        
        String pgUrl = convertUrl(url);
        DriverPropertyInfo[] pgProps = super.getPropertyInfo(pgUrl, info);
        
        // Add PolyDB-specific properties
        DriverPropertyInfo[] polydbProps = new DriverPropertyInfo[]{
            new DriverPropertyInfo("polydb.enableExtensions", "true",
                "Enable PolyDB-specific extensions", "true", new String[]{"true", "false"}),
            new DriverPropertyInfo("polydb.copyApiEnabled", "true",
                "Enable COPY API support", "true", new String[]{"true", "false"}),
            new DriverPropertyInfo("polydb.protocolVersion", "3",
                "Protocol version to negotiate", "3", new String[]{"3"})
        };
        
        DriverPropertyInfo[] combined = new DriverPropertyInfo[pgProps.length + polydbProps.length];
        System.arraycopy(pgProps, 0, combined, 0, pgProps.length);
        System.arraycopy(polydbProps, 0, combined, pgProps.length, polydbProps.length);
        
        return combined;
    }

    @Override
    public int getMajorVersion() {
        return 1;
    }

    @Override
    public int getMinorVersion() {
        return 0;
    }

    @Override
    public boolean jdbcCompliant() {
        return true;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        return Logger.getLogger(Logger.GLOBAL_LOGGER_NAME);
    }

    /**
     * Converts a PolyDB JDBC URL to a PostgreSQL JDBC URL.
     * 
     * @param url the PolyDB URL
     * @return the equivalent PostgreSQL URL
     */
    private String convertUrl(String url) {
        if (url.startsWith(POYDB_PROTOCOL_PREFIX)) {
            return "jdbc:postgresql:" + url.substring(POLYDB_PROTOCOL_PREFIX.length() - 1);
        }
        return url;
    }

    /**
     * Creates a HikariCP DataSource configured for PolyDB.
     * 
     * @param url the PolyDB JDBC URL
     * @param username the username
     * @param password the password
     * @return a configured HikariDataSource
     */
    public static javax.sql.DataSource createDataSource(String url, String username, String password) {
        com.zaxxer.hikari.HikariConfig config = new com.zaxxer.hikari.HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(username);
        config.setPassword(password);
        config.setDriverClassName(PolyDBDriver.class.getName());
        
        // Pool configuration
        config.setMaximumPoolSize(100);
        config.setMinimumIdle(10);
        config.setIdleTimeout(300000); // 5 minutes
        config.setMaxLifetime(1800000); // 30 minutes
        config.setConnectionTimeout(30000); // 30 seconds
        config.setLeakDetectionThreshold(60000); // 1 minute
        
        // Test query
        config.setConnectionTestQuery("SELECT 1");
        
        // PolyDB-specific settings
        config.addDataSourceProperty("tcpKeepAlive", "true");
        config.addDataSourceProperty("ApplicationName", "PolyDB-JDBC/" + VERSION);
        
        return new com.zaxxer.hikari.HikariDataSource(config);
    }
}