# PolyDB JDBC Driver

A JDBC 4.2+ compliant driver for PolyDB, compatible with PostgreSQL wire protocol.

## Features

- **JDBC 4.2+ Compliant**: Full JDBC API support
- **Connection Pooling**: Built-in HikariCP integration
- **PreparedStatement & CallableStatement**: Full support
- **COPY API**: `PGCopyAPI` style support for bulk operations
- **TLS/SSL**: Standard JSSE support
- **PolyDB Extensions**: Vector, Graph, and other PolyDB-specific types
- **Maven Central**: Published as `io.polydb:polydb-jdbc`

## Installation

### Maven

```xml
<dependency>
    <groupId>io.polydb</groupId>
    <artifactId>polydb-jdbc</artifactId>
    <version>1.0.0</version>
</dependency>
```

### Gradle

```groovy
implementation 'io.polydb:polydb-jdbc:1.0.0'
```

## Usage

### Basic Usage

```java
import java.sql.*;
import io.polydb.jdbc.PolyDBDriver;

public class Example {
    public static void main(String[] args) throws SQLException {
        // Load driver (auto-loaded via SPI in JDBC 4.0+)
        // Class.forName("io.polydb.jdbc.PolyDBDriver");
        
        String url = "jdbc:polydb://localhost:5432/polydb?sslmode=require";
        String user = "postgres";
        String password = "password";
        
        try (Connection conn = DriverManager.getConnection(url, user, password)) {
            // Create table
            try (Statement stmt = conn.createStatement()) {
                stmt.execute("CREATE TABLE IF NOT EXISTS users (" +
                    "id SERIAL PRIMARY KEY, " +
                    "name VARCHAR(255), " +
                    "email VARCHAR(255))");
            }
            
            // Prepared statement
            String sql = "INSERT INTO users (name, email) VALUES (?, ?)";
            try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
                pstmt.setString(1, "John Doe");
                pstmt.setString(2, "john@example.com");
                pstmt.executeUpdate();
            }
            
            // Query
            try (PreparedStatement pstmt = conn.prepareStatement("SELECT * FROM users WHERE name = ?")) {
                pstmt.setString(1, "John Doe");
                try (ResultSet rs = pstmt.executeQuery()) {
                    while (rs.next()) {
                        System.out.println(rs.getInt("id") + " " + 
                            rs.getString("name") + " " + rs.getString("email"));
                    }
                }
            }
        }
    }
}
```

### Connection Pooling with HikariCP

```java
import com.zaxxer.hikari.HikariDataSource;
import io.polydb.jdbc.PolyDBDriver;

public class PoolExample {
    public static void main(String[] args) throws SQLException {
        HikariDataSource ds = PolyDBDriver.createDataSource(
            "jdbc:polydb://localhost:5432/polydb?sslmode=require",
            "postgres", "password");
        
        try (Connection conn = ds.getConnection()) {
            // Use connection from pool
        }
        
        // Shutdown pool when done
        ds.close();
    }
}
```

### Using DataSource Directly

```java
import javax.sql.DataSource;
import io.polydb.jdbc.PolyDBDataSourceFactory;

public class DataSourceExample {
    public static void main(String[] args) throws SQLException {
        // Simple DataSource (no pooling)
        DataSource ds = PolyDBDataSourceFactory.createSimpleDataSource(
            "jdbc:polydb://localhost:5432/polydb", "user", "pass");
        
        // Pooling DataSource (HikariCP)
        DataSource pooled = PolyDBDataSourceFactory.createPoolingDataSource(
            "jdbc:polydb://localhost:5432/polydb", "user", "pass");
    }
}
```

### COPY API (Bulk Operations)

```java
import java.io.*;
import java.sql.*;
import io.polydb.jdbc.PolyDBConnection;

public class CopyExample {
    public static void main(String[] args) throws Exception {
        String url = "jdbc:polydb://localhost:5432/polydb";
        
        try (Connection conn = DriverManager.getConnection(url, "user", "pass")) {
            if (conn instanceof PolyDBConnection) {
                PolyDBConnection pgConn = (PolyDBConnection) conn;
                
                // COPY FROM - bulk insert
                String copyInSql = "COPY users (name, email) FROM STDIN WITH (FORMAT CSV)";
                try (Reader reader = new StringReader("John Doe,john@example.com\nJane Smith,jane@example.com")) {
                    long rows = pgConn.copyIn(copyInSql, reader);
                    System.out.println("Copied " + rows + " rows");
                }
                
                // COPY TO - bulk export
                String copyOutSql = "COPY users TO STDOUT WITH (FORMAT CSV, HEADER)";
                try (Writer writer = new FileWriter("users_export.csv")) {
                    long rows = pgConn.copyOut(copyOutSql, writer);
                    System.out.println("Exported " + rows + " rows");
                }
            }
        }
    }
}
```

### PreparedStatement with COPY

```java
import java.io.*;
import java.sql.*;
import io.polydb.jdbc.PolyDBPreparedStatement;

public class PreparedStatementCopyExample {
    public static void main(String[] args) throws Exception {
        String url = "jdbc:polydb://localhost:5432/polydb";
        
        try (Connection conn = DriverManager.getConnection(url, "user", "pass")) {
            String sql = "COPY users (name, email) FROM STDIN WITH (FORMAT CSV)";
            try (PreparedStatement pstmt = conn.prepareStatement(sql)) {
                if (pstmt instanceof PolyDBPreparedStatement) {
                    PolyDBPreparedStatement pgPstmt = (PolyDBPreparedStatement) pstmt;
                    try (Reader reader = new StringReader("John,john@test.com\nJane,jane@test.com")) {
                        long rows = pgPstmt.executeCopyIn(reader);
                        System.out.println("Copied " + rows + " rows");
                    }
                }
            }
        }
    }
}
```

### TLS/SSL Configuration

```java
import java.sql.*;
import java.util.Properties;
import javax.net.ssl.SSLContext;

public class TlsExample {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.setProperty("user", "postgres");
        props.setProperty("password", "password");
        props.setProperty("ssl", "true");
        props.setProperty("sslmode", "verify-full");
        props.setProperty("sslrootcert", "/path/to/ca.pem");
        props.setProperty("sslcert", "/path/to/client.pem");
        props.setProperty("sslkey", "/path/to/client.key");
        
        String url = "jdbc:polydb://localhost:5432/polydb";
        try (Connection conn = DriverManager.getConnection(url, props)) {
            // Secure connection established
        }
    }
}
```

### Connection URL Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `ssl` | Enable SSL/TLS | `false` |
| `sslmode` | `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full` | `prefer` |
| `sslrootcert` | Path to CA certificate | - |
| `sslcert` | Path to client certificate | - |
| `sslkey` | Path to client key | - |
| `ApplicationName` | Application name for monitoring | `PolyDB-JDBC/<version>` |
| `tcpKeepAlive` | Enable TCP keepalive | `true` |
| `polydb.copyApiEnabled` | Enable COPY API | `true` |
| `polydb.enableExtensions` | Enable PolyDB extensions | `true` |
| `polydb.protocolVersion` | Protocol version | `3` |

### Hibernate/Spring Data Integration

```xml
<!-- Hibernate configuration -->
<property name="hibernate.connection.driver_class">io.polydb.jdbc.PolyDBDriver</property>
<property name="hibernate.connection.url">jdbc:polydb://localhost:5432/polydb</property>
<property name="hibernate.dialect">org.hibernate.dialect.PostgreSQLDialect</property>
```

```yaml
# Spring Boot application.yml
spring:
  datasource:
    driver-class-name: io.polydb.jdbc.PolyDBDriver
    url: jdbc:polydb://localhost:5432/polydb
    username: postgres
    password: password
    hikari:
      maximum-pool-size: 100
      minimum-idle: 10
```

## Building

```bash
# Compile
mvn compile

# Run tests
mvn test

# Package
mvn package

# Install to local repository
mvn install

# Deploy to Maven Central (requires credentials)
mvn deploy -Prelease
```

## Requirements

- Java 11+
- PolyDB server with PostgreSQL wire protocol gateway (P5.1)

## License

MIT