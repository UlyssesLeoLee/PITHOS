# PolyDB Go Driver

A PostgreSQL wire protocol compatible Go driver for PolyDB implementing the `database/sql/driver` interface.

## Features

- **database/sql compatible**: Use with standard `database/sql` package
- **Connection pooling**: Built-in pooling via `database/sql` 
- **Context cancellation**: Full `context.Context` support
- **Prepared statements**: Via `driver.Stmt` interface
- **COPY support**: `pgx.CopyFrom` style API for bulk operations
- **TLS support**: Standard library `crypto/tls` compatible
- **Type mapping**: PostgreSQL types to Go types

## Installation

```bash
go get github.com/polydb/polydb-go
```

## Usage

### Basic Usage

```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"

    _ "github.com/polydb/polydb-go"
)

func main() {
    // Connect using DSN
    db, err := sql.Open("polydb", "postgres://user:password@localhost:5432/polydb?sslmode=require")
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()

    // Configure connection pool
    db.SetMaxOpenConns(100)
    db.SetMaxIdleConns(10)
    db.SetConnMaxLifetime(time.Hour)

    // Test connection
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    if err := db.PingContext(ctx); err != nil {
        log.Fatal(err)
    }

    // Execute queries
    _, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS users (id SERIAL PRIMARY KEY, name TEXT, email TEXT)")
    if err != nil {
        log.Fatal(err)
    }

    // Insert with prepared statement
    result, err := db.ExecContext(ctx, "INSERT INTO users (name, email) VALUES ($1, $2)", "John Doe", "john@example.com")
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Inserted: %d rows\n", result.RowsAffected())

    // Query
    rows, err := db.QueryContext(ctx, "SELECT id, name, email FROM users WHERE name = $1", "John Doe")
    if err != nil {
        log.Fatal(err)
    }
    defer rows.Close()

    for rows.Next() {
        var id int
        var name, email string
        if err := rows.Scan(&id, &name, &email); err != nil {
            log.Fatal(err)
        }
        fmt.Printf("User: %d %s %s\n", id, name, email)
    }
}
```

### Using Connector (Recommended for Pooling)

```go
import (
    "context"
    "database/sql"
    "time"

    "github.com/polydb/polydb-go"
)

func main() {
    connector, err := polydb.Connector("postgres://user:pass@localhost:5432/dbname")
    if err != nil {
        log.Fatal(err)
    }

    db := sql.OpenDB(connector)
    db.SetMaxOpenConns(100)
    // ... use db normally
}
```

### COPY Support (Bulk Operations)

```go
import (
    "context"
    "github.com/polydb/polydb-go"
    "github.com/jackc/pgx/v5"
)

func bulkInsert(ctx context.Context, conn *polydb.Conn) error {
    // Get the underlying pgx connection for COPY
    // Note: This requires access to the internal connection
    // For database/sql, use the CopyFrom method on the connection
    
    // Using database/sql with a custom query
    _, err := conn.ExecContext(ctx, "COPY users (name, email) FROM STDIN")
    return err
}

// For direct pgx-style COPY, use the driver directly:
func directCopy(ctx context.Context) error {
    connector, _ := polydb.Connector("postgres://user:pass@localhost:5432/dbname")
    conn, _ := connector.Connect(ctx)
    defer conn.Close()
    
    // Type assert to access CopyFrom
    if pgConn, ok := conn.(interface{ CopyFrom(context.Context, string, []string, pgx.CopyFromSource) (int64, error) }); ok {
        rowsCopied, err := pgConn.CopyFrom(ctx, "users", []string{"name", "email"}, pgx.CopyFromSlice(len(data), func(i int) ([]interface{}, error) {
            return []interface{}{data[i].Name, data[i].Email}, nil
        }))
        return err
    }
    return nil
}
```

### TLS Configuration

```go
import (
    "crypto/tls"
    "crypto/x509"
    "os"
    "github.com/polydb/polydb-go"
)

func main() {
    // Load CA cert
    caCert, _ := os.ReadFile("ca.pem")
    caCertPool := x509.NewCertPool()
    caCertPool.AppendCertsFromPEM(caCert)

    // Load client cert
    clientCert, _ := tls.LoadX509KeyPair("client.pem", "client.key")

    config := &polydb.Config{
        Host: "localhost",
        Port: 5432,
        Database: "polydb",
        User: "user",
        TLSConfig: &pgx.TLSConfig{
            RootCAs:      caCertPool,
            Certificates: []tls.Certificate{clientCert},
            ServerName:   "polydb.example.com",
        },
    }

    connector := polydb.ConnectorWithConfig(config)
    db := sql.OpenDB(connector)
    // ...
}
```

### Connection String Formats

**URL format:**
```
postgres://user:password@host:port/database?sslmode=require&connect_timeout=10
postgresql://user:password@host:port/database?sslmode=verify-full&target_session_attrs=read-write
```

**Keyword=value format:**
```
host=localhost port=5432 user=postgres password=secret dbname=polydb sslmode=require connect_timeout=10
```

### Supported Connection Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| host | Database host | localhost |
| port | Database port | 5432 |
| dbname / database | Database name | - |
| user | Username | - |
| password | Password | - |
| sslmode | disable, allow, prefer, require, verify-ca, verify-full | prefer |
| connect_timeout | Connection timeout in seconds | 30 |
| target_session_attrs | read-write, read-only, primary, standby, prefer-standby | any |
| application_name | Application name for pg_stat_activity | - |
| search_path | Schema search path | - |

### GORM Integration

```go
import (
    "gorm.io/driver/postgres"
    "gorm.io/gorm"
    _ "github.com/polydb/polydb-go"
)

func main() {
    // GORM uses postgres dialect, but works with polydb driver
    dsn := "postgres://user:pass@localhost:5432/polydb?sslmode=require"
    db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
        DriverName: "polydb", // Use polydb driver
    })
    if err != nil {
        panic(err)
    }

    // Use GORM normally
    db.AutoMigrate(&User{})
}
```

## Testing

```bash
# Run tests
go test ./...

# Run tests with race detection
go test -race ./...

# Run benchmarks
go test -bench=. ./...
```

## Requirements

- Go 1.23+
- PolyDB server with PostgreSQL wire protocol gateway (P5.1)

## License

MIT