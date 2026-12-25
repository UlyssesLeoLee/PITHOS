# PolyDB Multi-Language Drivers

This directory contains idiomatic drivers for PolyDB in three languages:
- **Go**: `database/sql` compatible driver
- **Java**: JDBC 4.2+ compliant driver
- **Node.js**: `node-postgres` compatible driver

All drivers communicate with PolyDB via the **PostgreSQL Wire Protocol (v3)**, implemented by the PolyDB PG Gateway (P5.1).

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                      Application Layer                          │
├─────────────────┬─────────────────┬─────────────────────────────┤
│     Go          │     Java        │      Node.js                │
│  database/sql   │      JDBC       │     node-postgres           │
│  (polydb-go)    │   (polydb-jdbc) │    (@polydb/client)         │
└────────┬────────┴────────┬────────┴──────────┬─────────────────┘
         │                 │                   │
         └─────────────────┼───────────────────┘
                           │
                    ┌──────▼──────┐
                    │ PostgreSQL  │
                    │ Wire Protocol│
                    │   (v3)      │
                    └──────┬──────┘
                           │
                    ┌──────▼──────┐
                    │  PolyDB PG  │
                    │   Gateway   │
                    │  (P5.1)     │
                    └──────┬──────┘
                           │
                    ┌──────▼──────┐
                    │  PluginMgr  │
                    │  (Internal) │
                    └─────────────┘
```

## Driver Status

| Driver | Package | Status | ORM Support |
|--------|---------|--------|-------------|
| Go | `github.com/polydb/polydb-go` | Scaffolded | GORM |
| Java | `io.polydb:polydb-jdbc` | Scaffolded | Hibernate, Spring Data |
| Node.js | `@polydb/client` | Scaffolded | Prisma, TypeORM, Knex |

## Common Features

All drivers support:

- ✅ **Connection pooling** (native to each language)
- ✅ **Prepared statements**
- ✅ **Transaction management**
- ✅ **COPY protocol** for bulk operations
- ✅ **TLS/SSL** with certificate verification
- ✅ **Context/timeout cancellation**
- ✅ **Standard ORM integration**

## Connection String Format

All drivers accept PostgreSQL-compatible connection strings:

```text
# URL format
postgres://user:password@host:port/database?sslmode=require&connect_timeout=10

# Keyword=value format
host=localhost port=5432 user=postgres password=secret dbname=polydb sslmode=require
```

### Connection Parameters

| Parameter | Go | Java | Node.js | Description |
|-----------|-----|------|---------|-------------|
| `host` | ✅ | ✅ | ✅ | Database host |
| `port` | ✅ | ✅ | ✅ | Database port (default: 5432) |
| `dbname`/`database` | ✅ | ✅ | ✅ | Database name |
| `user` | ✅ | ✅ | ✅ | Username |
| `password` | ✅ | ✅ | ✅ | Password |
| `sslmode` | ✅ | ✅ | ✅ | `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full` |
| `connect_timeout` | ✅ | ✅ | ✅ | Connection timeout in seconds |
| `application_name` | ✅ | ✅ | ✅ | Application identifier |
| `target_session_attrs` | ✅ | ✅ | ✅ | `read-write`, `read-only`, `primary`, `standby` |

## Building & Publishing

### Go Driver

```bash
cd drivers/go
go mod tidy
go test ./...
# Publish: git tag v1.0.0 && git push origin v1.0.0
```

### Java Driver

```bash
cd drivers/java
mvn clean install
# Publish to Maven Central: mvn deploy -Prelease
```

### Node.js Driver

```bash
cd drivers/node
npm install
npm run build
npm test
# Publish: npm publish --access public
```

## Dependencies

### Go Driver
- `github.com/jackc/pgx/v5` - PostgreSQL driver (used as foundation)
- `github.com/jackc/pgpassfile` - .pgpass support
- `golang.org/x/crypto` - TLS support

### Java Driver
- `org.postgresql:postgresql` - PostgreSQL JDBC driver (extended)
- `com.zaxxer:HikariCP` - Connection pooling
- `org.slf4j:slf4j-api` - Logging

### Node.js Driver
- `pg` - node-postgres (peer dependency, extended)
- `pg-cloudflare` - Cloudflare support
- TypeScript definitions included

## Testing

Each driver includes tests for:
- Connection establishment
- Query execution
- Prepared statements
- Transactions
- COPY operations
- TLS connections
- Connection pooling
- Error handling

## ORM Integration Examples

### Go + GORM

```go
import (
    "gorm.io/driver/postgres"
    "gorm.io/gorm"
    _ "github.com/polydb/polydb-go"
)

dsn := "postgres://user:pass@localhost:5432/polydb?sslmode=require"
db, _ := gorm.Open(postgres.Open(dsn), &gorm.Config{
    DriverName: "polydb",
})
db.AutoMigrate(&User{})
```

### Java + Hibernate

```xml
<dependency>
    <groupId>io.polydb</groupId>
    <artifactId>polydb-jdbc</artifactId>
    <version>1.0.0</version>
</dependency>
```

```properties
# hibernate.properties
hibernate.connection.driver_class=io.polydb.jdbc.PolyDBDriver
hibernate.connection.url=jdbc:polydb://localhost:5432/polydb
hibernate.dialect=org.hibernate.dialect.PostgreSQLDialect
```

### Node.js + Prisma

```prisma
datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}
```

```bash
DATABASE_URL="postgres://user:pass@localhost:5432/polydb?sslmode=require"
```

## PolyDB-Specific Extensions

When PolyDB extensions are enabled, drivers support:

- **Vector types**: `VECTOR(n)` for embeddings
- **Graph types**: `GRAPH_NODE`, `GRAPH_EDGE`
- **Custom functions**: `vector_similarity()`, `graph_traverse()`
- **Extended COPY**: Binary format for vectors

## Security

All drivers support:
- TLS 1.2/1.3
- Certificate verification (`verify-full`, `verify-ca`)
- Client certificate authentication
- SCRAM-SHA-256 authentication
- Connection parameter sanitization

## Contributing

1. Each driver follows language-specific conventions
2. Changes should maintain PostgreSQL wire protocol compatibility
3. Add tests for new features
4. Update documentation

## License

MIT - See individual driver directories for details.