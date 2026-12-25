# polydb-diesel

Diesel ORM backend for PolyDB - a multi-model plugin database with PostgreSQL wire protocol compatibility.

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
polydb-diesel = { git = "https://github.com/polydb/polydb", package = "polydb-diesel" }
diesel = { version = "2.2", features = ["postgres", "chrono", "uuid", "serde_json", "r2d2"] }
```

## Features

- `chrono` - Support for `chrono` date/time types (default)
- `uuid` - Support for `uuid` crate (default)
- `serde_json` - Support for `serde_json::Value` (default)
- `r2d2` - Connection pooling with `r2d2` (default)
- `vector` - Vector similarity operators (experimental)

## Usage

### Basic Setup

```rust
use polydb_diesel::{PolydbConnection, PolydbBackend};
use polydb_diesel::prelude::*;
use diesel::{Queryable, Insertable, RunQueryDsl};
use diesel::dsl::sql;
use diesel::sql_types::Integer;

// Define your schema
table! {
    users (id) {
        id -> Integer,
        username -> Text,
        email -> Text,
        is_active -> Bool,
        created_at -> Timestamptz,
    }
}

#[derive(Queryable, Debug)]
struct User {
    id: i32,
    username: String,
    email: String,
    is_active: bool,
    created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Insertable)]
#[diesel(table_name = users)]
struct NewUser {
    username: String,
    email: String,
    is_active: bool,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Connect
    let database_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "polydb://postgres:postgres@localhost:5432/polydb".to_string());
    
    let mut conn = PolydbConnection::establish(&database_url)?;
    
    // CRUD operations
    let new_user = NewUser {
        username: "john".to_string(),
        email: "john@example.com".to_string(),
        is_active: true,
    };
    
    // Insert
    diesel::insert_into(users::table)
        .values(&new_user)
        .returning(users::all_columns)
        .get_result(&mut conn)?;
    
    // Query
    let users = users::table
        .select(users::all_columns)
        .load::<User>(&mut conn)?;
    
    // Update
    diesel::update(users::table.filter(users::username.eq("john")))
        .set(users::is_active.eq(false))
        .execute(&mut conn)?;
    
    // Delete
    diesel::delete(users::table.filter(users::username.eq("john")))
        .execute(&mut conn)?;
    
    Ok(())
}
```

### Connection Pooling (r2d2)

```rust
use polydb_diesel::PolydbConnection;
use diesel::r2d2::{Pool, ConnectionManager};

type PolydbPool = Pool<ConnectionManager<PolydbConnection>>;

let manager = ConnectionManager::<PolydbConnection>::new(database_url);
let pool = PolydbPool::builder()
    .max_size(10)
    .build(manager)?;

let mut conn = pool.get()?;
```

### Migrations

```rust
use polydb_diesel::migration::{run_migrations, ensure_migration_table};

let mut conn = PolydbConnection::establish(&database_url)?;
ensure_migration_table(&mut conn)?;
run_migrations(&mut conn, "migrations")?;
```

Create migration files in `migrations/` directory:
```
migrations/
├── 20240101000001_create_users.up.sql
├── 20240101000001_create_users.down.sql
└── ...
```

### JSONB Support

```rust
use serde_json::json;
use diesel::dsl::sql;
use polydb_diesel::types::Jsonb;

table! {
    documents (id) {
        id -> Integer,
        data -> Jsonb,
    }
}

let data = json!({
    "title": "Document",
    "tags": ["rust", "database"],
    "metadata": { "author": "John" }
});

diesel::insert_into(documents::table)
    .values(documents::data.eq(sql::<Jsonb>(&format!("'{}'", data))))
    .execute(&mut conn)?;
```

### PolyDB-Specific Expression Methods

```rust
use polydb_diesel::expression_methods::PolydbExpressionMethods;

// JSONB extraction
let query = users::table
    .filter(users::data.jsonb_extract_text("name").eq("John"));

// Array operations
let query = posts::table
    .filter(posts::tags.array_contains(vec!["rust"]));
    
let query = posts::table
    .filter(posts::tags.array_overlaps(vec!["rust", "database"]));
```

## Supported Types

| Diesel Type | PolyDB Type | Rust Type | Feature |
|-------------|-------------|-----------|---------|
| `Bool` | `BOOLEAN` | `bool` | - |
| `SmallInt` | `SMALLINT` | `i16` | - |
| `Integer` | `INTEGER` | `i32` | - |
| `BigInt` | `BIGINT` | `i64` | - |
| `Float` | `REAL` | `f32` | - |
| `Double` | `DOUBLE PRECISION` | `f64` | - |
| `Text` | `TEXT` | `String` | - |
| `VarChar` | `VARCHAR` | `String` | - |
| `Binary` | `BYTEA` | `Vec<u8>` | - |
| `Date` | `DATE` | `chrono::NaiveDate` | `chrono` |
| `Time` | `TIME` | `chrono::NaiveTime` | `chrono` |
| `Timestamp` | `TIMESTAMP` | `chrono::NaiveDateTime` | `chrono` |
| `Timestamptz` | `TIMESTAMPTZ` | `chrono::DateTime<Utc>` | `chrono` |
| `Numeric` | `NUMERIC` | `rust_decimal::Decimal` | `numeric` |
| `Uuid` | `UUID` | `uuid::Uuid` | `uuid` |
| `Jsonb` | `JSONB` | `serde_json::Value` | `serde_json` |
| `Array<ST>` | `ST[]` | `Vec<T>` | - |

## Requirements

- Rust 1.70+
- Diesel 2.2+
- polydb-client 0.1+ (P5.3 Rust driver)

## License

MIT