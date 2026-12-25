# PolyDB Node.js Driver

A **node-postgres (pg) compatible** driver for PolyDB with TypeScript support.

## Features

- **node-postgres compatible API**: Drop-in replacement for `pg`
- **TypeScript definitions included**: Full type safety
- **Connection pooling**: Built-in `Pool` class
- **Prepared statements**: Extended query protocol support
- **COPY support**: `client.query(copyFrom(...))` for bulk operations
- **TLS/SSL**: Node.js `tls` module support
- **Event-based**: Extends `EventEmitter` for notifications, notices, etc.
- **PolyDB extensions**: Vector, Graph, and other PolyDB-specific types

## Installation

```bash
npm install @polydb/client
# or
yarn add @polydb/client
# or
pnpm add @polydb/client
```

## Requirements

- Node.js 18+
- PolyDB server with PostgreSQL wire protocol gateway (P5.1)

## Quick Start

```typescript
import { Client } from '@polydb/client';

const client = new Client({
  host: 'localhost',
  port: 5432,
  database: 'polydb',
  user: 'postgres',
  password: 'password',
  ssl: { rejectUnauthorized: false }, // For development
});

await client.connect();

const result = await client.query('SELECT * FROM users WHERE id = $1', [1]);
console.log(result.rows);

await client.end();
```

## API Reference

### Client

```typescript
import { Client, ClientConfig } from '@polydb/client';

const config: ClientConfig = {
  host: 'localhost',
  port: 5432,
  database: 'polydb',
  user: 'postgres',
  password: 'password',
  ssl: false, // or { rejectUnauthorized: false } or tls options
  connectionTimeoutMillis: 30000,
  idleTimeoutMillis: 30000,
  // PolyDB-specific
  copyApiEnabled: true,
  extensionsEnabled: true,
  protocolVersion: 3,
};

const client = new Client(config);
await client.connect();

// Simple query
const result = await client.query('SELECT * FROM users');
console.log(result.rows);

// Parameterized query
const result = await client.query('SELECT * FROM users WHERE id = $1', [1]);

// Prepared statement (extended protocol)
const stmt = await client.prepare('SELECT * FROM users WHERE id = $1');
const result = await stmt.execute([1]);

// Transaction
await client.query('BEGIN');
try {
  await client.query('INSERT INTO users (name) VALUES ($1)', ['John']);
  await client.query('INSERT INTO users (name) VALUES ($1)', ['Jane']);
  await client.query('COMMIT');
} catch (e) {
  await client.query('ROLLBACK');
  throw e;
}

// COPY FROM (bulk insert)
const copyResult = await client.query(
  'COPY users (name, email) FROM STDIN WITH (FORMAT CSV)',
  [],
  (stream) => {
    stream.write('John,john@example.com\n');
    stream.write('Jane,jane@example.com\n');
    stream.end();
  }
);

// COPY TO (bulk export)
const copyResult = await client.query(
  'COPY users TO STDOUT WITH (FORMAT CSV, HEADER)',
  [],
  (stream) => {
    stream.pipe(process.stdout);
  }
);

// Listen for notifications
client.on('notification', (msg) => {
  console.log('Notification:', msg.channel, msg.payload);
});
await client.query('LISTEN my_channel');

// Listen for notices
client.on('notice', (msg) => {
  console.log('Notice:', msg.message);
});

await client.end();
```

### Pool

```typescript
import { Pool, PoolConfig } from '@polydb/client';

const pool = new Pool({
  host: 'localhost',
  port: 5432,
  database: 'polydb',
  user: 'postgres',
  password: 'password',
  max: 20,           // Max clients in pool
  min: 5,            // Min idle clients
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 30000,
});

// Use pool like a client
const result = await pool.query('SELECT * FROM users WHERE id = $1', [1]);

// Or get a client for transactions
const client = await pool.connect();
try {
  await client.query('BEGIN');
  await client.query('INSERT INTO users (name) VALUES ($1)', ['John']);
  await client.query('COMMIT');
} finally {
  client.release(); // Return to pool
}

// Drain pool on shutdown
await pool.end();
```

### Connection String

```typescript
import { Client } from '@polydb/client';

// URL format
const client = new Client(
  'postgres://user:pass@localhost:5432/polydb?sslmode=require'
);

// Keyword=value format
const client = new Client(
  'host=localhost port=5432 user=postgres password=secret dbname=polydb sslmode=require'
);
```

### TLS/SSL Configuration

```typescript
import { Client } from '@polydb/client';
import { readFileSync } from 'fs';

// Require SSL with CA verification
const client = new Client({
  host: 'polydb.example.com',
  port: 5432,
  database: 'polydb',
  user: 'postgres',
  password: 'password',
  ssl: {
    rejectUnauthorized: true,
    ca: readFileSync('ca.pem'),
    cert: readFileSync('client.pem'),
    key: readFileSync('client.key'),
  },
});

// Disable SSL (development only)
const client = new Client({
  ssl: false,
});
```

### TypeScript Types

The package includes full TypeScript definitions:

```typescript
import { 
  Client, 
  Pool, 
  QueryResult, 
  QueryResultRow,
  PoolConfig,
  ClientConfig,
  Notification,
  NoticeMessage,
} from '@polydb/client';

// Row type inference
interface User {
  id: number;
  name: string;
  email: string;
}

const result: QueryResult<User> = await client.query<User>(
  'SELECT id, name, email FROM users WHERE id = $1',
  [1]
);

// result.rows is User[]
const user: User | undefined = result.rows[0];
```

### Custom Type Parsers

```typescript
import { Client, types, typeOverrides } from '@polydb/client';

// Register custom parser for a type OID
typeOverrides.setTypeParser(1234, 'text', (value) => {
  // Custom parsing logic
  return MyCustomType.fromString(value);
});

// Override built-in parser
typeOverrides.setTypeParser(types.INT8, 'text', (value) => {
  return BigInt(value);
});
```

### PolyDB Extensions

```typescript
import { Client } from '@polydb/client';

const client = new Client({
  extensionsEnabled: true,
});

// Vector operations (when PolyDB supports them)
const result = await client.query(`
  SELECT id, vector_col <-> $1 AS distance
  FROM vectors
  ORDER BY distance
  LIMIT 10
`, [vectorData]);

// Graph operations
const result = await client.query(`
  MATCH (n:Person)-[:KNOWS*1..3]->(m:Person)
  WHERE n.id = $1
  RETURN m
`, [1]);
```

## Prisma Integration

```prisma
// schema.prisma
datasource db {
  provider = "postgresql"
  url      = env("DATABASE_URL")
}

generator client {
  provider = "prisma-client-js"
}

// Use with PolyDB
// DATABASE_URL="postgres://user:pass@localhost:5432/polydb?sslmode=require"
```

```typescript
import { PrismaClient } from '@prisma/client';

const prisma = new PrismaClient({
  datasources: {
    db: {
      url: 'postgres://user:pass@localhost:5432/polydb?sslmode=require',
    },
  },
});

// Prisma uses the pg driver under the hood, which is compatible
const users = await prisma.user.findMany();
```

## TypeORM Integration

```typescript
import { DataSource } from 'typeorm';

const dataSource = new DataSource({
  type: 'postgres',
  host: 'localhost',
  port: 5432,
  username: 'postgres',
  password: 'password',
  database: 'polydb',
  ssl: { rejectUnauthorized: false },
  // Use PolyDB driver
  driver: require('@polydb/client'),
});

await dataSource.initialize();
```

## Knex Integration

```typescript
import knex from 'knex';

const db = knex({
  client: 'pg',
  connection: {
    host: 'localhost',
    port: 5432,
    user: 'postgres',
    password: 'password',
    database: 'polydb',
    ssl: { rejectUnauthorized: false },
  },
  // Use PolyDB driver
  client: require('@polydb/client'),
});

const users = await db('users').select('*');
```

## Error Handling

```typescript
import { Client, DatabaseError, ConnectionError, QueryError, ErrorCodes } from '@polydb/client';

try {
  await client.query('SELECT * FROM nonexistent');
} catch (err) {
  if (err instanceof DatabaseError) {
    console.log('Database error:', err.code, err.message);
    
    if (err.code === ErrorCodes.UNDEFINED_TABLE) {
      // Table doesn't exist
    }
  } else if (err instanceof ConnectionError) {
    console.log('Connection failed:', err.message);
  }
}
```

## Events

```typescript
const client = new Client(config);

client.on('error', (err) => {
  console.error('Unexpected error:', err);
});

client.on('notice', (msg) => {
  console.log('Server notice:', msg.message);
});

client.on('notification', (msg) => {
  console.log('NOTIFY:', msg.channel, msg.payload);
});

client.on('end', () => {
  console.log('Connection closed');
});
```

## Testing

```bash
# Run tests
npm test

# Run with coverage
npm test -- --coverage

# Watch mode
npm run test:watch
```

## Building

```bash
# Compile TypeScript
npm run build

# Lint
npm run lint
```

## Compatibility

| Feature | Support |
|---------|---------|
| node-postgres API | ✅ Full |
| TypeScript | ✅ Included |
| Connection Pool | ✅ |
| Prepared Statements | ✅ |
| Transactions | ✅ |
| COPY Protocol | ✅ |
| TLS/SSL | ✅ |
| Notifications (LISTEN/NOTIFY) | ✅ |
| Custom Type Parsers | ✅ |
| Prisma | ✅ |
| TypeORM | ✅ |
| Knex | ✅ |

## License

MIT