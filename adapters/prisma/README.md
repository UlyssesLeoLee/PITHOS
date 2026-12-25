# @polydb/prisma-generator

Prisma generator for PolyDB database - enables using Prisma ORM with PolyDB.

## Installation

```bash
npm install @polydb/prisma-generator
# or
yarn add @polydb/prisma-generator
# or
pnpm add @polydb/prisma-generator
```

## Setup

### 1. Prisma Schema

```prisma
// schema.prisma
generator client {
  provider = "prisma-client-js"
}

generator polydb {
  provider = "@polydb/prisma-generator"
  output   = "./generated/polydb-client"
}

datasource db {
  provider = "polydb"
  url      = env("DATABASE_URL")
}

model User {
  id        Int      @id @default(autoincrement())
  email     String   @unique
  name      String?
  role      Role     @default(USER)
  createdAt DateTime @default(now()) @db.Timestamptz
  posts     Post[]
}

model Post {
  id        Int      @id @default(autoincrement())
  title     String
  content   String?
  userId    Int
  user      User     @relation(fields: [userId], references: [id], onDelete: Cascade)
  createdAt DateTime @default(now()) @db.Timestamptz
  @@index([userId])
}

enum Role {
  USER
  ADMIN
}
```

### 2. Generate Client

```bash
npx prisma generate
```

This generates:
- Standard Prisma Client in `node_modules/@prisma/client`
- PolyDB-enhanced client in `./generated/polydb-client`

### 3. Usage

```typescript
import { PolydbClient, polydbExtension } from './generated/polydb-client';
import { PrismaClient } from '@prisma/client';

// Option 1: Use PolyDB client directly
const polydb = new PolydbClient({ connectionString: process.env.DATABASE_URL });

const users = await polydb.user.findMany({
  where: { role: 'ADMIN' },
  include: { posts: true },
});

// Option 2: Extend Prisma Client with PolyDB features
const prisma = new PrismaClient().$extends(polydbExtension);

// Now you have both Prisma and PolyDB APIs
const user = await prisma.user.findUnique({ where: { email: 'admin@example.com' } });
const rawUsers = await prisma.polydb.helpers.queryRaw('SELECT * FROM users WHERE role = $1', ['ADMIN']);
```

## Supported Prisma Types

| Prisma Type | PolyDB Native Types | Notes |
|-------------|---------------------|-------|
| `String` | `@db.Text`, `@db.VarChar(n)`, `@db.Char(n)` | Default: `TEXT` |
| `Int` | `@db.SmallInt`, `@db.Integer`, `@db.BigInt` | Default: `INTEGER` |
| `BigInt` | `@db.BigInt` | |
| `Float` | `@db.Real`, `@db.DoublePrecision` | Default: `DOUBLE PRECISION` |
| `Decimal` | `@db.Decimal(p, s)` | Default: `NUMERIC(10,2)` |
| `Boolean` | (native) | |
| `DateTime` | `@db.Date`, `@db.Time`, `@db.Timestamp`, `@db.Timestamptz` | Default: `TIMESTAMPTZ` |
| `Json` | `@db.Json`, `@db.JsonB` | Default: `JSONB` |
| `Bytes` | `@db.ByteA` | |
| `Uuid` | `@db.Uuid` | Uses `gen_random_uuid()` |

## Introspection (`prisma db pull`)

```bash
npx prisma db pull
```

Connects to PolyDB and generates Prisma schema from existing database.

## Migrations (`prisma migrate dev`)

```bash
npx prisma migrate dev --name init
```

Generates PolyDB-compatible migration SQL.

## PolyDB-Specific Features

### Native Type Attributes

```prisma
model User {
  id        Int      @id @default(autoincrement())
  email     String   @unique @db.VarChar(255)
  name      String?  @db.Text
  data      Json     @db.JsonB
  createdAt DateTime @default(now()) @db.Timestamptz
  uuid      String   @unique @db.Uuid @default(uuid())
}
```

### Raw Queries

```typescript
// Raw SQL with PolyDB client
const results = await polydb.$queryRaw`SELECT * FROM users WHERE created_at > ${new Date()}`;

// Typed raw queries
interface UserCount { count: bigint }
const [{ count }] = await polydb.$queryRaw<UserCount[]>`
  SELECT COUNT(*) FROM users
`;
```

### Transaction Helpers

```typescript
await polydb.polydb.helpers.transaction(async (client) => {
  await client.user.create({ data: { email: 'a@b.com' } });
  await client.post.create({ data: { title: 'Hello', userId: 1 } });
});
```

## Requirements

- Node.js 18+
- Prisma 5.0+
- PolyDB with PostgreSQL wire protocol (P5.1)
- polydb-client npm package (P5.4)

## License

MIT