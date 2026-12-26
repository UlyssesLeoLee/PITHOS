# 22 ORM アダプタ設計書

## 概要

PolyDB のエコシステム統合のため、主要な ORM フレームワーク向けのアダプタを実装する。

| アダプタ | 言語/エコシステム | 優先度 | 公開先 |
|----------|-------------------|--------|--------|
| SQLAlchemy Dialect | Python | P1 | PyPI (`polydb-sqlalchemy`) |
| Diesel Backend | Rust | P1 | crates.io (`polydb-diesel`) |
| Prisma Generator | Node.js/TypeScript | P1 | npm (`@polydb/prisma-generator`) |
| Entity Framework Core Provider | C#/.NET | P1 | NuGet (`Polydb.EntityFrameworkCore`) |

## 依存関係

本タスクは以下の前提タスクが完了していることを必要とする：

- **P5.1**: PostgreSQL Wire Protocol Gateway (psql/pgAdmin/DBeaver 接続)
- **P5.2**: Python Driver (DB-API 2.0 + async)
- **P5.3**: Rust Driver (tokio + deadpool + TLS)
- **P5.4**: Node.js Driver (node-postgres 互換)
- **P3.5**: SQL Parser (ORM DDL/内省用)

現時点ではこれらの依存タスクが未完了のため、実装はスケルトンと設計文書の作成に留め、依存解消後に本実装へ移行する。

---

## 1. SQLAlchemy Dialect 設計

### 1.1 アーキテクチャ

```
polydb-sqlalchemy/
├── pyproject.toml
├── src/
│   └── polydb_sqlalchemy/
│       ├── __init__.py          # Entry point: dialect registration
│       ├── dialect.py           # PolydbDialect クラス
│       ├── execution_context.py # PolydbExecutionContext
│       ├── types.py             # 型マッピング (SQLAlchemy → PG wire)
│       ├── ddl.py               # DDL コンパイラ (CreateTable, DropTable, ...)
│       ├── reflection.py        # Inspector 実装
│       ├── sequences.py         # Sequence/Identity サポート
│       └── base.py              # 基底クラス・ユーティリティ
└── tests/
    ├── test_dialect.py
    ├── test_types.py
    ├── test_ddl.py
    ├── test_reflection.py
    └── test_integration.py      # 宣言的モデルでの統合テスト
```

### 1.2 型マッピング表

| SQLAlchemy 型 | PolyDB/PostgreSQL 型 | 備考 |
|---------------|----------------------|------|
| `Integer` | `INTEGER` | |
| `BigInteger` | `BIGINT` | |
| `SmallInteger` | `SMALLINT` | |
| `String(n)` | `VARCHAR(n)` | n=None は `TEXT` |
| `Text` | `TEXT` | |
| `Unicode(n)` | `VARCHAR(n)` | |
| `UnicodeText` | `TEXT` | |
| `Boolean` | `BOOLEAN` | |
| `Date` | `DATE` | |
| `DateTime` | `TIMESTAMP` | timezone=True なら `TIMESTAMPTZ` |
| `Time` | `TIME` | |
| `LargeBinary` | `BYTEA` | |
| `Float` | `REAL` | |
| `Numeric(p, s)` | `NUMERIC(p, s)` | |
| `UUID` | `UUID` | `uuid-ossp` または `gen_random_uuid()` |
| `JSON` | `JSONB` | |
| `ARRAY(item_type)` | `item_type[]` | PostgreSQL 配列 |
| `Enum` | `VARCHAR` + CHECK 制約 | ネイティブ ENUM は未サポート |

### 1.3 実装クラス

#### `PolydbDialect` (`dialect.py`)
```python
class PolydbDialect(default.DefaultDialect):
    name = "polydb"
    driver = "polydb"
    supports_sequences = True
    sequences_optional = False
    supports_identity_columns = True
    supports_native_enum = False
    supports_native_boolean = True
    
    # 必須メソッド
    def create_connect_args(self, url): ...
    def get_isolation_level_values(self, dbapi_connection): ...
    def set_isolation_level(self, dbapi_connection, level): ...
    def do_rollback(self, dbapi_connection): ...
    def do_commit(self, dbapi_connection): ...
```

#### `PolydbExecutionContext` (`execution_context.py`)
```python
class PolydbExecutionContext(default.DefaultExecutionContext):
    def fire_sequence(self, seq, type_): ...
    def get_lastrowid(self): ...
    def get_result_proxy(self): ...
```

#### 登録エントリポイント (`__init__.py`)
```python
# setup.cfg / pyproject.toml で以下を登録
# [project.entry-points."sqlalchemy.dialects"]
# polydb = polydb_sqlalchemy.dialect:PolydbDialect
```

---

## 2. Diesel Backend 設計

### 2.1 アーキテクチャ

```
polydb-diesel/
├── Cargo.toml
├── src/
│   ├── lib.rs                    # pub use backend::*; pub use connection::*; etc.
│   ├── backend.rs                # PolydbBackend 構造体 + Backend trait 実装
│   ├── connection.rs             # PolydbConnection (P5.3 ドライバ使用)
│   ├── query_builder.rs          # QueryBuilder 実装
│   ├── types.rs                  # SqlType マッピング
│   ├── expression_methods.rs     # Diesel 式メソッド拡張
│   ├── migration.rs              # Migration 支援
│   └── derive/                   # proc-macro クレート (polydb-diesel-derive)
│       ├── Cargo.toml
│       └── src/lib.rs
├── tests/
│   ├── test_connection.rs
│   ├── test_query_builder.rs
│   ├── test_types.rs
│   └── test_migration.rs
└── examples/
    └── basic_usage.rs
```

### 2.2 Backend Trait 実装 (`backend.rs`)

```rust
#[derive(Debug, Clone, Copy, Default)]
pub struct PolydbBackend;

impl Backend for PolydbBackend {
    type QueryBuilder = PolydbQueryBuilder;
    type RawValue<'a> = PolydbRawValue<'a>;
    type BindCollector = RawBytesBindCollector<PolydbBackend>;
    
    fn type_metadata(_: &Self::TypeMetadata) -> Option<&'static str> { None }
}

// 型システム
diesel::sql_types::SqlType 実装:
- Integer -> diesel::sql_types::Integer
- BigInt -> diesel::sql_types::BigInt
- Text -> diesel::sql_types::Text
- Bool -> diesel::sql_types::Bool
- Timestamp -> diesel::sql_types::Timestamp
- Timestamptz -> diesel::sql_types::Timestamptz
- Uuid -> diesel::sql_types::Uuid
- Jsonb -> diesel::sql_types::Jsonb
- Array<ST> -> diesel::sql_types::Array<ST>
```

### 2.3 Connection 実装 (`connection.rs`)

```rust
pub struct PolydbConnection {
    client: polydb_client::Client,  // P5.3 ドライバ
    transaction_depth: u32,
}

impl Connection for PolydbConnection {
    fn execute(&mut self, query: &str) -> QueryResult<usize> { ... }
    fn query_by_index<T, U>(&mut self, source: T) -> QueryResult<Vec<U>> 
    where T: AsQuery, U: Queryable<ST, PolydbBackend> { ... }
    fn transaction_state(&mut self) -> &mut TransactionState<PolydbBackend> { ... }
}
```

### 2.4 公開設定 (`Cargo.toml`)

```toml
[package]
name = "polydb-diesel"
version = "0.1.0"
edition = "2021"
repository = "https://github.com/polydb/polydb"
categories = ["database", "orm"]
keywords = ["diesel", "orm", "polydb", "postgresql"]

[dependencies]
diesel = { version = "2.2", features = ["postgres", "chrono", "uuid", "serde_json", "r2d2"] }
polydb-client = { path = "../../../polydb-client" }  # P5.3
chrono = { version = "0.4", features = ["serde"] }
uuid = { version = "1.0", features = ["serde", "v4"] }
serde_json = "1.0"

[lib]
proc-macro = false
```

---

## 3. Prisma Generator 設計

### 3.1 アーキテクチャ

```
@polydb/prisma-generator/
├── package.json
├── tsconfig.json
├── src/
│   ├── index.ts                    # エントリポイント
│   ├── generator.ts                # Prisma Generator クラス
│   ├── introspection.ts            # `prisma db pull` 実装
│   ├── migration.ts                # `prisma migrate dev` 互換 SQL 生成
│   ├── type_mapping.ts             # Prisma スカラー型 → PolyDB 型
│   ├── datamodel.ts                # データモデル変換
│   └── utils.ts
├── templates/
│   ├── client.ts.hbs               # クライアント生成テンプレート
│   └── runtime.ts                  # ランタイムヘルパー
├── tests/
│   ├── test_introspection.test.ts
│   ├── test_migration.test.ts
│   ├── test_generation.test.ts
│   └── integration.test.ts
└── prisma/
    └── schema.prisma               # テスト用スキーマ
```

### 3.2 型マッピング表

| Prisma スカラー型 | PolyDB/PostgreSQL 型 | 備考 |
|-------------------|----------------------|------|
| `String` | `TEXT` / `VARCHAR(n)` | `@db.VarChar(n)` で制御 |
| `Boolean` | `BOOLEAN` | |
| `Int` | `INTEGER` | |
| `BigInt` | `BIGINT` | |
| `Float` | `DOUBLE PRECISION` | |
| `Decimal` | `NUMERIC(p, s)` | `@db.Decimal(p, s)` |
| `DateTime` | `TIMESTAMPTZ` | UTC 保存 |
| `Json` | `JSONB` | |
| `Bytes` | `BYTEA` | |
| `UUID` | `UUID` | `@default(uuid())` |
| `Enum` | `VARCHAR` + CHECK | ネイティブ ENUM 非対応 |

### 3.3 実装ポイント

#### Data Source Connector (`generator.ts`)
```typescript
export class PolydbGenerator extends Generator {
  getProviderName(): string { return 'polydb'; }
  
  async generate(options: GenerateOptions): Promise<GenerateResult> {
    // 1. データモデル解析
    // 2. 型マッピング適用
    // 3. クライアントコード生成 (templates/client.ts.hbs)
    // 4. ランタイム生成
  }
}
```

#### Introspection (`introspection.ts`)
```typescript
export async function introspect(connectionString: string): Promise<IntrospectionResult> {
  // 1. PG wire protocol 経由で接続 (P5.1/P5.4)
  // 2. information_schema / pg_catalog からスキーマ取得
  // 3. Prisma データモデルに変換
  // 4. 制約・インデックス・外部キーも反映
}
```

#### Migration (`migration.ts`)
```typescript
export function generateMigration(
  from: Datamodel, 
  to: Datamodel
): MigrationSteps {
  // 差分検出 → PolyDB 互換 SQL 生成
  // CREATE TABLE, ALTER TABLE, CREATE INDEX, etc.
}
```

### 3.4 公開設定 (`package.json`)

```json
{
  "name": "@polydb/prisma-generator",
  "version": "0.1.0",
  "main": "dist/index.js",
  "types": "dist/index.d.ts",
  "bin": { "prisma-generator-polydb": "dist/index.js" },
  "prisma": { "generator": "dist/index.js" },
  "scripts": {
    "build": "tsc",
    "test": "jest",
    "prepublishOnly": "npm run build"
  },
  "peerDependencies": { "prisma": "^5.0.0" },
  "devDependencies": { "@prisma/generator-helper": "^5.0.0", "typescript": "^5.0.0", "jest": "^29.0.0" }
}
```

---

## 4. Entity Framework Core Provider 設計

### 4.1 アーキテクチャ

```
Polydb.EntityFrameworkCore/
├── Polydb.EntityFrameworkCore.csproj
├── src/
│   ├── PolydbDbContextOptionsExtensions.cs  # UsePolydb()
│   ├── PolydbDatabaseProviderServices.cs    # IDatabaseProviderServices
│   ├── PolydbQueryTranslationPreprocessor.cs
│   ├── PolydbSqlGenerator.cs                # LINQ → SQL 変換
│   ├── PolydbTypeMappingSource.cs           # 型マッピング
│   ├── PolydbValueConverterSelector.cs      # ValueConverter
│   ├── Migrations/
│   │   ├── PolydbMigrationsAssembly.cs
│   │   ├── PolydbMigrationsSqlGenerator.cs  # Migration SQL 生成
│   │   └── PolydbHistoryRepository.cs       # __EFMigrationsHistory
│   ├── Storage/
│   │   ├── PolydbConnection.cs              # DbConnection 実装
│   │   ├── PolydbCommand.cs                 # DbCommand 実装
│   │   └── PolydbDataReader.cs              # DbDataReader 実装
│   └── Utilities/
│       └── PolydbStrings.cs
├── tests/
│   ├── PolydbFunctionalTests.cs
│   ├── PolydbMigrationsTests.cs
│   └── PolydbTypeMappingTests.cs
└── README.md
```

### 4.2 型マッピング表

| CLR 型 | EF Core 型 | PolyDB/PostgreSQL 型 | ValueConverter |
|--------|------------|----------------------|----------------|
| `int` | `int` | `INTEGER` | - |
| `long` | `long` | `BIGINT` | - |
| `short` | `short` | `SMALLINT` | - |
| `string` | `string` | `TEXT` / `VARCHAR(n)` | `HasMaxLength` |
| `bool` | `bool` | `BOOLEAN` | - |
| `DateTime` | `DateTime` | `TIMESTAMPTZ` | UTC 正規化 |
| `DateTimeOffset` | `DateTimeOffset` | `TIMESTAMPTZ` | - |
| `Guid` | `Guid` | `UUID` | - |
| `byte[]` | `byte[]` | `BYTEA` | - |
| `decimal` | `decimal` | `NUMERIC(p, s)` | `HasPrecision` |
| `double` | `double` | `DOUBLE PRECISION` | - |
| `float` | `float` | `REAL` | - |
| `JsonDocument` / `JObject` | `object` | `JSONB` | Newtonsoft/STJ converter |

### 4.3 実装クラス

#### `UsePolydb` 拡張メソッド
```csharp
public static class PolydbDbContextOptionsExtensions
{
    public static DbContextOptionsBuilder UsePolydb(
        this DbContextOptionsBuilder optionsBuilder,
        string connectionString,
        Action<PolydbDbContextOptionsBuilder>? optionsAction = null)
    {
        var extension = new PolydbOptionsExtension { ConnectionString = connectionString };
        optionsAction?.Invoke(new PolydbDbContextOptionsBuilder(extension));
        return optionsBuilder.AddExtension(extension);
    }
}
```

#### `PolydbSqlGenerator` - LINQ 翻訳
```csharp
public class PolydbSqlGenerator : SqlGenerator
{
    // PostgreSQL 互換の SQL 生成
    // LIMIT/OFFSET, RETURNING, UPSERT (ON CONFLICT), etc.
    protected override void GenerateLimitOffset(SelectExpression selectExpression) { ... }
    protected override string GenerateReturningClause(string[] columns) { ... }
}
```

#### Migration SQL Generator
```csharp
public class PolydbMigrationsSqlGenerator : MigrationsSqlGenerator
{
    protected override void Generate(MigrationOperation operation, IModel model, MigrationCommandListBuilder builder)
    {
        // CREATE TABLE, ALTER TABLE, CREATE INDEX, etc.
        // PolyDB 固有の制約・型対応
    }
}
```

### 4.4 公開設定 (`.csproj`)

```xml
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net8.0</TargetFramework>
    <PackageId>Polydb.EntityFrameworkCore</PackageId>
    <Version>0.1.0</Version>
    <Authors>PolyDB Team</Authors>
    <Description>Entity Framework Core provider for PolyDB</Description>
    <PackageTags>efcore;entity-framework;polydb;postgresql;orm</PackageTags>
    <RepositoryUrl>https://github.com/polydb/polydb</RepositoryUrl>
  </PropertyGroup>
  
  <ItemGroup>
    <PackageReference Include="Microsoft.EntityFrameworkCore" Version="8.0.*" />
    <PackageReference Include="Microsoft.EntityFrameworkCore.Relational" Version="8.0.*" />
    <PackageReference Include="Npgsql" Version="8.0.*" />  <!-- PG wire protocol 互換用 -->
    <PackageReference Include="Polydb.Client" Version="0.1.*" />  <!-- P5.3 相当 -->
  </ItemGroup>
</Project>
```

---

## 5. 共通設計方針

### 5.1 バージョニング戦略

- すべてのアダプタは `0.1.x` で開始 (pre-1.0)
- PolyDB 本体のマイナーバージョンと連動させる
- 破壊的変更はマイナーバージョンで、パッチバージョンで修正

### 5.2 テスト戦略

| レベル | 内容 | 実行タイミング |
|--------|------|----------------|
| 単体テスト | 型マッピング、SQL 生成、コンパイラロジック | CI 毎回 |
| 統合テスト | 実データベース接続での CRUD、マイグレーション | CI 毎回 (PG Gateway 起動) |
| E2E テスト | 宣言的モデル・LINQ・Prisma Client 実使用シナリオ | 夜間/リリース前 |
| 互換性テスト | 既存 ORM エコシステムツール (Alembic, Diesel CLI, Prisma CLI, EF Tools) との連携 | リリース前 |

### 5.3 CI/CD パイプライン

```yaml
# .github/workflows/orm-adapters.yml
jobs:
  sqlalchemy:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
      - run: pip install -e ./adapters/sqlalchemy
      - run: pytest adapters/sqlalchemy/tests/
  
  diesel:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - run: cargo test --manifest-path adapters/diesel/Cargo.toml
  
  prisma:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-node@v4
      - run: npm ci --prefix adapters/prisma
      - run: npm test --prefix adapters/prisma
  
  efcore:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-dotnet@v4
      - run: dotnet test adapters/efcore/Polydb.EntityFrameworkCore.sln
```

---

## 6. 実装ロードマップ

### Phase 1: 設計完了・スケルトン作成 (現在)
- [x] 設計書作成 (本ドキュメント)
- [ ] 各アダプタのプロジェクトスケルトン作成
- [ ] CI/CD パイプライン雛形作成

### Phase 2: 依存タスク完了待ち・並行準備
- [ ] P5.1 (PG Wire) 完了 → 接続テスト実装
- [ ] P5.2/P5.3/P5.4 (各言語ドライバ) 完了 → 接続層実装
- [ ] P3.5 (SQL Parser) 完了 → DDL/内省実装

### Phase 3: 本実装 (依存解消後)
- [ ] SQLAlchemy: Dialect + ExecutionContext + Type Compilation + DDL + Reflection
- [ ] Diesel: Backend + Connection + QueryBuilder + Types + Migration
- [ ] Prisma: Generator + Introspection + Migration + Client Generation
- [ ] EF Core: Provider + UsePolydb + LINQ Translation + Migrations + ValueConverters

### Phase 4: 統合テスト・リリース
- [ ] 4アダプタ全てで Acceptance Criteria 充足確認
- [ ] パッケージ公開 (PyPI, crates.io, npm, NuGet)
- [ ] ドキュメント・サンプルコード整備

---

## 7. リスクと対策

| リスク | 影響度 | 発生確率 | 対策 |
|--------|--------|----------|------|
| PG Wire Protocol 実装遅延 | 高 | 高 | モックドライバでインターフェース先行実装 |
| SQL Parser (P3.5) 遅延 | 中 | 中 | 簡易パーサで代替、後で置換 |
| ORM 固有の制約 (EF Core の複雑な LINQ 翻訳等) | 中 | 中 | 段階的実装、未対応機能は明示的にドキュメント化 |
| 型システムの不一致 (Rust Diesel の SqlType 等) | 低 | 低 | 事前の型マッピング表で合意形成 |

---

## 8. 承認記録

| 役割 | 氏名 | 承認日 | 版 |
|------|------|--------|-----|
| Architect | | | 0.1 |
| Engineer | | | 0.1 |
| QA | | | 0.1 |

---

*本設計書は ULYS-355 (P5.5: ORM Adapters) の実装指針として機能する。依存タスクの進捗に応じて適宜更新する。*