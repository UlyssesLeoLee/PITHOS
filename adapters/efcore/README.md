# Polydb.EntityFrameworkCore

Entity Framework Core provider for PolyDB database - enables using EF Core with PolyDB.

## Installation

```bash
dotnet add package Polydb.EntityFrameworkCore
```

Or via PackageReference in `.csproj`:

```xml
<PackageReference Include="Polydb.EntityFrameworkCore" Version="0.1.0" />
```

## Setup

### 1. Configure DbContext

```csharp
using Microsoft.EntityFrameworkCore;
using Polydb.EntityFrameworkCore;

public class AppDbContext : DbContext
{
    public DbSet<User> Users => Set<User>();
    public DbSet<Post> Posts => Set<Post>();

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        optionsBuilder.UsePolydb("Host=localhost;Port=5432;Database=polydb;Username=postgres;Password=postgres");
    }

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<User>(entity =>
        {
            entity.ToTable("users");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).ValueGeneratedOnAdd();
            entity.Property(e => e.Email).IsRequired().HasMaxLength(255);
            entity.Property(e => e.Name).HasMaxLength(200);
            entity.Property(e => e.CreatedAt).HasColumnType("timestamptz");
            entity.HasIndex(e => e.Email).IsUnique();
        });

        modelBuilder.Entity<Post>(entity =>
        {
            entity.ToTable("posts");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Id).ValueGeneratedOnAdd();
            entity.Property(e => e.Title).IsRequired().HasMaxLength(200);
            entity.Property(e => e.Content).HasColumnType("text");
            entity.HasOne(e => e.User)
                .WithMany(u => u.Posts)
                .HasForeignKey(e => e.UserId);
        });
    }
}

public class User
{
    public int Id { get; set; }
    public string Email { get; set; } = null!;
    public string? Name { get; set; }
    public DateTime CreatedAt { get; set; }
    public List<Post> Posts { get; set; } = new();
}

public class Post
{
    public int Id { get; set; }
    public string Title { get; set; } = null!;
    public string? Content { get; set; }
    public int UserId { get; set; }
    public User User { get; set; } = null!;
}
```

### 2. Usage

```csharp
using var context = new AppDbContext();

// Create
var user = new User { Email = "john@example.com", Name = "John Doe" };
context.Users.Add(user);
await context.SaveChangesAsync();

// Read
var users = await context.Users
    .Where(u => u.Name != null)
    .Include(u => u.Posts)
    .ToListAsync();

var user = await context.Users.FindAsync(1);

// Update
user.Name = "John Updated";
await context.SaveChangesAsync();

// Delete
context.Users.Remove(user);
await context.SaveChangesAsync();
```

## PolyDB-Specific Features

### Connection String Options

```csharp
optionsBuilder.UsePolydb(connectionString, options =>
{
    options.CommandTimeout(30);                    // Command timeout in seconds
    options.EnableRetryOnFailure(                  // Retry on transient failures
        maxRetryCount: 6,
        maxRetryDelay: TimeSpan.FromSeconds(30));
    options.MigrationsAssembly("MyMigrations");    // Migration assembly
    options.MigrationsHistoryTable("__EFMigrationsHistory", "public");
    options.DefaultSchema("public");               // Default schema
    options.UseNetTopologySuite();                 // Spatial data support
});
```

### Native Type Mapping

```csharp
// Use PolyDB/PostgreSQL native types
entity.Property(e => e.Data).HasColumnType("jsonb");
entity.Property(e => e.Tags).HasColumnType("text[]");
entity.Property(e => e.Uuid).HasColumnType("uuid");
entity.Property(e => e.CreatedAt).HasColumnType("timestamptz");
```

### Raw SQL

```csharp
// Raw SQL queries
var users = await context.Users
    .FromSqlRaw("SELECT * FROM users WHERE created_at > {0}", DateTime.UtcNow.AddDays(-7))
    .ToListAsync();

// Raw SQL commands
await context.Database.ExecuteSqlRawAsync("UPDATE users SET name = {0} WHERE id = {1}", "New Name", 1);

// Stored procedures
var result = await context.Database
    .SqlQueryRaw<int>("SELECT count_users()")
    .ToListAsync();
```

### Migrations

```bash
# Add migration
dotnet ef migrations add InitialCreate --project MyProject --context AppDbContext

# Apply migrations
dotnet ef database update --project MyProject --context AppDbContext

# Generate SQL script
dotnet ef migrations script --project MyProject --context AppDbContext
```

## Supported Types

| CLR Type | EF Core Type | PolyDB Type | Notes |
|----------|--------------|-------------|-------|
| `bool` | `bool` | `BOOLEAN` | |
| `short` | `short` | `SMALLINT` | |
| `int` | `int` | `INTEGER` | Identity support |
| `long` | `long` | `BIGINT` | Identity support |
| `float` | `float` | `REAL` | |
| `double` | `double` | `DOUBLE PRECISION` | |
| `decimal` | `decimal` | `NUMERIC(p,s)` | Precision via `HasPrecision` |
| `string` | `string` | `TEXT`/`VARCHAR(n)` | MaxLength via `HasMaxLength` |
| `byte[]` | `byte[]` | `BYTEA` | |
| `DateTime` | `DateTime` | `TIMESTAMPTZ` | UTC normalized |
| `DateTimeOffset` | `DateTimeOffset` | `TIMESTAMPTZ` | |
| `TimeSpan` | `TimeSpan` | `INTERVAL` | |
| `Guid` | `Guid` | `UUID` | `gen_random_uuid()` default |
| `JsonDocument` | `object` | `JSONB` | Requires converter |
| `JObject` | `object` | `JSONB` | Requires converter |
| `Enum` | `Enum` | `INTEGER`/`VARCHAR` | Converter auto-selected |

## Value Converters

The provider automatically registers converters for:

- `System.Text.Json.JsonDocument` ↔ `string` (JSONB)
- `Newtonsoft.Json.Linq.JObject` ↔ `string` (JSONB)
- `Newtonsoft.Json.Linq.JToken` ↔ `string` (JSONB)
- `DateTimeOffset` ↔ `DateTime` (TIMESTAMPTZ)
- `Enum` ↔ `int`/`string` (based on underlying type)
- `TimeOnly` ↔ `TimeSpan` (TIME)
- `DateOnly` ↔ `DateTime` (DATE)

## Requirements

- .NET 8.0+
- Entity Framework Core 8.0+
- Npgsql 8.0+ (for PostgreSQL wire protocol compatibility)
- PolyDB with PostgreSQL wire protocol (P5.1)
- Polydb.Client 0.1+ (P5.3 equivalent)

## License

MIT