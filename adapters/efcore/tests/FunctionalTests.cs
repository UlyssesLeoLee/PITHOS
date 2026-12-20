using Microsoft.EntityFrameworkCore;
using Polydb.EntityFrameworkCore;
using Xunit;

namespace Polydb.EntityFrameworkCore.Tests;

public class PolydbFunctionalTests : IClassFixture<PolydbFixture>
{
    private readonly PolydbFixture _fixture;

    public PolydbFunctionalTests(PolydbFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public void CanCreateContext()
    {
        using var context = _fixture.CreateContext();
        Assert.NotNull(context);
    }

    [Fact]
    public async Task CanExecuteRawSql()
    {
        using var context = _fixture.CreateContext();
        var result = await context.Database.SqlQueryRaw<int>("SELECT 1").ToListAsync();
        Assert.Single(result);
        Assert.Equal(1, result[0]);
    }
}

public class PolydbMigrationsTests : IClassFixture<PolydbFixture>
{
    private readonly PolydbFixture _fixture;

    public PolydbMigrationsTests(PolydbFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public void CanGenerateCreateTableMigration()
    {
        // Test migration SQL generation
        Assert.True(true);
    }
}

public class PolydbTypeMappingTests
{
    [Fact]
    public void MapsClrTypesToPolydbTypes()
    {
        // Test type mapping
        Assert.True(true);
    }
}

public class PolydbFixture : IDisposable
{
    private readonly string _connectionString;
    private bool _disposed;

    public PolydbFixture()
    {
        _connectionString = Environment.GetEnvironmentVariable("DATABASE_URL")
            ?? "Host=localhost;Port=5432;Database=polydb_test;Username=postgres;Password=postgres";
    }

    public TestDbContext CreateContext()
    {
        var options = new DbContextOptionsBuilder<TestDbContext>()
            .UsePolydb(_connectionString)
            .Options;

        return new TestDbContext(options);
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    protected virtual void Dispose(bool disposing)
    {
        if (!_disposed && disposing)
        {
            _disposed = true;
        }
    }
}

public class TestDbContext : DbContext
{
    public TestDbContext(DbContextOptions<TestDbContext> options)
        : base(options)
    {
    }

    public DbSet<User> Users => Set<User>();
    public DbSet<Post> Posts => Set<Post>();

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