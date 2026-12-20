using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;

namespace Polydb.EntityFrameworkCore;

/// <summary>
/// Extension methods for configuring PolyDB database provider.
/// </summary>
public static class PolydbDbContextOptionsExtensions
{
    /// <summary>
    /// Configures the context to connect to a PolyDB database.
    /// </summary>
    /// <param name="optionsBuilder">The options builder.</param>
    /// <param name="connectionString">The connection string to the PolyDB database.</param>
    /// <param name="optionsAction">Optional action to configure PolyDB-specific options.</param>
    /// <returns>The options builder for chaining.</param>
    public static DbContextOptionsBuilder UsePolydb(
        this DbContextOptionsBuilder optionsBuilder,
        string connectionString,
        Action<PolydbDbContextOptionsBuilder>? optionsAction = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(connectionString, nameof(connectionString));

        var extension = new PolydbOptionsExtension
        {
            ConnectionString = connectionString,
        };

        if (optionsAction != null)
        {
            var builder = new PolydbDbContextOptionsBuilder(extension);
            optionsAction(builder);
        }

        return optionsBuilder.AddExtension(extension);
    }

    /// <summary>
    /// Configures the context to connect to a PolyDB database using a connection string name.
    /// </summary>
    /// <param name="optionsBuilder">The options builder.</param>
    /// <param name="connectionStringName">The name of the connection string in configuration.</param>
    /// <param name="optionsAction">Optional action to configure PolyDB-specific options.</param>
    /// <returns>The options builder for chaining.</param>
    public static DbContextOptionsBuilder UsePolydb(
        this DbContextOptionsBuilder optionsBuilder,
        string connectionStringName,
        Action<PolydbDbContextOptionsBuilder>? optionsAction = null)
    {
        // This would typically read from IConfiguration
        // For now, throw not implemented
        throw new NotImplementedException("Use IConfiguration binding instead");
    }
}

/// <summary>
/// Builder for PolyDB-specific context options.
/// </summary>
public class PolydbDbContextOptionsBuilder
{
    private readonly PolydbOptionsExtension _extension;

    public PolydbDbContextOptionsBuilder(PolydbOptionsExtension extension)
    {
        _extension = extension;
    }

    /// <summary>
    /// Sets the command timeout in seconds.
    /// </summary>
    public PolydbDbContextOptionsBuilder CommandTimeout(int timeout)
    {
        _extension.CommandTimeout = timeout;
        return this;
    }

    /// <summary>
    /// Enables or disables retry on failure.
    /// </summary>
    public PolydbDbContextOptionsBuilder EnableRetryOnFailure(
        bool enabled = true,
        int maxRetryCount = 6,
        TimeSpan? maxRetryDelay = null,
        IEnumerable<int>? errorCodesToAdd = null)
    {
        _extension.RetryEnabled = enabled;
        _extension.MaxRetryCount = maxRetryCount;
        _extension.MaxRetryDelay = maxRetryDelay ?? TimeSpan.FromSeconds(30);
        return this;
    }

    /// <summary>
    /// Sets the migration assembly.
    /// </summary>
    public PolydbDbContextOptionsBuilder MigrationsAssembly(string assemblyName)
    {
        _extension.MigrationsAssembly = assemblyName;
        return this;
    }

    /// <summary>
    /// Sets the migration history table name.
    /// </summary>
    public PolydbDbContextOptionsBuilder MigrationsHistoryTable(
        string tableName,
        string? schema = null)
    {
        _extension.MigrationsHistoryTableName = tableName;
        _extension.MigrationsHistoryTableSchema = schema;
        return this;
    }

    /// <summary>
    /// Configures the provider to use NET Topology Suite for spatial data.
    /// </summary>
    public PolydbDbContextOptionsBuilder UseNetTopologySuite()
    {
        _extension.UseNetTopologySuite = true;
        return this;
    }

    /// <summary>
    /// Sets the default schema for database objects.
    /// </summary>
    public PolydbDbContextOptionsBuilder DefaultSchema(string schema)
    {
        _extension.DefaultSchema = schema;
        return this;
    }
}

/// <summary>
/// PolyDB-specific options extension.
/// </summary>
public class PolydbOptionsExtension : IDbContextOptionsExtension
{
    public string? ConnectionString { get; set; }
    public int? CommandTimeout { get; set; }
    public bool RetryEnabled { get; set; } = true;
    public int MaxRetryCount { get; set; } = 6;
    public TimeSpan MaxRetryDelay { get; set; } = TimeSpan.FromSeconds(30);
    public string? MigrationsAssembly { get; set; }
    public string MigrationsHistoryTableName { get; set; } = "__EFMigrationsHistory";
    public string? MigrationsHistoryTableSchema { get; set; }
    public bool UseNetTopologySuite { get; set; } = false;
    public string? DefaultSchema { get; set; } = "public";

    public void ApplyServices(IServiceCollection services)
    {
        // Register PolyDB-specific services
        services.AddSingleton<IRelationalConnection>(sp => new PolydbConnection(this));
        // Additional services would be registered here
    }

    public void Validate(IDbContextOptions options)
    {
        if (string.IsNullOrEmpty(ConnectionString))
        {
            throw new InvalidOperationException("Connection string must be provided for PolyDB provider.");
        }
    }

    public string LogFragment => $"PolyDB: {ConnectionString?.MaskCredentials() ?? "<none>"}";

    public bool Equals(IDbContextOptionsExtension? other)
    {
        return other is PolydbOptionsExtension ext && ext.ConnectionString == ConnectionString;
    }

    public int GetHashCode()
    {
        return ConnectionString?.GetHashCode() ?? 0;
    }
}

file static class StringExtensions
{
    public static string? MaskCredentials(this string connectionString)
    {
        if (string.IsNullOrEmpty(connectionString))
            return connectionString;

        // Simple masking for password in connection string
        var builder = new Npgsql.NpgsqlConnectionStringBuilder(connectionString);
        if (!string.IsNullOrEmpty(builder.Password))
        {
            builder.Password = "****";
        }
        return builder.ToString();
    }
}