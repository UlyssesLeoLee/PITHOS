using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Infrastructure;
using System.Data.Common;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.Logging;

namespace Polydb.EntityFrameworkCore.Storage;

/// <summary>
/// PolyDB-specific relational connection.
/// </summary>
public class PolydbConnection : RelationalConnection
{
    private readonly PolydbOptionsExtension _options;

    public PolydbConnection(PolydbOptionsExtension options)
        : base(new RelationalConnectionDependencies(
            new Npgsql.NpgsqlConnection(),
            new DiagnosticsLogger<DbLoggerCategory.Database.Connection>(
                new LoggerFactory(),
                new LoggingOptions(),
                new DiagnosticListener("PolydbConnection")),
            options))
    {
        _options = options;
    }

    public PolydbConnection(RelationalConnectionDependencies dependencies)
        : base(dependencies)
    {
    }

    protected override DbConnection CreateDbConnection()
    {
        var connection = new Npgsql.NpgsqlConnection(_options.ConnectionString);
        
        // Configure PolyDB-specific connection settings
        if (_options.CommandTimeout.HasValue)
        {
            connection.DefaultTimeout = _options.CommandTimeout.Value;
        }

        return connection;
    }

    public override async Task OpenAsync(CancellationToken cancellationToken = default)
    {
        await base.OpenAsync(cancellationToken);
        
        // Set PolyDB-specific session parameters
        if (DbConnection is Npgsql.NpgsqlConnection npgsqlConnection)
        {
            using var cmd = npgsqlConnection.CreateCommand();
            cmd.CommandText = "SET timezone = 'UTC';";
            await cmd.ExecuteNonQueryAsync(cancellationToken);
        }
    }
}

/// <summary>
/// PolyDB-specific database creator.
/// </summary>
public class PolydbDatabaseCreator : RelationalDatabaseCreator
{
    public PolydbDatabaseCreator(RelationalDatabaseCreatorDependencies dependencies)
        : base(dependencies)
    {
    }

    public override bool Exists()
    {
        try
        {
            using var connection = CreateConnection();
            connection.Open();
            return true;
        }
        catch
        {
            return false;
        }
    }

    public override async Task<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            using var connection = CreateConnection();
            await connection.OpenAsync(cancellationToken);
            return true;
        }
        catch
        {
            return false;
        }
    }

    public override void Create()
    {
        // PolyDB databases are typically created externally
        // This would execute CREATE DATABASE if needed
        throw new NotSupportedException("Database creation not supported. Create database externally.");
    }

    public override async Task CreateAsync(CancellationToken cancellationToken = default)
    {
        throw new NotSupportedException("Database creation not supported. Create database externally.");
    }

    public override void Delete()
    {
        throw new NotSupportedException("Database deletion not supported. Delete database externally.");
    }

    public override async Task DeleteAsync(CancellationToken cancellationToken = default)
    {
        throw new NotSupportedException("Database deletion not supported. Delete database externally.");
    }
}