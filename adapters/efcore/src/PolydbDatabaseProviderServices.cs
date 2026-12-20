using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Microsoft.Extensions.DependencyInjection;

namespace Polydb.EntityFrameworkCore;

/// <summary>
/// PolyDB database provider services.
/// </summary>
public class PolydbDatabaseProviderServices : DatabaseProviderServices
{
    public PolydbDatabaseProviderServices(
        IServiceProvider serviceProvider,
        IDiagnosticsLogger<DbLoggerCategory.Infrastructure> logger)
        : base(serviceProvider, logger)
    {
    }

    protected override void RegisterServices(IServiceCollection serviceCollection)
    {
        base.RegisterServices(serviceCollection);

        // Register PolyDB-specific services
        serviceCollection.AddSingleton<IRelationalConnection, PolydbConnection>();
        serviceCollection.AddSingleton<ISqlGenerator, PolydbSqlGenerator>();
        serviceCollection.AddSingleton<IRelationalTypeMappingSource, PolydbTypeMappingSource>();
        serviceCollection.AddSingleton<IValueConverterSelector, PolydbValueConverterSelector>();
        serviceCollection.AddSingleton<IMigrationsAssembly, PolydbMigrationsAssembly>();
        serviceCollection.AddSingleton<IMigrationsSqlGenerator, PolydbMigrationsSqlGenerator>();
        serviceCollection.AddSingleton<IHistoryRepository, PolydbHistoryRepository>();
        serviceCollection.AddSingleton<IRelationalDatabaseCreator, PolydbDatabaseCreator>();
        serviceCollection.AddSingleton<IQueryTranslationPreprocessorFactory, PolydbQueryTranslationPreprocessorFactory>();
        serviceCollection.AddSingleton<ICompiledQueryCacheKeyGenerator, PolydbCompiledQueryCacheKeyGenerator>();
    }
}