using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;
using System.Linq.Expressions;

namespace Polydb.EntityFrameworkCore;

/// <summary>
/// PolyDB-specific query translation preprocessor factory.
/// </summary>
public class PolydbQueryTranslationPreprocessorFactory : IQueryTranslationPreprocessorFactory
{
    public QueryTranslationPreprocessor Create(QueryTranslationPreprocessorDependencies dependencies)
    {
        return new PolydbQueryTranslationPreprocessor(dependencies);
    }
}

/// <summary>
/// PolyDB-specific query translation preprocessor.
/// </summary>
public class PolydbQueryTranslationPreprocessor : QueryTranslationPreprocessor
{
    public PolydbQueryTranslationPreprocessor(QueryTranslationPreprocessorDependencies dependencies)
        : base(dependencies)
    {
    }

    protected override Expression Process(Expression query)
    {
        // Apply PolyDB-specific query transformations
        query = base.Process(query);
        
        // Add any PolyDB-specific rewrites here
        return query;
    }
}

/// <summary>
/// PolyDB-specific compiled query cache key generator.
/// </summary>
public class PolydbCompiledQueryCacheKeyGenerator : CompiledQueryCacheKeyGenerator
{
    public PolydbCompiledQueryCacheKeyGenerator(CompiledQueryCacheKeyGeneratorDependencies dependencies)
        : base(dependencies)
    {
    }

    protected override object GenerateCacheKey(Expression query, bool async)
    {
        // Include PolyDB-specific parameters in cache key
        var key = base.GenerateCacheKey(query, async);
        return (key, "Polydb");
    }
}