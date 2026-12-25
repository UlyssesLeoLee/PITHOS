using Microsoft.EntityFrameworkCore.Query;
using Microsoft.EntityFrameworkCore.Query.SqlExpressions;
using Microsoft.EntityFrameworkCore.Storage;
using System.Linq.Expressions;

namespace Polydb.EntityFrameworkCore;

/// <summary>
/// PolyDB-specific SQL generator for translating LINQ queries to SQL.
/// </summary>
public class PolydbSqlGenerator : SqlGenerator
{
    public PolydbSqlGenerator(SqlGeneratorDependencies dependencies)
        : base(dependencies)
    {
    }

    protected override void GenerateLimitOffset(SelectExpression selectExpression)
    {
        // PolyDB uses standard PostgreSQL LIMIT/OFFSET
        if (selectExpression.Limit != null)
        {
            Sql.Append("LIMIT ");
            Visit(selectExpression.Limit);
            Sql.AppendLine();
        }

        if (selectExpression.Offset != null)
        {
            Sql.Append("OFFSET ");
            Visit(selectExpression.Offset);
            Sql.AppendLine();
        }
    }

    protected override string GenerateReturningClause(string[] columns)
    {
        // PolyDB supports RETURNING clause for INSERT/UPDATE/DELETE
        if (columns.Length == 0)
        {
            return string.Empty;
        }

        return "RETURNING " + string.Join(", ", columns.Select(c => DelimitIdentifier(c)));
    }

    protected override void GenerateInsertOutputClause(
        InsertExpression insertExpression,
        IReadOnlyList<string> outputColumns)
    {
        // Use RETURNING instead of OUTPUT
        if (outputColumns.Count > 0)
        {
            Sql.Append(" RETURNING ");
            for (var i = 0; i < outputColumns.Count; i++)
            {
                if (i > 0)
                {
                    Sql.Append(", ");
                }
                Sql.Append(DelimitIdentifier(outputColumns[i]));
            }
        }
    }

    protected override void GenerateOnConflictClause(
        InsertExpression insertExpression,
        string? constraintName,
        IReadOnlyList<string> updateColumns)
    {
        // PolyDB supports ON CONFLICT (PostgreSQL upsert)
        Sql.Append(" ON CONFLICT");

        if (!string.IsNullOrEmpty(constraintName))
        {
            Sql.Append(" ON CONSTRAINT ").Append(DelimitIdentifier(constraintName));
        }

        if (updateColumns.Count > 0)
        {
            Sql.Append(" DO UPDATE SET ");
            for (var i = 0; i < updateColumns.Count; i++)
            {
                if (i > 0)
                {
                    Sql.Append(", ");
                }
                Sql.Append(DelimitIdentifier(updateColumns[i]))
                    .Append(" = EXCLUDED.")
                    .Append(DelimitIdentifier(updateColumns[i]));
            }
        }
        else
        {
            Sql.Append(" DO NOTHING");
        }
    }

    protected override Expression VisitSqlFunction(SqlFunctionExpression sqlFunctionExpression)
    {
        // Handle PolyDB-specific function translations
        return sqlFunctionExpression.Name switch
        {
            "GenRandomUuid" => GenerateGenRandomUuid(sqlFunctionExpression),
            "CurrentTimestamp" => GenerateCurrentTimestamp(sqlFunctionExpression),
            "CurrentDate" => GenerateCurrentDate(sqlFunctionExpression),
            _ => base.VisitSqlFunction(sqlFunctionExpression),
        };
    }

    private Expression GenerateGenRandomUuid(SqlFunctionExpression sqlFunctionExpression)
    {
        return new SqlFunctionExpression(
            "gen_random_uuid",
            sqlFunctionExpression.Type,
            sqlFunctionExpression.TypeMapping,
            Array.Empty<SqlExpression>(),
            sqlFunctionExpression.IsNullable,
            sqlFunctionExpression.PropagatesNullability,
            new[] { false });
    }

    private Expression GenerateCurrentTimestamp(SqlFunctionExpression sqlFunctionExpression)
    {
        return new SqlFunctionExpression(
            "now",
            sqlFunctionExpression.Type,
            sqlFunctionExpression.TypeMapping,
            Array.Empty<SqlExpression>(),
            sqlFunctionExpression.IsNullable,
            sqlFunctionExpression.PropagatesNullability,
            new[] { false });
    }

    private Expression GenerateCurrentDate(SqlFunctionExpression sqlFunctionExpression)
    {
        return new SqlFunctionExpression(
            "current_date",
            sqlFunctionExpression.Type,
            sqlFunctionExpression.TypeMapping,
            Array.Empty<SqlExpression>(),
            sqlFunctionExpression.IsNullable,
            sqlFunctionExpression.PropagatesNullability,
            new[] { false });
    }
}