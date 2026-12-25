using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Microsoft.EntityFrameworkCore.Metadata;
using System.Data.Common;

namespace Polydb.EntityFrameworkCore;

/// <summary>
/// PolyDB-specific type mapping source.
/// </summary>
public class PolydbTypeMappingSource : RelationalTypeMappingSource
{
    private readonly PolydbTypeMappingSourceDependencies _dependencies;
    private readonly RelationalTypeMappingSourceDependencies _relationalDependencies;

    public PolydbTypeMappingSource(
        PolydbTypeMappingSourceDependencies dependencies,
        RelationalTypeMappingSourceDependencies relationalDependencies)
        : base(relationalDependencies)
    {
        _dependencies = dependencies;
        _relationalDependencies = relationalDependencies;
    }

    protected override RelationalTypeMapping FindMapping(in TypeMappingInfo mappingInfo)
    {
        var clrType = mappingInfo.ClrType;
        var storeTypeName = mappingInfo.StoreTypeName;
        var storeTypeNameBase = mappingInfo.StoreTypeNameBase;

        // Handle CLR type to PolyDB type mapping
        if (clrType != null)
        {
            var mapping = FindClrTypeMapping(clrType, storeTypeName, storeTypeNameBase);
            if (mapping != null)
            {
                return mapping;
            }
        }

        // Handle store type name mapping
        if (!string.IsNullOrEmpty(storeTypeName))
        {
            var mapping = FindStoreTypeMapping(storeTypeName, storeTypeNameBase);
            if (mapping != null)
            {
                return mapping;
            }
        }

        return base.FindMapping(mappingInfo);
    }

    private RelationalTypeMapping? FindClrTypeMapping(Type clrType, string? storeTypeName, string? storeTypeNameBase)
    {
        // Nullable handling
        var underlyingType = Nullable.GetUnderlyingType(clrType);
        if (underlyingType != null)
        {
            var mapping = FindClrTypeMapping(underlyingType, storeTypeName, storeTypeNameBase);
            return mapping?.Clone(mapping.StoreType, null, clrType);
        }

        // Enum handling
        if (clrType.IsEnum)
        {
            var underlyingEnumType = Enum.GetUnderlyingType(clrType);
            var mapping = FindClrTypeMapping(underlyingEnumType, storeTypeName, storeTypeNameBase);
            return mapping?.Clone(mapping.StoreType, null, clrType);
        }

        // Map CLR types to PolyDB/PostgreSQL types
        return Type.GetTypeCode(clrType) switch
        {
            TypeCode.Boolean => GetMapping("boolean", clrType),
            TypeCode.SByte => GetMapping("smallint", clrType),
            TypeCode.Byte => GetMapping("smallint", clrType),
            TypeCode.Int16 => GetMapping("smallint", clrType),
            TypeCode.UInt16 => GetMapping("integer", clrType),
            TypeCode.Int32 => GetMapping("integer", clrType),
            TypeCode.UInt32 => GetMapping("bigint", clrType),
            TypeCode.Int64 => GetMapping("bigint", clrType),
            TypeCode.UInt64 => GetMapping("numeric", clrType),
            TypeCode.Single => GetMapping("real", clrType),
            TypeCode.Double => GetMapping("double precision", clrType),
            TypeCode.Decimal => GetMapping("numeric", clrType),
            TypeCode.String => GetMapping(storeTypeName ?? "text", clrType),
            TypeCode.DateTime => GetMapping("timestamptz", clrType),
            _ when clrType == typeof(Guid) => GetMapping("uuid", clrType),
            _ when clrType == typeof(DateTimeOffset) => GetMapping("timestamptz", clrType),
            _ when clrType == typeof(TimeSpan) => GetMapping("interval", clrType),
            _ when clrType == typeof(byte[]) => GetMapping("bytea", clrType),
            _ when clrType == typeof(System.Text.Json.JsonDocument) => GetMapping("jsonb", clrType),
            _ when clrType == typeof(Newtonsoft.Json.Linq.JObject) => GetMapping("jsonb", clrType),
            _ when clrType == typeof(Newtonsoft.Json.Linq.JToken) => GetMapping("jsonb", clrType),
            _ => null,
        };
    }

    private RelationalTypeMapping? FindStoreTypeMapping(string storeTypeName, string? storeTypeNameBase)
    {
        var normalizedType = storeTypeName.ToLowerInvariant();

        return normalizedType switch
        {
            "bool" or "boolean" => GetMapping("boolean", typeof(bool)),
            "int2" or "smallint" => GetMapping("smallint", typeof(short)),
            "int4" or "integer" => GetMapping("integer", typeof(int)),
            "int8" or "bigint" => GetMapping("bigint", typeof(long)),
            "float4" or "real" => GetMapping("real", typeof(float)),
            "float8" or "double precision" => GetMapping("double precision", typeof(double)),
            "numeric" or "decimal" => GetMapping("numeric", typeof(decimal)),
            "char" or "bpchar" => GetMapping("char", typeof(string)),
            "varchar" => GetMapping("varchar", typeof(string)),
            "text" => GetMapping("text", typeof(string)),
            "bytea" => GetMapping("bytea", typeof(byte[])),
            "date" => GetMapping("date", typeof(DateTime)),
            "time" or "time without time zone" => GetMapping("time", typeof(TimeSpan)),
            "timetz" or "time with time zone" => GetMapping("timetz", typeof(TimeSpan)),
            "timestamp" or "timestamp without time zone" => GetMapping("timestamp", typeof(DateTime)),
            "timestamptz" or "timestamp with time zone" => GetMapping("timestamptz", typeof(DateTime)),
            "interval" => GetMapping("interval", typeof(TimeSpan)),
            "uuid" => GetMapping("uuid", typeof(Guid)),
            "json" => GetMapping("json", typeof(System.Text.Json.JsonDocument)),
            "jsonb" => GetMapping("jsonb", typeof(System.Text.Json.JsonDocument)),
            _ => null,
        };
    }

    private RelationalTypeMapping GetMapping(string storeType, Type clrType)
    {
        return new RelationalTypeMapping(
            clrType,
            storeType,
            _relationalDependencies.TypeMappingSourceDependencies.ValueConverterSelector,
            _relationalDependencies.TypeMappingSourceDependencies.ValueComparerSource);
    }
}

/// <summary>
/// Dependencies for PolydbTypeMappingSource.
/// </summary>
public class PolydbTypeMappingSourceDependencies
{
    // Additional PolyDB-specific dependencies can be added here
}