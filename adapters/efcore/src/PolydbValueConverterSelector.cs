using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using System.Text.Json;

namespace Polydb.EntityFrameworkCore;

/// <summary>
/// PolyDB-specific value converter selector.
/// </summary>
public class PolydbValueConverterSelector : ValueConverterSelector
{
    private readonly ValueConverterSelectorDependencies _dependencies;

    public PolydbValueConverterSelector(ValueConverterSelectorDependencies dependencies)
        : base(dependencies)
    {
        _dependencies = dependencies;
    }

    public override IEnumerable<ValueConverterInfo> Select(Type modelClrType, Type providerClrType = null!)
    {
        var converters = base.Select(modelClrType, providerClrType).ToList();

        // Add PolyDB-specific converters
        converters.AddRange(GetPolydbConverters(modelClrType, providerClrType));

        return converters;
    }

    private IEnumerable<ValueConverterInfo> GetPolydbConverters(Type modelClrType, Type providerClrType)
    {
        // JSON Document converters
        if (modelClrType == typeof(System.Text.Json.JsonDocument))
        {
            yield return new ValueConverterInfo(
                typeof(JsonDocumentToStringConverter),
                typeof(string));
        }

        if (modelClrType == typeof(Newtonsoft.Json.Linq.JObject))
        {
            yield return new ValueConverterInfo(
                typeof(JObjectToStringConverter),
                typeof(string));
        }

        if (modelClrType == typeof(Newtonsoft.Json.Linq.JToken))
        {
            yield return new ValueConverterInfo(
                typeof(JTokenToStringConverter),
                typeof(string));
        }

        // DateTimeOffset to DateTime (timestamptz)
        if (modelClrType == typeof(DateTimeOffset) && providerClrType == typeof(DateTime))
        {
            yield return new ValueConverterInfo(
                typeof(DateTimeOffsetToDateTimeConverter),
                typeof(DateTime));
        }

        // Enum to string (for PostgreSQL enums or check constraints)
        if (modelClrType.IsEnum)
        {
            var underlyingType = Enum.GetUnderlyingType(modelClrType);
            if (underlyingType == typeof(int))
            {
                yield return new ValueConverterInfo(
                    typeof(EnumToIntConverter<>).MakeGenericType(modelClrType),
                    typeof(int));
            }
            else if (underlyingType == typeof(string))
            {
                yield return new ValueConverterInfo(
                    typeof(EnumToStringConverter<>).MakeGenericType(modelClrType),
                    typeof(string));
            }
        }

        // TimeOnly/DateOnly (if using .NET 6+)
        if (modelClrType == typeof(TimeOnly))
        {
            yield return new ValueConverterInfo(
                typeof(TimeOnlyToTimeSpanConverter),
                typeof(TimeSpan));
        }

        if (modelClrType == typeof(DateOnly))
        {
            yield return new ValueConverterInfo(
                typeof(DateOnlyToDateTimeConverter),
                typeof(DateTime));
        }
    }
}

/// <summary>
/// Converter for System.Text.Json.JsonDocument to/from string (JSONB).
/// </summary>
public class JsonDocumentToStringConverter : ValueConverter<System.Text.Json.JsonDocument, string>
{
    public JsonDocumentToStringConverter()
        : base(
            v => v.RootElement.GetRawText(),
            v => System.Text.Json.JsonDocument.Parse(v),
            new ConverterMappingHints(size: 2000))
    {
    }
}

/// <summary>
/// Converter for Newtonsoft.Json.Linq.JObject to/from string (JSONB).
/// </summary>
public class JObjectToStringConverter : ValueConverter<Newtonsoft.Json.Linq.JObject, string>
{
    public JObjectToStringConverter()
        : base(
            v => v.ToString(Newtonsoft.Json.Formatting.None),
            v => Newtonsoft.Json.Linq.JObject.Parse(v),
            new ConverterMappingHints(size: 2000))
    {
    }
}

/// <summary>
/// Converter for Newtonsoft.Json.Linq.JToken to/from string (JSONB).
/// </summary>
public class JTokenToStringConverter : ValueConverter<Newtonsoft.Json.Linq.JToken, string>
{
    public JTokenToStringConverter()
        : base(
            v => v.ToString(Newtonsoft.Json.Formatting.None),
            v => Newtonsoft.Json.Linq.JToken.Parse(v),
            new ConverterMappingHints(size: 2000))
    {
    }
}

/// <summary>
/// Converter for DateTimeOffset to DateTime.
/// </summary>
public class DateTimeOffsetToDateTimeConverter : ValueConverter<DateTimeOffset, DateTime>
{
    public DateTimeOffsetToDateTimeConverter()
        : base(
            v => v.UtcDateTime,
            v => new DateTimeOffset(v, TimeSpan.Zero))
    {
    }
}

/// <summary>
/// Generic enum to int converter.
/// </summary>
public class EnumToIntConverter<TEnum> : ValueConverter<TEnum, int>
    where TEnum : struct, Enum
{
    public EnumToIntConverter()
        : base(
            v => Convert.ToInt32(v),
            v => (TEnum)Enum.ToObject(typeof(TEnum), v))
    {
    }
}

/// <summary>
/// Generic enum to string converter.
/// </summary>
public class EnumToStringConverter<TEnum> : ValueConverter<TEnum, string>
    where TEnum : struct, Enum
{
    public EnumToStringConverter()
        : base(
            v => v.ToString(),
            v => (TEnum)Enum.Parse(typeof(TEnum), v))
    {
    }
}

/// <summary>
/// Converter for TimeOnly to TimeSpan.
/// </summary>
public class TimeOnlyToTimeSpanConverter : ValueConverter<TimeOnly, TimeSpan>
{
    public TimeOnlyToTimeSpanConverter()
        : base(
            v => v.ToTimeSpan(),
            v => TimeOnly.FromTimeSpan(v))
    {
    }
}

/// <summary>
/// Converter for DateOnly to DateTime.
/// </summary>
public class DateOnlyToDateTimeConverter : ValueConverter<DateOnly, DateTime>
{
    public DateOnlyToDateTimeConverter()
        : base(
            v => v.ToDateTime(TimeOnly.MinValue),
            v => DateOnly.FromDateTime(v))
    {
    }
}