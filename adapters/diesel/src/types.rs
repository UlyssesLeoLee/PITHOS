//! PolyDB Type System for Diesel
//!
//! Maps Diesel SQL types to PolyDB/PostgreSQL wire types.

use diesel::sql_types::*;
use diesel::backend::Backend;
use diesel::deserialize::{FromSql, FromSqlRow};
use diesel::serialize::{ToSql, Output, IsNull};
use crate::backend::{PolydbBackend, PolydbValue};
use std::io::Write;

// Re-export Diesel's built-in types with PolydbBackend support
pub use diesel::sql_types::{
    Bool, SmallInt, Integer, BigInt, Float, Double, Text, VarChar, Char,
    Binary, Date, Time, Timestamp, Timestamptz, Numeric, Uuid, Jsonb, Json,
    Array, Nullable, NotNull,
};

// Type aliases for clarity
pub type BoolType = Bool;
pub type Int2 = SmallInt;
pub type Int4 = Integer;
pub type Int8 = BigInt;
pub type Float4 = Float;
pub type Float8 = Double;
pub type Varchar = VarChar;
pub type BpChar = Char;
pub type Bytea = Binary;
pub type DateType = Date;
pub type TimeType = Time;
pub type TimestampType = Timestamp;
pub type TimestamptzType = Timestamptz;
pub type NumericType = Numeric;
pub type UuidType = Uuid;
pub type JsonbType = Jsonb;
pub type JsonType = Json;

// Custom type for PolyDB-specific types if needed
#[derive(Debug, Clone, Copy, Default, QueryId, SqlType)]
#[diesel(postgres_type(name = "polydb_vector"))]
pub struct PolydbVector;

#[derive(Debug, Clone, Copy, Default, QueryId, SqlType)]
#[diesel(postgres_type(name = "polydb_graph_node"))]
pub struct PolydbGraphNode;

#[derive(Debug, Clone, Copy, Default, QueryId, SqlType)]
#[diesel(postgres_type(name = "polydb_graph_edge"))]
pub struct PolydbGraphEdge;

// Implement HasSqlType for PolydbBackend
macro_rules! impl_has_sql_type {
    ($($type:ty => $oid:expr),*) => {
        $(
            impl HasSqlType<$type> for PolydbBackend {
                fn metadata(_: &()) -> crate::backend::PolydbTypeMetadata {
                    crate::backend::PolydbTypeMetadata($oid)
                }
            }
        )*
    };
}

impl_has_sql_type! {
    Bool => crate::backend::oids::BOOL,
    SmallInt => crate::backend::oids::INT2,
    Integer => crate::backend::oids::INT4,
    BigInt => crate::backend::oids::INT8,
    Float => crate::backend::oids::FLOAT4,
    Double => crate::backend::oids::FLOAT8,
    Text => crate::backend::oids::TEXT,
    VarChar => crate::backend::oids::VARCHAR,
    Char => crate::backend::oids::BPCHAR,
    Binary => crate::backend::oids::BYTEA,
    Date => crate::backend::oids::DATE,
    Time => crate::backend::oids::TIME,
    Timestamp => crate::backend::oids::TIMESTAMP,
    Timestamptz => crate::backend::oids::TIMESTAMPTZ,
    Numeric => crate::backend::oids::NUMERIC,
    Uuid => crate::backend::oids::UUID,
    Jsonb => crate::backend::oids::JSONB,
    Json => crate::backend::oids::JSON,
}

// Array types
impl<ST> HasSqlType<Array<ST>> for PolydbBackend
where
    ST: HasSqlType<PolydbBackend>,
    PolydbBackend: HasSqlType<ST>,
{
    fn metadata(_: &()) -> crate::backend::PolydbTypeMetadata {
        // Array OIDs are base OID + 1000 typically, but we use specific ones
        match ST::metadata(&()).oid() {
            crate::backend::oids::BOOL => crate::backend::oids::BOOL_ARRAY,
            crate::backend::oids::INT2 => crate::backend::oids::INT2_ARRAY,
            crate::backend::oids::INT4 => crate::backend::oids::INT4_ARRAY,
            crate::backend::oids::INT8 => crate::backend::oids::INT8_ARRAY,
            crate::backend::oids::TEXT => crate::backend::oids::TEXT_ARRAY,
            crate::backend::oids::VARCHAR => crate::backend::oids::VARCHAR_ARRAY,
            crate::backend::oids::BYTEA => crate::backend::oids::BYTEA_ARRAY,
            crate::backend::oids::DATE => crate::backend::oids::DATE_ARRAY, // custom
            crate::backend::oids::TIMESTAMP => crate::backend::oids::TIMESTAMP_ARRAY, // custom
            crate::backend::oids::TIMESTAMPTZ => crate::backend::oids::TIMESTAMPTZ_ARRAY, // custom
            crate::backend::oids::UUID => crate::backend::oids::UUID_ARRAY,
            crate::backend::oids::JSONB => crate::backend::oids::JSONB_ARRAY,
            _ => crate::backend::oids::TEXT_ARRAY, // fallback
        }.into()
    }
}

// ToSql implementations for common types
macro_rules! impl_to_sql {
    ($($type:ty => $write:expr),*) => {
        $(
            impl ToSql<$type, PolydbBackend> for $type {
                fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
                    $write(self, out)
                }
            }
        )*
    };
}

impl_to_sql! {
    bool => |v, out| { out.write_all(if *v { b"true" } else { b"false" })?; Ok(IsNull::No) },
    i16 => |v, out| { write!(out, "{}", v)?; Ok(IsNull::No) },
    i32 => |v, out| { write!(out, "{}", v)?; Ok(IsNull::No) },
    i64 => |v, out| { write!(out, "{}", v)?; Ok(IsNull::No) },
    f32 => |v, out| { write!(out, "{}", v)?; Ok(IsNull::No) },
    f64 => |v, out| { write!(out, "{}", v)?; Ok(IsNull::No) },
    String => |v, out| { out.write_all(v.as_bytes())?; Ok(IsNull::No) },
    &str => |v, out| { out.write_all(v.as_bytes())?; Ok(IsNull::No) },
    Vec<u8> => |v, out| { out.write_all(v)?; Ok(IsNull::No) },
    &[u8] => |v, out| { out.write_all(v)?; Ok(IsNull::No) },
}

// FromSql implementations
macro_rules! impl_from_sql {
    ($($type:ty => $read:expr),*) => {
        $(
            impl FromSql<$type, PolydbBackend> for $type {
                fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
                    $read(bytes)
                }
            }
        )*
    };
}

impl_from_sql! {
    bool => |bytes| Ok(bytes.as_bytes() == b"t" || bytes.as_bytes() == b"true"),
    i16 => |bytes| Ok(std::str::from_utf8(bytes.as_bytes())?.parse()?),
    i32 => |bytes| Ok(std::str::from_utf8(bytes.as_bytes())?.parse()?),
    i64 => |bytes| Ok(std::str::from_utf8(bytes.as_bytes())?.parse()?),
    f32 => |bytes| Ok(std::str::from_utf8(bytes.as_bytes())?.parse()?),
    f64 => |bytes| Ok(std::str::from_utf8(bytes.as_bytes())?.parse()?),
    String => |bytes| Ok(String::from_utf8(bytes.as_bytes().to_vec())?),
    Vec<u8> => |bytes| Ok(bytes.as_bytes().to_vec()),
}

// Chrono types (requires "chrono" feature)
#[cfg(feature = "chrono")]
mod chrono_types {
    use super::*;
    use chrono::{NaiveDate, NaiveTime, NaiveDateTime, DateTime, Utc, FixedOffset};
    use diesel::deserialize::FromSql;
    use diesel::serialize::ToSql;
    
    impl HasSqlType<Date> for PolydbBackend {
        fn metadata(_: &()) -> crate::backend::PolydbTypeMetadata {
            crate::backend::PolydbTypeMetadata(crate::backend::oids::DATE)
        }
    }
    
    impl HasSqlType<Time> for PolydbBackend {
        fn metadata(_: &()) -> crate::backend::PolydbTypeMetadata {
            crate::backend::PolydbTypeMetadata(crate::backend::oids::TIME)
        }
    }
    
    impl HasSqlType<Timestamp> for PolydbBackend {
        fn metadata(_: &()) -> crate::backend::PolydbTypeMetadata {
            crate::backend::PolydbTypeMetadata(crate::backend::oids::TIMESTAMP)
        }
    }
    
    impl HasSqlType<Timestamptz> for PolydbBackend {
        fn metadata(_: &()) -> crate::backend::PolydbTypeMetadata {
            crate::backend::PolydbTypeMetadata(crate::backend::oids::TIMESTAMPTZ)
        }
    }
    
    impl ToSql<Date, PolydbBackend> for NaiveDate {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            write!(out, "{}", self.format("%Y-%m-%d"))?;
            Ok(IsNull::No)
        }
    }
    
    impl ToSql<Time, PolydbBackend> for NaiveTime {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            write!(out, "{}", self.format("%H:%M:%S%.f"))?;
            Ok(IsNull::No)
        }
    }
    
    impl ToSql<Timestamp, PolydbBackend> for NaiveDateTime {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            write!(out, "{}", self.format("%Y-%m-%d %H:%M:%S%.f"))?;
            Ok(IsNull::No)
        }
    }
    
    impl ToSql<Timestamptz, PolydbBackend> for DateTime<Utc> {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            write!(out, "{}", self.format("%Y-%m-%d %H:%M:%S%.f %z"))?;
            Ok(IsNull::No)
        }
    }
    
    impl ToSql<Timestamptz, PolydbBackend> for DateTime<FixedOffset> {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            write!(out, "{}", self.format("%Y-%m-%d %H:%M:%S%.f %z"))?;
            Ok(IsNull::No)
        }
    }
    
    impl FromSql<Date, PolydbBackend> for NaiveDate {
        fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let s = std::str::from_utf8(bytes.as_bytes())?;
            Ok(NaiveDate::parse_from_str(s, "%Y-%m-%d")?)
        }
    }
    
    impl FromSql<Time, PolydbBackend> for NaiveTime {
        fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let s = std::str::from_utf8(bytes.as_bytes())?;
            // Try multiple formats
            if let Ok(t) = NaiveTime::parse_from_str(s, "%H:%M:%S%.f") {
                Ok(t)
            } else if let Ok(t) = NaiveTime::parse_from_str(s, "%H:%M:%S") {
                Ok(t)
            } else {
                Err("Invalid time format".into())
            }
        }
    }
    
    impl FromSql<Timestamp, PolydbBackend> for NaiveDateTime {
        fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let s = std::str::from_utf8(bytes.as_bytes())?;
            Ok(NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")?)
        }
    }
    
    impl FromSql<Timestamptz, PolydbBackend> for DateTime<Utc> {
        fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let s = std::str::from_utf8(bytes.as_bytes())?;
            Ok(DateTime::parse_from_rfc3339(s)?.with_timezone(&Utc))
        }
    }
}

// UUID types (requires "uuid" feature)
#[cfg(feature = "uuid")]
mod uuid_types {
    use super::*;
    use uuid::Uuid;
    use diesel::deserialize::FromSql;
    use diesel::serialize::ToSql;
    
    impl ToSql<Uuid, PolydbBackend> for Uuid {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            write!(out, "{}", self)?;
            Ok(IsNull::No)
        }
    }
    
    impl FromSql<Uuid, PolydbBackend> for Uuid {
        fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let s = std::str::from_utf8(bytes.as_bytes())?;
            Ok(Uuid::parse_str(s)?)
        }
    }
}

// Serde JSON types (requires "serde_json" feature)
#[cfg(feature = "serde_json")]
mod json_types {
    use super::*;
    use serde_json::Value;
    use diesel::deserialize::FromSql;
    use diesel::serialize::ToSql;
    
    impl ToSql<Jsonb, PolydbBackend> for Value {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            let json_str = serde_json::to_string(self)?;
            out.write_all(json_str.as_bytes())?;
            Ok(IsNull::No)
        }
    }
    
    impl ToSql<Json, PolydbBackend> for Value {
        fn to_sql<'b>(&'b self, out: &mut Output<'b, '_, PolydbBackend>) -> Result<IsNull, Box<dyn std::error::Error + Send + Sync>> {
            let json_str = serde_json::to_string(self)?;
            out.write_all(json_str.as_bytes())?;
            Ok(IsNull::No)
        }
    }
    
    impl FromSql<Jsonb, PolydbBackend> for Value {
        fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let s = std::str::from_utf8(bytes.as_bytes())?;
            Ok(serde_json::from_str(s)?)
        }
    }
    
    impl FromSql<Json, PolydbBackend> for Value {
        fn from_sql(bytes: PolydbValue<'_>) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
            let s = std::str::from_utf8(bytes.as_bytes())?;
            Ok(serde_json::from_str(s)?)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_type_metadata() {
        assert_eq!(Bool::metadata(&()).oid(), crate::backend::oids::BOOL);
        assert_eq!(Integer::metadata(&()).oid(), crate::backend::oids::INT4);
        assert_eq!(Text::metadata(&()).oid(), crate::backend::oids::TEXT);
    }
}