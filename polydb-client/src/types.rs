//! PostgreSQL type OIDs and text-format conversion traits.

use bytes::{BufMut, BytesMut};
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use uuid::Uuid;

use crate::error::{Error, Result};

/// A PostgreSQL type OID.
pub type Oid = u32;

/// Wire format used to encode a parameter or result column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Text format (default).
    Text,
    /// Binary format.
    Binary,
}

/// A PostgreSQL type together with the wire format it is encoded in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Type {
    oid: Oid,
    format: Format,
}

impl Type {
    /// A type decoded from text format.
    pub fn text(oid: Oid) -> Self {
        Self {
            oid,
            format: Format::Text,
        }
    }

    /// A type decoded from binary format.
    pub fn binary(oid: Oid) -> Self {
        Self {
            oid,
            format: Format::Binary,
        }
    }

    /// The type's OID.
    pub fn oid(&self) -> Oid {
        self.oid
    }

    /// The wire format of the type.
    pub fn format(&self) -> Format {
        self.format
    }
}

/// Whether a parameter value is SQL NULL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IsNull {
    /// The value is NULL.
    Yes,
    /// The value is not NULL.
    No,
}

/// Trait for types that can be serialized into PostgreSQL text format.
///
/// Implementations write only the value payload into `buf` — the Bind
/// message frames each parameter with its own length prefix, so `to_sql`
/// must not add one.
pub trait ToSql: Sync {
    /// Encode `self` into `buf`, returning whether the value is NULL.
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull>;

    /// The PostgreSQL type OID used for this value.
    fn type_oid(&self) -> Oid;

    /// Whether this value accepts the given target type.
    fn accepts(_ty: Oid) -> bool
    where
        Self: Sized,
    {
        true
    }
}

/// Trait for types that can be deserialized from PostgreSQL text format.
pub trait FromSql: Sized {
    /// Decode a value of type `ty`; `raw` is `None` for SQL NULL.
    fn from_sql(ty: Type, raw: Option<&[u8]>) -> Result<Self>;
}

impl ToSql for i16 {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(self.to_string().as_bytes());
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        21
    }
}

impl FromSql for i16 {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let s = std::str::from_utf8(raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?)
            .map_err(|_| Error::Protocol("invalid UTF-8 in int2".into()))?;
        s.parse::<i16>()
            .map_err(|_| Error::Protocol(format!("invalid int2: {s}")))
    }
}

macro_rules! int_to_sql {
    ($t:ty, $oid:expr) => {
        impl ToSql for $t {
            fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
                buf.put_slice(self.to_string().as_bytes());
                Ok(IsNull::No)
            }

            fn type_oid(&self) -> Oid {
                $oid
            }
        }

        impl FromSql for $t {
            fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
                let s = std::str::from_utf8(
                    raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?,
                )
                .map_err(|_| Error::Protocol("invalid UTF-8 in integer".into()))?;
                s.parse::<$t>()
                    .map_err(|_| Error::Protocol(format!("invalid integer: {s}")))
            }
        }
    };
}

int_to_sql!(i32, 23);
int_to_sql!(i64, 20);

impl ToSql for f64 {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(self.to_string().as_bytes());
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        701
    }
}

impl FromSql for f64 {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let s = std::str::from_utf8(raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?)
            .map_err(|_| Error::Protocol("invalid UTF-8 in float8".into()))?;
        s.parse::<f64>()
            .map_err(|_| Error::Protocol(format!("invalid float8: {s}")))
    }
}

impl ToSql for bool {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(if *self { b"t" } else { b"f" });
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        16
    }
}

impl FromSql for bool {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        match raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))? {
            b"t" | b"true" | b"1" => Ok(true),
            b"f" | b"false" | b"0" => Ok(false),
            other => Err(Error::Protocol(format!(
                "invalid bool: {}",
                String::from_utf8_lossy(other)
            ))),
        }
    }
}

impl ToSql for str {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(self.as_bytes());
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        25
    }
}

impl ToSql for String {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        self.as_str().to_sql(buf)
    }

    fn type_oid(&self) -> Oid {
        25
    }
}

impl FromSql for String {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let bytes = raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| Error::Protocol("invalid UTF-8 in text".into()))
    }
}

impl ToSql for [u8] {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(b"\\x");
        for byte in self {
            buf.put_slice(format!("{byte:02x}").as_bytes());
        }
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        17
    }
}

impl FromSql for Vec<u8> {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let bytes = raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?;
        if bytes.starts_with(b"\\x") {
            let hex = &bytes[2..];
            if hex.len() % 2 != 0 {
                return Err(Error::Protocol("invalid bytea hex length".into()));
            }
            let mut out = Vec::with_capacity(hex.len() / 2);
            for pair in hex.chunks(2) {
                let s = std::str::from_utf8(pair)
                    .map_err(|_| Error::Protocol("invalid bytea hex".into()))?;
                out.push(
                    u8::from_str_radix(s, 16)
                        .map_err(|_| Error::Protocol("invalid bytea hex".into()))?,
                );
            }
            Ok(out)
        } else {
            Ok(bytes.to_vec())
        }
    }
}

impl ToSql for NaiveDate {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(self.format("%Y-%m-%d").to_string().as_bytes());
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        1082
    }
}

impl FromSql for NaiveDate {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let s = std::str::from_utf8(raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?)
            .map_err(|_| Error::Protocol("invalid UTF-8 in date".into()))?;
        NaiveDate::parse_from_str(s, "%Y-%m-%d")
            .map_err(|e| Error::Protocol(format!("invalid date: {e}")))
    }
}

impl ToSql for NaiveDateTime {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(self.format("%Y-%m-%d %H:%M:%S%.f").to_string().as_bytes());
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        1114
    }
}

impl FromSql for NaiveDateTime {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let s = std::str::from_utf8(raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?)
            .map_err(|_| Error::Protocol("invalid UTF-8 in timestamp".into()))?;
        NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
            .map_err(|e| Error::Protocol(format!("invalid timestamp: {e}")))
    }
}

impl ToSql for DateTime<Utc> {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(
            self.format("%Y-%m-%d %H:%M:%S%.f%:z")
                .to_string()
                .as_bytes(),
        );
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        1184
    }
}

impl FromSql for DateTime<Utc> {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let s = std::str::from_utf8(raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?)
            .map_err(|_| Error::Protocol("invalid UTF-8 in timestamptz".into()))?;
        DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z")
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|e| Error::Protocol(format!("invalid timestamptz: {e}")))
    }
}

impl ToSql for Uuid {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(self.to_string().as_bytes());
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        2950
    }
}

impl FromSql for Uuid {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let s = std::str::from_utf8(raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?)
            .map_err(|_| Error::Protocol("invalid UTF-8 in uuid".into()))?;
        Uuid::parse_str(s).map_err(|e| Error::Protocol(format!("invalid uuid: {e}")))
    }
}

impl ToSql for serde_json::Value {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        buf.put_slice(self.to_string().as_bytes());
        Ok(IsNull::No)
    }

    fn type_oid(&self) -> Oid {
        114
    }
}

impl FromSql for serde_json::Value {
    fn from_sql(_ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        let bytes = raw.ok_or_else(|| Error::Protocol("unexpected NULL".into()))?;
        serde_json::from_slice(bytes).map_err(|e| Error::Protocol(format!("invalid json: {e}")))
    }
}

impl<T: ToSql> ToSql for Option<T> {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        match self {
            Some(v) => v.to_sql(buf),
            None => Ok(IsNull::Yes),
        }
    }

    fn type_oid(&self) -> Oid {
        match self {
            Some(v) => v.type_oid(),
            // NULL carries no type information; 0 lets the server infer it.
            None => 0,
        }
    }
}

impl<T: FromSql> FromSql for Option<T> {
    fn from_sql(ty: Type, raw: Option<&[u8]>) -> Result<Self> {
        match raw {
            Some(_) => T::from_sql(ty, raw).map(Some),
            None => Ok(None),
        }
    }
}

impl<T: ToSql + ?Sized> ToSql for &T {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        (**self).to_sql(buf)
    }

    fn type_oid(&self) -> Oid {
        (**self).type_oid()
    }
}

impl ToSql for Vec<u8> {
    fn to_sql(&self, buf: &mut BytesMut) -> Result<IsNull> {
        self.as_slice().to_sql(buf)
    }

    fn type_oid(&self) -> Oid {
        17
    }
}
