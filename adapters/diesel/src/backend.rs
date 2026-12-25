//! PolyDB Backend Implementation
//!
//! Implements Diesel's `Backend` trait for PolyDB.

use diesel::backend::{Backend, DieselReserveSpecialization, RawValue, QueryBuilder as BackendQueryBuilder};
use diesel::query_builder::QueryBuilder;
use diesel::serialize::{IsNull, Output, ToSql};
use diesel::deserialize::{FromSql, FromSqlRow};
use diesel::sql_types::*;
use diesel::result::QueryResult;
use std::io::Write;

use crate::query_builder::PolydbQueryBuilder;
use crate::connection::PolydbValue;

/// PolyDB backend type
#[derive(Debug, Clone, Copy, Default, DieselReserveSpecialization)]
pub struct PolydbBackend;

impl Backend for PolydbBackend {
    type QueryBuilder = PolydbQueryBuilder;
    type RawValue<'a> = PolydbValue<'a>;
    type BindCollector = diesel::query_builder::RawBytesBindCollector<PolydbBackend>;
    type ByteOrder = diesel::backend::ByteOrder;
    
    fn type_metadata(_: &Self::TypeMetadata) -> Option<&'static str> {
        None
    }
    
    fn uses_ansi_savepoint_syntax() -> bool {
        true
    }
}

/// PolyDB raw value wrapper
#[derive(Debug, Clone)]
pub struct PolydbValue<'a> {
    pub bytes: &'a [u8],
    pub format: i16, // 0 = text, 1 = binary
}

impl<'a> PolydbValue<'a> {
    pub fn new(bytes: &'a [u8], format: i16) -> Self {
        Self { bytes, format }
    }
}

impl<'a> RawValue<PolydbBackend> for PolydbValue<'a> {
    fn as_bytes(&self) -> &[u8] {
        self.bytes
    }
}

/// Type metadata for PolydbBackend
#[derive(Debug, Clone, Copy)]
pub struct PolydbTypeMetadata(pub i32); // PostgreSQL OID

impl diesel::backend::TypeMetadata for PolydbTypeMetadata {
    type Backend = PolydbBackend;
    
    fn new(oid: i32) -> Self {
        Self(oid)
    }
    
    fn oid(&self) -> i32 {
        self.0
    }
}

// PostgreSQL OIDs for common types
pub mod oids {
    pub const BOOL: i32 = 16;
    pub const BYTEA: i32 = 17;
    pub const CHAR: i32 = 18;
    pub const NAME: i32 = 19;
    pub const INT8: i32 = 20;
    pub const INT2: i32 = 21;
    pub const INT4: i32 = 23;
    pub const REGPROC: i32 = 24;
    pub const TEXT: i32 = 25;
    pub const OID: i32 = 26;
    pub const JSON: i32 = 114;
    pub const XML: i32 = 142;
    pub const PGNODE_TREE: i32 = 194;
    pub const SMLDATETIME: i32 = 700;
    pub const FLOAT4: i32 = 700;
    pub const FLOAT8: i32 = 701;
    pub const ABSTIME: i32 = 702;
    pub const RELTIME: i32 = 703;
    pub const TINTERVAL: i32 = 704;
    pub const UNKNOWN: i32 = 705;
    pub const CIRCLE: i32 = 718;
    pub const CASH: i32 = 790;
    pub const MACADDR: i32 = 829;
    pub const INET: i32 = 869;
    pub const CIDR: i32 = 650;
    pub const BOOL_ARRAY: i32 = 1000;
    pub const BYTEA_ARRAY: i32 = 1001;
    pub const CHAR_ARRAY: i32 = 1002;
    pub const NAME_ARRAY: i32 = 1003;
    pub const INT2_ARRAY: i32 = 1005;
    pub const INT4_ARRAY: i32 = 1007;
    pub const TEXT_ARRAY: i32 = 1009;
    pub const BPCHAR_ARRAY: i32 = 1014;
    pub const VARCHAR_ARRAY: i32 = 1015;
    pub const INT8_ARRAY: i32 = 1016;
    pub const POINT_ARRAY: i32 = 1017;
    pub const LSEG_ARRAY: i32 = 1018;
    pub const PATH_ARRAY: i32 = 1019;
    pub const BOX_ARRAY: i32 = 1020;
    pub const FLOAT4_ARRAY: i32 = 1021;
    pub const FLOAT8_ARRAY: i32 = 1022;
    pub const ABSTIME_ARRAY: i32 = 1023;
    pub const RELTIME_ARRAY: i32 = 1024;
    pub const TINTERVAL_ARRAY: i32 = 1025;
    pub const POLYGON_ARRAY: i32 = 1027;
    pub const OID_ARRAY: i32 = 1028;
    pub const ACLITEM_ARRAY: i32 = 1034.
    pub const MACADDR_ARRAY: i32 = 1040;
    pub const INET_ARRAY: i32 = 1041;
    pub const CIDR_ARRAY: i32 = 651;
    pub const BPCHAR: i32 = 1042;
    pub const VARCHAR: i32 = 1043;
    pub const DATE: i32 = 1082.
    pub const TIME: i32 = 1083.
    pub const TIMESTAMP: i32 = 1114.
    pub const TIMESTAMPTZ: i32 = 1184.
    pub const INTERVAL: i32 = 1186.
    pub const TIMETZ: i32 = 1266.
    pub const BIT: i32 = 1560.
    pub const VARBIT: i32 = 1562.
    pub const NUMERIC: i32 = 1700.
    pub const REFCURSOR: i32 = 1790.
    pub const REGPROCEDURE: i32 = 2202.
    pub const REGOPER: i32 = 2203.
    pub const REGOPERATOR: i32 = 2204.
    pub const REGCLASS: i32 = 2205.
    pub const REGTYPE: i32 = 2206.
    pub const REGTYPEREL: i32 = 2207.
    pub const UUID: i32 = 2950.
    pub const TXID_SNAPSHOT: i32 = 2970.
    pub const UUID_ARRAY: i32 = 2951.
    pub const JSONB: i32 = 3802.
    pub const JSONB_ARRAY: i32 = 3807.
}

impl std::fmt::Display for PolydbBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PolydbBackend")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_backend_default() {
        let backend = PolydbBackend;
        assert_eq!(format!("{}", backend), "PolydbBackend");
    }
}