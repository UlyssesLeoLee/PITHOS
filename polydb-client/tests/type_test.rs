use bytes::BytesMut;
use polydb_client::types::{FromSql, IsNull, ToSql, Type};

#[test]
fn i32_round_trip() {
    let value: i32 = -42;
    let mut buf = BytesMut::new();
    assert_eq!(value.type_oid(), 23);
    assert_eq!(value.to_sql(&mut buf).unwrap(), IsNull::No);
    let decoded = i32::from_sql(Type::text(23), Some(&buf[..])).unwrap();
    assert_eq!(decoded, value);
}

#[test]
fn i64_round_trip() {
    let value: i64 = i64::MAX;
    let mut buf = BytesMut::new();
    assert_eq!(value.to_sql(&mut buf).unwrap(), IsNull::No);
    let decoded = i64::from_sql(Type::text(20), Some(&buf[..])).unwrap();
    assert_eq!(decoded, value);
}

#[test]
fn bool_round_trip() {
    for value in [true, false] {
        let mut buf = BytesMut::new();
        assert_eq!(value.to_sql(&mut buf).unwrap(), IsNull::No);
        let decoded = bool::from_sql(Type::text(16), Some(&buf[..])).unwrap();
        assert_eq!(decoded, value);
    }
}

#[test]
fn string_round_trip() {
    let value = "hello, polydb";
    let mut buf = BytesMut::new();
    assert_eq!(value.to_sql(&mut buf).unwrap(), IsNull::No);
    let decoded = String::from_sql(Type::text(25), Some(&buf[..])).unwrap();
    assert_eq!(decoded, value);
}

#[test]
fn null_option() {
    let mut buf = BytesMut::new();
    let opt: Option<i32> = None;
    assert_eq!(opt.to_sql(&mut buf).unwrap(), IsNull::Yes);
    let decoded: Option<i32> = Option::from_sql(Type::text(23), None).unwrap();
    assert_eq!(decoded, None);

    let mut buf = BytesMut::new();
    let opt: Option<i32> = Some(7);
    assert_eq!(opt.to_sql(&mut buf).unwrap(), IsNull::No);
    let decoded: Option<i32> = Option::from_sql(Type::text(23), Some(b"7")).unwrap();
    assert_eq!(decoded, Some(7));
}

#[test]
fn f64_round_trip() {
    let value = std::f64::consts::PI;
    let mut buf = BytesMut::new();
    value.to_sql(&mut buf).unwrap();
    let decoded = f64::from_sql(Type::text(701), Some(&buf[..])).unwrap();
    assert!((decoded - value).abs() < 1e-10);
}
