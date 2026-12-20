use polydb_client::row::Row;
use polydb_client::types::ToSql;
use polydb_derive::FromRow;

#[derive(FromRow)]
struct User {
    id: i64,
    name: String,
}

fn make_row() -> Row {
    let columns = std::sync::Arc::new(vec![
        polydb_client::row::Column {
            name: "id".into(),
            type_oid: 20,
        },
        polydb_client::row::Column {
            name: "name".into(),
            type_oid: 25,
        },
    ]);
    let mut id_buf = bytes::BytesMut::new();
    (7i64).to_sql(&mut id_buf).unwrap();
    let mut name_buf = bytes::BytesMut::new();
    "ada".to_sql(&mut name_buf).unwrap();
    Row::new(
        columns,
        vec![Some(id_buf.freeze()), Some(name_buf.freeze())],
    )
}

#[test]
fn row_get_by_index() {
    let row = make_row();
    assert_eq!(row.get::<i64, _>(0).unwrap(), 7);
    assert_eq!(row.get::<String, _>(1).unwrap(), "ada");
    assert!(row.get::<i64, _>(2).is_err());
}

#[test]
fn row_try_into_derive() {
    let row = make_row();
    let user: User = row.try_into().unwrap();
    assert_eq!(user.id, 7);
    assert_eq!(user.name, "ada");
}

#[test]
fn row_column_count() {
    let row = make_row();
    assert_eq!(row.len(), 2);
    assert!(!row.is_empty());
}
