use polydb_client::row::FromRow;
use polydb_derive::FromRow;

#[derive(FromRow)]
#[allow(dead_code)]
struct User {
    id: i64,
    name: String,
}

#[derive(FromRow)]
#[allow(dead_code)]
struct WithAttrs {
    #[polydb(rename = "user_id")]
    id: i64,
    #[polydb(skip)]
    _ignored: i32,
    #[polydb(default)]
    extra: i32,
    name: String,
}

fn assert_from_row<T: FromRow>() {}

#[test]
fn derive_implements_from_row() {
    assert_from_row::<User>();
    assert_from_row::<WithAttrs>();
}
