use polydb_client::pg_protocol::*;

#[test]
fn ssl_request_frame() {
    let mut buf = BytesMut::new();
    ssl_request(&mut buf);
    // SSLRequest: int32 length (8) + int32 request code (80877103)
    assert_eq!(buf.len(), 8);
    let code = i32::from_be_bytes([buf[4], buf[5], buf[6], buf[7]]);
    assert_eq!(code, 80877103);
}

#[test]
fn startup_message_frame() {
    let mut buf = BytesMut::new();
    startup_message(
        &[
            ("user", "postgres"),
            ("database", "mydb"),
            ("client_encoding", "UTF8"),
        ],
        &mut buf,
    )
    .unwrap();
    // int32 length + pairs of null-terminated strings, terminating with null
    assert!(buf.len() >= 4);
    let len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    assert_eq!(len, buf.len());
    assert_eq!(buf[buf.len() - 1], 0);
}

use bytes::BytesMut;
