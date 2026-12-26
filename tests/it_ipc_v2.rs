mod common;
use polydb::model::PROTOCOL_VERSION_V2;
use polydb::wire;
use polydb::{AsyncProcessEngine, Command, DataModel, Engine, ProcessEngine, Response};
use std::time::Duration;

fn spawn_v2(test: &str) -> AsyncProcessEngine {
    let executable = env!("CARGO_BIN_EXE_polydb-worker");
    let path = common::wal_path(test);
    let path_string = path.to_string_lossy().to_string();
    AsyncProcessEngine::spawn_v2(
        executable,
        &["kv", &path_string],
        "worker-v2",
        DataModel::KeyValue,
        &path_string,
    )
    .unwrap()
}

#[test]
fn it_020_v2_handshake_negotiates_capabilities() {
    let engine = spawn_v2("it020");
    assert_eq!(engine.protocol_version(), PROTOCOL_VERSION_V2);
    assert_eq!(engine.descriptor().protocol, PROTOCOL_VERSION_V2);
    let caps = engine.capabilities();
    assert!(caps.deadline);
    assert!(caps.cancel);
    assert!(caps.graceful_shutdown);
}

#[test]
fn it_021_v2_roundtrip() {
    let engine = spawn_v2("it021");
    engine
        .execute(Command::Put {
            namespace: "n".into(),
            key: "x".into(),
            value: vec![0, 10, 13, 255],
        })
        .unwrap();
    assert_eq!(
        engine
            .execute(Command::Get {
                namespace: "n".into(),
                key: "x".into()
            })
            .unwrap(),
        Response::Value(Some(vec![0, 10, 13, 255]))
    );
    engine
        .execute(Command::Delete {
            namespace: "n".into(),
            key: "x".into(),
        })
        .unwrap();
    assert_eq!(
        engine
            .execute(Command::Get {
                namespace: "n".into(),
                key: "x".into()
            })
            .unwrap(),
        Response::Value(None)
    );
}

#[test]
fn it_022_v1_client_and_worker_still_interoperate() {
    // Backward compatibility: a v1 client never sends HELLO; the worker must
    // keep serving plain v1 frames exactly as before.
    let executable = env!("CARGO_BIN_EXE_polydb-worker");
    let path = common::wal_path("it022");
    let path_string = path.to_string_lossy().to_string();
    let engine = ProcessEngine::spawn(
        executable,
        &["kv", &path_string],
        "worker-v1",
        DataModel::KeyValue,
        &path_string,
    )
    .unwrap();
    assert_eq!(
        engine.descriptor().protocol,
        polydb::model::PROTOCOL_VERSION
    );
    engine
        .execute(Command::Put {
            namespace: "n".into(),
            key: "k".into(),
            value: b"v".to_vec(),
        })
        .unwrap();
    assert_eq!(
        engine
            .execute(Command::Get {
                namespace: "n".into(),
                key: "k".into()
            })
            .unwrap(),
        Response::Value(Some(b"v".to_vec()))
    );
}

#[test]
fn it_023_deadline_bound_request_succeeds() {
    let engine = spawn_v2("it023");
    let response = engine
        .execute_with_deadline(&Command::Ping, Duration::from_secs(5))
        .unwrap();
    assert_eq!(response, Response::Ack);
    assert!(engine.last_request_id() >= 1);
}

#[test]
fn it_024_expired_deadline_rejects_request() {
    let engine = spawn_v2("it024");
    let ack = engine.send_control(wire::deadline(7, 0)).unwrap();
    assert_eq!(ack.opcode, wire::OK);
    std::thread::sleep(Duration::from_millis(10));
    let err = engine.execute(Command::Ping).unwrap_err();
    assert!(err.to_string().contains("deadline exceeded"), "got: {err}");
}

#[test]
fn it_025_cancel_pending_request() {
    let engine = spawn_v2("it025");
    let ack = engine.send_control(wire::deadline(9, 60_000)).unwrap();
    assert_eq!(ack.opcode, wire::OK);
    engine.cancel_request(9).unwrap();
    let err = engine.execute(Command::Ping).unwrap_err();
    assert!(err.to_string().contains("cancelled"), "got: {err}");
    // Cancellation is consumed by one request; the next one succeeds.
    assert_eq!(engine.execute(Command::Ping).unwrap(), Response::Ack);
}

#[test]
fn it_026_deadline_timeout_kills_hung_worker() {
    let engine = spawn_v2("it026");
    // A 1ns budget always expires before the IPC round trip completes; the
    // engine must fail with Busy and kill the worker instead of hanging.
    let err = engine
        .execute_with_deadline(&Command::Ping, Duration::from_nanos(1))
        .unwrap_err();
    assert!(err.to_string().contains("deadline"), "got: {err}");
    assert!(engine.execute(Command::Ping).is_err());
}

#[test]
fn it_027_goodbye_graceful_shutdown() {
    let engine = spawn_v2("it027");
    engine.shutdown().unwrap();
    assert!(engine.execute(Command::Ping).is_err());
    // Idempotent.
    engine.shutdown().unwrap();
}
