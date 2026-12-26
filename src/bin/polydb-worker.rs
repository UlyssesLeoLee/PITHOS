//! Standalone persistent KV/Document plugin executable (stdio binary IPC).
//! Speaks v1 by default; a HELLO handshake negotiates v2, which adds
//! per-request deadlines, cancellation and graceful GOODBYE shutdown.
use polydb::model::{Capabilities, PROTOCOL_VERSION, PROTOCOL_VERSION_V2};
use polydb::wire::{self, Message};
use polydb::{Command, DataModel, Engine, Response, WalEngine};
use std::io::{stdin, stdout, BufReader, BufWriter};
use std::time::{Duration, Instant};

fn as_command(msg: &Message) -> polydb::Result<Command> {
    use wire::*;
    let a = &msg.args;
    let arg = |i: usize| -> polydb::Result<String> {
        str_arg(
            a.get(i)
                .ok_or_else(|| polydb::DbError::Invalid(format!("missing argument {i}")))?,
        )
    };
    match (msg.opcode, a.len()) {
        (PING, 0) => Ok(Command::Ping),
        (PUT, 3) => Ok(Command::Put {
            namespace: arg(0)?,
            key: arg(1)?,
            value: a[2].clone(),
        }),
        (GET, 2) => Ok(Command::Get {
            namespace: arg(0)?,
            key: arg(1)?,
        }),
        (DELETE, 2) => Ok(Command::Delete {
            namespace: arg(0)?,
            key: arg(1)?,
        }),
        (SCAN, 2) => Ok(Command::Scan {
            namespace: arg(0)?,
            prefix: arg(1)?,
        }),
        _ => Err(polydb::DbError::Unsupported(
            "unsupported opcode/arity".into(),
        )),
    }
}

fn handle(engine: &WalEngine, message: Message) -> Message {
    use wire::*;
    let result = as_command(&message).and_then(|c| engine.execute(c));
    match result {
        Ok(Response::Ack) => Message {
            opcode: OK,
            args: vec![],
        },
        Ok(Response::Value(Some(value))) => Message {
            opcode: OK,
            args: vec![value],
        },
        Ok(Response::Value(None)) => Message {
            opcode: NONE,
            args: vec![],
        },
        Ok(Response::Items(items)) => {
            let args = items
                .into_iter()
                .flat_map(|(k, v)| [k.into_bytes(), v])
                .collect();
            Message { opcode: OK, args }
        }
        Ok(_) => Message {
            opcode: ERROR,
            args: vec![b"unsupported response".to_vec()],
        },
        Err(error) => Message {
            opcode: ERROR,
            args: vec![error.to_string().into_bytes()],
        },
    }
}

fn error(message: &str) -> Message {
    Message {
        opcode: wire::ERROR,
        args: vec![message.as_bytes().to_vec()],
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    if args.len() != 3 {
        eprintln!("Usage: polydb-worker <kv|document> <wal-path>");
        std::process::exit(2);
    }
    let model = DataModel::parse(&args[1]).ok_or("unsupported model")?;
    let engine = WalEngine::open(&args[2], model)?;
    let mut input = BufReader::new(stdin().lock());
    let mut output = BufWriter::new(stdout().lock());

    // First frame decides the protocol: HELLO negotiates, anything else is v1.
    let first = match wire::read_message_any(&mut input)? {
        Some((_, msg)) => msg,
        None => return Ok(()),
    };
    let version = if first.opcode == wire::HELLO {
        let client_versions = wire::parse_hello(&first)?;
        let chosen = wire::negotiate(&client_versions, &wire::SUPPORTED_VERSIONS)?;
        let caps = if chosen == PROTOCOL_VERSION_V2 {
            Capabilities::v2()
        } else {
            Capabilities::v1()
        };
        wire::write_message_with_version(&mut output, &wire::welcome(chosen, &caps), chosen)?;
        chosen
    } else {
        wire::write_message(&mut output, &handle(&engine, first))?;
        PROTOCOL_VERSION
    };

    let mut pending_deadline: Option<(u64, Instant)> = None;
    let mut cancel_next = false;
    while let Some((_, msg)) = wire::read_message_any(&mut input)? {
        let reply = if version == PROTOCOL_VERSION_V2 {
            match msg.opcode {
                wire::DEADLINE => match wire::parse_deadline(&msg) {
                    Ok((id, millis)) => {
                        pending_deadline =
                            Some((id, Instant::now() + Duration::from_millis(millis)));
                        Message {
                            opcode: wire::OK,
                            args: vec![],
                        }
                    }
                    Err(e) => error(&e.to_string()),
                },
                wire::CANCEL => match wire::parse_cancel(&msg) {
                    Ok(id) => {
                        if pending_deadline.map(|(pid, _)| pid == id).unwrap_or(false) {
                            pending_deadline = None;
                            cancel_next = true;
                        }
                        Message {
                            opcode: wire::OK,
                            args: vec![],
                        }
                    }
                    Err(e) => error(&e.to_string()),
                },
                wire::GOODBYE => {
                    wire::write_message_with_version(
                        &mut output,
                        &Message {
                            opcode: wire::OK,
                            args: vec![],
                        },
                        version,
                    )?;
                    return Ok(());
                }
                _ => {
                    if cancel_next {
                        cancel_next = false;
                        error("request cancelled")
                    } else if let Some((_, deadline)) = pending_deadline.take() {
                        if Instant::now() >= deadline {
                            error("deadline exceeded")
                        } else {
                            handle(&engine, msg)
                        }
                    } else {
                        handle(&engine, msg)
                    }
                }
            }
        } else {
            handle(&engine, msg)
        };
        wire::write_message_with_version(&mut output, &reply, version)?;
    }
    Ok(())
}
