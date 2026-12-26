use crate::model::{Capabilities, PROTOCOL_VERSION, PROTOCOL_VERSION_V2};
use crate::wire::{self, Message};
use crate::{Command, DataModel, DbError, Descriptor, Engine, Response, Result};
use std::io::{BufReader, BufWriter};
use std::process::{Child, ChildStdin, ChildStdout, Command as OsCommand, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

struct Pipes {
    child: Child,
    input: BufWriter<ChildStdin>,
    output: BufReader<ChildStdout>,
}
impl Drop for Pipes {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Map a command onto its wire opcode and arguments (shared by v1 and v2).
fn command_message(command: &Command) -> Message {
    use wire::*;
    let (op, args) = match command {
        Command::Ping => (PING, vec![]),
        Command::Put {
            namespace,
            key,
            value,
        } => (
            PUT,
            vec![
                namespace.as_bytes().to_vec(),
                key.as_bytes().to_vec(),
                value.clone(),
            ],
        ),
        Command::Get { namespace, key } => (
            GET,
            vec![namespace.as_bytes().to_vec(), key.as_bytes().to_vec()],
        ),
        Command::Delete { namespace, key } => (
            DELETE,
            vec![namespace.as_bytes().to_vec(), key.as_bytes().to_vec()],
        ),
        Command::Scan { namespace, prefix } => (
            SCAN,
            vec![namespace.as_bytes().to_vec(), prefix.as_bytes().to_vec()],
        ),
        Command::SqlExec { sql } => (SQL_EXEC, vec![sql.as_bytes().to_vec()]),
        Command::SqlQuery { sql } => (SQL_QUERY, vec![sql.as_bytes().to_vec()]),
    };
    Message { opcode: op, args }
}

/// Decode a worker response for the command that produced it.
fn decode_response(command: &Command, response: Message) -> Result<Response> {
    use wire::*;
    if response.opcode == ERROR {
        let details = response
            .args
            .first()
            .map(|v| str_arg(v))
            .transpose()?
            .unwrap_or_default();
        return Err(DbError::Plugin(details));
    }
    if response.opcode == NONE {
        return match command {
            Command::Get { .. } => Ok(Response::Value(None)),
            _ => Err(DbError::Plugin("unexpected NONE response".into())),
        };
    }
    if response.opcode != OK {
        return Err(DbError::Plugin("unknown worker response".into()));
    }
    match command {
        Command::Ping | Command::Put { .. } | Command::Delete { .. } | Command::SqlExec { .. } => {
            if !response.args.is_empty() {
                return Err(DbError::Plugin("expected empty ACK".into()));
            }
            Ok(Response::Ack)
        }
        Command::Get { .. } => {
            if response.args.len() != 1 {
                return Err(DbError::Plugin("expected one value".into()));
            }
            Ok(Response::Value(Some(response.args[0].clone())))
        }
        Command::Scan { .. } => {
            if !response.args.len().is_multiple_of(2) {
                return Err(DbError::Plugin("invalid scan item count".into()));
            }
            let mut items = Vec::new();
            for pair in response.args.as_chunks::<2>().0 {
                items.push((str_arg(&pair[0])?, pair[1].clone()));
            }
            Ok(Response::Items(items))
        }
        Command::SqlQuery { .. } => {
            if response.args.len() != 1 {
                return Err(DbError::Plugin(
                    "expected serialized SQL query result".into(),
                ));
            }
            Ok(Response::Text(str_arg(&response.args[0])?))
        }
    }
}

/// Untrusted plugins can be operated out of process, with one serialized IPC channel.
/// Limitation: V1 IPC has no request deadline; a hanging worker must be supervised externally.
pub struct ProcessEngine {
    descriptor: Descriptor,
    pipes: Mutex<Pipes>,
}

impl ProcessEngine {
    pub fn spawn(
        program: &str,
        args: &[&str],
        name: &str,
        model: DataModel,
        storage_id: &str,
    ) -> Result<Self> {
        let mut child = OsCommand::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| DbError::Plugin("stdin unavailable".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| DbError::Plugin("stdout unavailable".into()))?;
        let engine = Self {
            descriptor: Descriptor {
                name: name.into(),
                model,
                protocol: PROTOCOL_VERSION,
                storage_id: storage_id.into(),
            },
            pipes: Mutex::new(Pipes {
                child,
                input: BufWriter::new(stdin),
                output: BufReader::new(stdout),
            }),
        };
        engine.health()?;
        Ok(engine)
    }

    fn send(&self, msg: Message) -> Result<Message> {
        let mut pipes = self
            .pipes
            .lock()
            .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
        let Pipes { input, output, .. } = &mut *pipes;
        wire::write_message(input, &msg)?;
        wire::read_message(output)?.ok_or_else(|| DbError::Plugin("worker closed stdout".into()))
    }
}

impl Engine for ProcessEngine {
    fn descriptor(&self) -> Descriptor {
        self.descriptor.clone()
    }
    fn execute(&self, command: Command) -> Result<Response> {
        let response = self.send(command_message(&command))?;
        decode_response(&command, response)
    }
}

// ---------------------------------------------------------------------------
// P5.8: IPC v2 — negotiated handshake, deadlines, cancellation, GOODBYE.
// ---------------------------------------------------------------------------

struct V2Pipes {
    child: Mutex<Child>,
    input: Mutex<BufWriter<ChildStdin>>,
    output: Mutex<BufReader<ChildStdout>>,
    dead: AtomicBool,
    next_id: AtomicU64,
    last_id: AtomicU64,
}

/// Out-of-process engine speaking IPC v2. Adds over v1:
/// - HELLO/WELCOME capability negotiation at spawn,
/// - `execute_with_deadline`: a request that exceeds its deadline fails with
///   `Busy` and the hung worker is killed (no unbounded hang),
/// - `cancel_request`: cooperative cancellation of a pending request,
/// - `shutdown`: graceful GOODBYE handshake before the worker exits.
pub struct AsyncProcessEngine {
    descriptor: Descriptor,
    capabilities: Capabilities,
    pipes: Arc<V2Pipes>,
}

impl AsyncProcessEngine {
    pub fn spawn_v2(
        program: &str,
        args: &[&str],
        name: &str,
        model: DataModel,
        storage_id: &str,
    ) -> Result<Self> {
        let mut child = OsCommand::new(program)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| DbError::Plugin("stdin unavailable".into()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| DbError::Plugin("stdout unavailable".into()))?;
        let pipes = Arc::new(V2Pipes {
            child: Mutex::new(child),
            input: Mutex::new(BufWriter::new(stdin)),
            output: Mutex::new(BufReader::new(stdout)),
            dead: AtomicBool::new(false),
            next_id: AtomicU64::new(1),
            last_id: AtomicU64::new(0),
        });
        // Handshake: HELLO is stamped v1 so even a v1 worker can parse the
        // frame; a v2 worker answers WELCOME with the negotiated version.
        {
            let mut input = pipes
                .input
                .lock()
                .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
            wire::write_message(&mut *input, &wire::hello(&wire::SUPPORTED_VERSIONS))?;
        }
        let welcome = {
            let mut output = pipes
                .output
                .lock()
                .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
            match wire::read_message_any(&mut *output)? {
                Some((_, msg)) if msg.opcode == wire::WELCOME => msg,
                Some((_, msg)) => {
                    return Err(DbError::Incompatible(format!(
                        "expected WELCOME, got opcode {}",
                        msg.opcode
                    )))
                }
                None => {
                    return Err(DbError::Plugin(
                        "worker closed stdout during handshake".into(),
                    ))
                }
            }
        };
        let (version, capabilities) = wire::parse_welcome(&welcome)?;
        if version != PROTOCOL_VERSION_V2 {
            return Err(DbError::Incompatible(
                "worker negotiated IPC v1; AsyncProcessEngine requires v2".into(),
            ));
        }
        let engine = Self {
            descriptor: Descriptor {
                name: name.into(),
                model,
                protocol: version,
                storage_id: storage_id.into(),
            },
            capabilities,
            pipes,
        };
        engine.health()?;
        Ok(engine)
    }

    pub fn capabilities(&self) -> Capabilities {
        self.capabilities
    }

    pub fn protocol_version(&self) -> u16 {
        self.descriptor.protocol
    }

    /// Id assigned to the most recent deadline-bound request.
    pub fn last_request_id(&self) -> u64 {
        self.pipes.last_id.load(Ordering::SeqCst)
    }

    fn check_alive(&self) -> Result<()> {
        if self.pipes.dead.load(Ordering::SeqCst) {
            return Err(DbError::Busy("worker is dead".into()));
        }
        Ok(())
    }

    fn kill_worker(&self) {
        self.pipes.dead.store(true, Ordering::SeqCst);
        if let Ok(mut child) = self.pipes.child.lock() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    /// Send a v2 control frame and read its reply (used for CANCEL etc.).
    pub fn send_control(&self, msg: Message) -> Result<Message> {
        self.check_alive()?;
        {
            let mut input = self
                .pipes
                .input
                .lock()
                .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
            wire::write_message_with_version(&mut *input, &msg, PROTOCOL_VERSION_V2)?;
        }
        let mut output = self
            .pipes
            .output
            .lock()
            .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
        wire::read_message_with_version(&mut *output, PROTOCOL_VERSION_V2)?
            .ok_or_else(|| DbError::Plugin("worker closed stdout".into()))
    }

    /// Cooperatively cancel a pending request by id.
    pub fn cancel_request(&self, request_id: u64) -> Result<()> {
        let reply = self.send_control(wire::cancel(request_id))?;
        if reply.opcode != wire::OK {
            return Err(DbError::Plugin("cancel was not acknowledged".into()));
        }
        Ok(())
    }

    /// Execute with a hard deadline. On timeout the request fails with `Busy`
    /// and the worker is killed so a hung plugin cannot wedge the engine.
    pub fn execute_with_deadline(&self, command: &Command, timeout: Duration) -> Result<Response> {
        self.check_alive()?;
        let request_id = self.pipes.next_id.fetch_add(1, Ordering::SeqCst);
        self.pipes.last_id.store(request_id, Ordering::SeqCst);
        let millis = timeout.as_millis().min(u64::MAX as u128) as u64;
        let pipes = Arc::clone(&self.pipes);
        let msg = command_message(command);
        let command_clone = command.clone();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let result = (|| -> Result<Response> {
                {
                    let mut input = pipes
                        .input
                        .lock()
                        .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
                    wire::write_message_with_version(
                        &mut *input,
                        &wire::deadline(request_id, millis),
                        PROTOCOL_VERSION_V2,
                    )?;
                    wire::write_message_with_version(&mut *input, &msg, PROTOCOL_VERSION_V2)?;
                }
                let mut output = pipes
                    .output
                    .lock()
                    .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
                let response = wire::read_message_with_version(&mut *output, PROTOCOL_VERSION_V2)?
                    .ok_or_else(|| DbError::Plugin("worker closed stdout".into()))?;
                decode_response(&command_clone, response)
            })();
            let _ = tx.send(result);
        });
        match rx.recv_timeout(timeout) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.kill_worker();
                Err(DbError::Busy(format!(
                    "request {request_id} exceeded its deadline of {}ms; worker killed",
                    timeout.as_millis()
                )))
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                Err(DbError::Plugin("worker request thread died".into()))
            }
        }
    }

    /// Graceful shutdown: GOODBYE handshake, then wait for the worker to exit.
    pub fn shutdown(&self) -> Result<()> {
        if self.pipes.dead.load(Ordering::SeqCst) {
            return Ok(());
        }
        let reply = self.send_control(wire::goodbye());
        match reply {
            Ok(msg) if msg.opcode == wire::OK => {}
            Ok(_) => return Err(DbError::Plugin("GOODBYE was not acknowledged".into())),
            // Worker already gone: nothing to shake hands with.
            Err(_) => {}
        }
        self.pipes.dead.store(true, Ordering::SeqCst);
        if let Ok(mut child) = self.pipes.child.lock() {
            let _ = child.wait();
        }
        Ok(())
    }
}

impl Engine for AsyncProcessEngine {
    fn descriptor(&self) -> Descriptor {
        self.descriptor.clone()
    }
    fn execute(&self, command: Command) -> Result<Response> {
        self.check_alive()?;
        let msg = command_message(&command);
        {
            let mut input = self
                .pipes
                .input
                .lock()
                .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
            wire::write_message_with_version(&mut *input, &msg, PROTOCOL_VERSION_V2)?;
        }
        let mut output = self
            .pipes
            .output
            .lock()
            .map_err(|_| DbError::Plugin("worker lock poisoned".into()))?;
        let response = wire::read_message_with_version(&mut *output, PROTOCOL_VERSION_V2)?
            .ok_or_else(|| DbError::Plugin("worker closed stdout".into()))?;
        decode_response(&command, response)
    }
}

impl Drop for AsyncProcessEngine {
    fn drop(&mut self) {
        if !self.pipes.dead.load(Ordering::SeqCst) {
            self.kill_worker();
        }
    }
}
