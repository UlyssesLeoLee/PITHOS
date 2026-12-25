//! Length-prefixed binary IPC; no tabs/newlines or delimiter injection.
//! Frame: u32 payload size (LE), u16 protocol, u8 opcode, u8 argument_count,
//! repeated (u32 byte_length, bytes). Max frame = 8 MiB.
//!
//! P5.8: protocol v2 keeps the same frame format and adds HELLO/WELCOME
//! version negotiation plus DEADLINE/CANCEL/GOODBYE control opcodes.
use crate::model::{Capabilities, PROTOCOL_VERSION, PROTOCOL_VERSION_V2};
use crate::{DbError, Result};
use std::io::{Read, Write};

pub const MAX_FRAME: usize = 8 * 1024 * 1024;
pub const PING: u8 = 1;
pub const PUT: u8 = 2;
pub const GET: u8 = 3;
pub const DELETE: u8 = 4;
pub const SCAN: u8 = 5;
pub const SQL_EXEC: u8 = 6;
pub const SQL_QUERY: u8 = 7;
/// v2 control opcodes (P5.8).
pub const HELLO: u8 = 8;
pub const WELCOME: u8 = 9;
pub const DEADLINE: u8 = 10;
pub const CANCEL: u8 = 11;
pub const GOODBYE: u8 = 12;
pub const OK: u8 = 100;
pub const ERROR: u8 = 101;
pub const NONE: u8 = 102;

/// Protocol versions this build speaks, oldest first.
pub const SUPPORTED_VERSIONS: [u16; 2] = [PROTOCOL_VERSION, PROTOCOL_VERSION_V2];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub opcode: u8,
    pub args: Vec<Vec<u8>>,
}

pub fn write_message(out: impl Write, msg: &Message) -> Result<()> {
    write_message_with_version(out, msg, PROTOCOL_VERSION)
}

pub fn read_message(input: impl Read) -> Result<Option<Message>> {
    read_message_with_version(input, PROTOCOL_VERSION)
}

/// Write a frame stamped with an explicitly negotiated protocol version.
pub fn write_message_with_version(mut out: impl Write, msg: &Message, protocol: u16) -> Result<()> {
    if msg.args.len() > u8::MAX as usize {
        return Err(DbError::Invalid("too many IPC arguments".into()));
    }
    let size: usize = 4 + msg.args.iter().map(|a| 4 + a.len()).sum::<usize>();
    if size > MAX_FRAME {
        return Err(DbError::Invalid("IPC frame exceeds 8 MiB".into()));
    }
    out.write_all(&(size as u32).to_le_bytes())?;
    out.write_all(&protocol.to_le_bytes())?;
    out.write_all(&[msg.opcode, msg.args.len() as u8])?;
    for arg in &msg.args {
        out.write_all(&(arg.len() as u32).to_le_bytes())?;
        out.write_all(arg)?;
    }
    out.flush()?;
    Ok(())
}

/// Read a frame, requiring the negotiated protocol version.
pub fn read_message_with_version(mut input: impl Read, protocol: u16) -> Result<Option<Message>> {
    let mut size = [0u8; 4];
    let first = input.read(&mut size[..1])?;
    if first == 0 {
        return Ok(None);
    }
    input.read_exact(&mut size[1..])?;
    let size = u32::from_le_bytes(size) as usize;
    if !(4..=MAX_FRAME).contains(&size) {
        return Err(DbError::Invalid("invalid IPC frame size".into()));
    }
    let mut buf = vec![0u8; size];
    input.read_exact(&mut buf)?;
    let ver = u16::from_le_bytes(buf[0..2].try_into().unwrap());
    if ver != protocol {
        return Err(DbError::Incompatible("IPC protocol mismatch".into()));
    }
    let opcode = buf[2];
    let count = buf[3] as usize;
    let mut args = Vec::with_capacity(count);
    let mut cursor = 4usize;
    for _ in 0..count {
        if size - cursor < 4 {
            return Err(DbError::Invalid("truncated IPC argument header".into()));
        }
        let len = u32::from_le_bytes(buf[cursor..cursor + 4].try_into().unwrap()) as usize;
        cursor += 4;
        if len > size - cursor {
            return Err(DbError::Invalid("truncated IPC argument".into()));
        }
        args.push(buf[cursor..cursor + len].to_vec());
        cursor += len;
    }
    if cursor != size {
        return Err(DbError::Invalid("IPC trailing bytes".into()));
    }
    Ok(Some(Message { opcode, args }))
}

/// Read one frame accepting either supported protocol version; returns the
/// stamped version alongside the message so a handshake can negotiate.
pub fn read_message_any<R: Read>(input: &mut R) -> Result<Option<(u16, Message)>> {
    let mut header = [0u8; 4];
    match input.read_exact(&mut header) {
        Ok(()) => (),
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let size = u32::from_le_bytes(header) as usize;
    if !(4..=MAX_FRAME).contains(&size) {
        return Err(DbError::Invalid(format!("invalid IPC frame length {size}")));
    }
    let mut body = vec![0u8; size];
    input.read_exact(&mut body)?;
    let version = u16::from_le_bytes([body[0], body[1]]);
    if version != PROTOCOL_VERSION && version != PROTOCOL_VERSION_V2 {
        return Err(DbError::Incompatible(format!(
            "protocol {version} is not supported by this server"
        )));
    }
    let argc = body[3] as usize;
    let mut pos = 4;
    let mut args = Vec::with_capacity(argc);
    for _ in 0..argc {
        if pos + 4 > body.len() {
            return Err(DbError::Invalid("truncated IPC argument length".into()));
        }
        let n = u32::from_le_bytes(body[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        if pos + n > body.len() {
            return Err(DbError::Invalid("truncated IPC argument".into()));
        }
        args.push(body[pos..pos + n].to_vec());
        pos += n;
    }
    if pos != body.len() {
        return Err(DbError::Invalid("IPC frame has trailing bytes".into()));
    }
    Ok(Some((
        version,
        Message {
            opcode: body[2],
            args,
        },
    )))
}

/// Pick the highest protocol version both peers support (v2 handshake).
pub fn negotiate(client: &[u16], server: &[u16]) -> Result<u16> {
    client
        .iter()
        .filter(|v| server.contains(v))
        .max()
        .copied()
        .ok_or_else(|| DbError::Incompatible("no shared IPC protocol version".into()))
}

/// HELLO carries the client's supported versions as decimal strings.
pub fn hello(versions: &[u16]) -> Message {
    Message {
        opcode: HELLO,
        args: versions
            .iter()
            .map(|v| v.to_string().into_bytes())
            .collect(),
    }
}

/// WELCOME carries the chosen version and the server capability tokens.
pub fn welcome(version: u16, caps: &Capabilities) -> Message {
    Message {
        opcode: WELCOME,
        args: vec![
            version.to_string().into_bytes(),
            caps.tokens().join(",").into_bytes(),
        ],
    }
}

pub fn parse_hello(msg: &Message) -> Result<Vec<u16>> {
    if msg.opcode != HELLO {
        return Err(DbError::Invalid("expected HELLO".into()));
    }
    msg.args
        .iter()
        .map(|a| {
            str_arg(a)?
                .parse::<u16>()
                .map_err(|_| DbError::Invalid("bad HELLO version".into()))
        })
        .collect()
}

pub fn parse_welcome(msg: &Message) -> Result<(u16, Capabilities)> {
    if msg.opcode != WELCOME || msg.args.len() != 2 {
        return Err(DbError::Invalid(
            "expected WELCOME(version, capabilities)".into(),
        ));
    }
    let version = str_arg(&msg.args[0])?
        .parse::<u16>()
        .map_err(|_| DbError::Invalid("bad WELCOME version".into()))?;
    let caps = Capabilities::from_tokens(&str_arg(&msg.args[1])?)?;
    Ok((version, caps))
}

/// DEADLINE(request_id, millis): bound the next request's execution time.
pub fn deadline(request_id: u64, millis: u64) -> Message {
    Message {
        opcode: DEADLINE,
        args: vec![
            request_id.to_string().into_bytes(),
            millis.to_string().into_bytes(),
        ],
    }
}

/// CANCEL(request_id): cooperatively cancel a pending deadline/request.
pub fn cancel(request_id: u64) -> Message {
    Message {
        opcode: CANCEL,
        args: vec![request_id.to_string().into_bytes()],
    }
}

/// GOODBYE: graceful shutdown; the peer ACKs and exits.
pub fn goodbye() -> Message {
    Message {
        opcode: GOODBYE,
        args: vec![],
    }
}

pub fn parse_deadline(msg: &Message) -> Result<(u64, u64)> {
    if msg.opcode != DEADLINE || msg.args.len() != 2 {
        return Err(DbError::Invalid(
            "expected DEADLINE(request_id, millis)".into(),
        ));
    }
    let id = str_arg(&msg.args[0])?
        .parse::<u64>()
        .map_err(|_| DbError::Invalid("bad DEADLINE request id".into()))?;
    let millis = str_arg(&msg.args[1])?
        .parse::<u64>()
        .map_err(|_| DbError::Invalid("bad DEADLINE millis".into()))?;
    Ok((id, millis))
}

pub fn parse_cancel(msg: &Message) -> Result<u64> {
    if msg.opcode != CANCEL || msg.args.len() != 1 {
        return Err(DbError::Invalid("expected CANCEL(request_id)".into()));
    }
    str_arg(&msg.args[0])?
        .parse::<u64>()
        .map_err(|_| DbError::Invalid("bad CANCEL request id".into()))
}

pub fn str_arg(bytes: &[u8]) -> Result<String> {
    String::from_utf8(bytes.to_vec())
        .map_err(|_| DbError::Invalid("invalid UTF-8 IPC argument".into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wire_round_trip() {
        let msg = Message {
            opcode: PUT,
            args: vec![b"a\0b\n".to_vec(), vec![0, 1, 2, 3]],
        };
        let mut bytes = Vec::new();
        write_message(&mut bytes, &msg).unwrap();
        assert_eq!(read_message(bytes.as_slice()).unwrap(), Some(msg));
    }
    #[test]
    fn rejects_oversize_or_tiny_frames() {
        assert!(read_message(&mut (MAX_FRAME as u32 + 1).to_le_bytes().as_slice()).is_err());
        assert!(read_message(&mut 3u32.to_le_bytes().as_slice()).is_err());
    }

    #[test]
    fn v2_frame_round_trip() {
        let msg = Message {
            opcode: PING,
            args: vec![b"hi".to_vec()],
        };
        let mut wire_bytes = Vec::new();
        write_message_with_version(&mut wire_bytes, &msg, PROTOCOL_VERSION_V2).unwrap();
        let (version, got) = read_message_any(&mut wire_bytes.as_slice())
            .unwrap()
            .unwrap();
        assert_eq!(version, PROTOCOL_VERSION_V2);
        assert_eq!(got, msg);
        assert_eq!(
            read_message_with_version(&mut wire_bytes.as_slice(), PROTOCOL_VERSION_V2)
                .unwrap()
                .unwrap(),
            msg
        );
        // A v1 reader must reject a v2-stamped frame, and vice versa.
        assert!(read_message(&mut wire_bytes.as_slice()).is_err());
    }

    #[test]
    fn hello_welcome_negotiation() {
        let hello = hello(&SUPPORTED_VERSIONS);
        assert_eq!(
            parse_hello(&hello).unwrap(),
            vec![PROTOCOL_VERSION, PROTOCOL_VERSION_V2]
        );
        let chosen = negotiate(
            &[PROTOCOL_VERSION, PROTOCOL_VERSION_V2],
            &SUPPORTED_VERSIONS,
        )
        .unwrap();
        assert_eq!(chosen, PROTOCOL_VERSION_V2);
        let caps = Capabilities::v2();
        let welcome = welcome(chosen, &caps);
        let (version, got_caps) = parse_welcome(&welcome).unwrap();
        assert_eq!(version, PROTOCOL_VERSION_V2);
        assert_eq!(got_caps, caps);
        // A v1-only peer negotiates down to v1.
        assert_eq!(
            negotiate(&[PROTOCOL_VERSION], &SUPPORTED_VERSIONS).unwrap(),
            PROTOCOL_VERSION
        );
        // No shared version is a hard error.
        assert!(negotiate(&[9], &SUPPORTED_VERSIONS).is_err());
    }

    #[test]
    fn deadline_cancel_goodbye_frames() {
        let (id, millis) = parse_deadline(&deadline(42, 250)).unwrap();
        assert_eq!((id, millis), (42, 250));
        assert_eq!(parse_cancel(&cancel(42)).unwrap(), 42);
        assert_eq!(goodbye().opcode, GOODBYE);
        assert!(parse_deadline(&cancel(1)).is_err());
        assert!(parse_cancel(&goodbye()).is_err());
    }
}
