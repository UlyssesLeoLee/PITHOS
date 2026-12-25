use crate::error::Result;

pub const PROTOCOL_VERSION: u16 = 1;
/// P5.8: IPC v2 adds HELLO/WELCOME version negotiation, DEADLINE, CANCEL and
/// GOODBYE on top of the v1 frame format. v1 peers keep working unchanged.
pub const PROTOCOL_VERSION_V2: u16 = 2;

/// Optional protocol capabilities negotiated during the v2 handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Capabilities {
    pub deadline: bool,
    pub cancel: bool,
    pub graceful_shutdown: bool,
}

impl Capabilities {
    pub fn v1() -> Self {
        Self {
            deadline: false,
            cancel: false,
            graceful_shutdown: false,
        }
    }
    pub fn v2() -> Self {
        Self {
            deadline: true,
            cancel: true,
            graceful_shutdown: true,
        }
    }
    pub fn tokens(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.deadline {
            out.push("deadline");
        }
        if self.cancel {
            out.push("cancel");
        }
        if self.graceful_shutdown {
            out.push("goodbye");
        }
        out
    }
    pub fn from_tokens(s: &str) -> Result<Self> {
        let mut caps = Self::v1();
        for token in s.split(',').map(str::trim).filter(|t| !t.is_empty()) {
            match token {
                "deadline" => caps.deadline = true,
                "cancel" => caps.cancel = true,
                "goodbye" => caps.graceful_shutdown = true,
                other => {
                    return Err(crate::DbError::Invalid(format!(
                        "unknown capability token: {other}"
                    )))
                }
            }
        }
        Ok(caps)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataModel {
    KeyValue,
    Document,
    Relational,
    Graph,
    Vector,
}

impl DataModel {
    pub fn token(self) -> &'static str {
        match self {
            Self::KeyValue => "kv",
            Self::Document => "document",
            Self::Relational => "relational",
            Self::Graph => "graph",
            Self::Vector => "vector",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "kv" => Some(Self::KeyValue),
            "document" => Some(Self::Document),
            "relational" => Some(Self::Relational),
            "graph" => Some(Self::Graph),
            "vector" => Some(Self::Vector),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Descriptor {
    pub name: String,
    pub model: DataModel,
    pub protocol: u16,
    /// Stable dataset identity. Switching between different identities requires migration.
    pub storage_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Put {
        namespace: String,
        key: String,
        value: Vec<u8>,
    },
    Get {
        namespace: String,
        key: String,
    },
    Delete {
        namespace: String,
        key: String,
    },
    Scan {
        namespace: String,
        prefix: String,
    },
    SqlExec {
        sql: String,
    },
    SqlQuery {
        sql: String,
    },
    Ping,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    Ack,
    Value(Option<Vec<u8>>),
    Items(Vec<(String, Vec<u8>)>),
    Text(String),
}

pub trait Engine: Send + Sync {
    fn descriptor(&self) -> Descriptor;
    fn execute(&self, command: Command) -> Result<Response>;
    fn health(&self) -> Result<()> {
        match self.execute(Command::Ping)? {
            Response::Ack => Ok(()),
            _ => Err(crate::DbError::Plugin("health reply is not ACK".into())),
        }
    }
}
