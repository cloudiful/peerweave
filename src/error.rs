use std::fmt;
use std::time::Duration;

pub type PeerResult<T> = Result<T, PeerError>;

#[derive(Debug)]
pub enum PeerError {
    Io(std::io::Error),
    FrameTooLarge {
        size: usize,
        limit: usize,
    },
    InvalidFrame(String),
    Protocol(String),
    InvalidLimit(String),
    InvalidIdentity(String),
    Closed,
    Disconnected,
    StaleSession,
    IdleTimeout(Duration),
    WriteTimeout(Duration),
    Timeout(Duration),
    Cancelled,
    QueueFull,
    RequestLimit,
    UnknownPeer(String),
    CapabilityDenied {
        capability: String,
    },
    ForwardDenied {
        target: String,
        capability: String,
    },
    HandlerFailed,
    Remote {
        code: u16,
        message: String,
    },
    Transport {
        operation: &'static str,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl fmt::Display for PeerError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(formatter, "io error: {error}"),
            Self::FrameTooLarge { size, limit } => {
                write!(formatter, "frame size {size} exceeds limit {limit}")
            }
            Self::InvalidFrame(message) => write!(formatter, "invalid frame: {message}"),
            Self::Protocol(message) => write!(formatter, "protocol error: {message}"),
            Self::InvalidLimit(message) => write!(formatter, "invalid limit: {message}"),
            Self::InvalidIdentity(message) => write!(formatter, "invalid identity: {message}"),
            Self::Closed => formatter.write_str("connection closed"),
            Self::Disconnected => formatter.write_str("peer disconnected"),
            Self::StaleSession => formatter.write_str("stale session"),
            Self::IdleTimeout(duration) => write!(formatter, "idle timeout after {duration:?}"),
            Self::WriteTimeout(duration) => write!(formatter, "write timeout after {duration:?}"),
            Self::Timeout(duration) => write!(formatter, "request timeout after {duration:?}"),
            Self::Cancelled => formatter.write_str("operation cancelled"),
            Self::QueueFull => formatter.write_str("queue is full"),
            Self::RequestLimit => formatter.write_str("request limit reached"),
            Self::UnknownPeer(peer) => write!(formatter, "unknown peer: {peer}"),
            Self::CapabilityDenied { capability } => {
                write!(formatter, "capability denied: {capability}")
            }
            Self::ForwardDenied { target, capability } => {
                write!(formatter, "forward denied to {target} for {capability}")
            }
            Self::HandlerFailed => formatter.write_str("handler task failed"),
            Self::Remote { code, message } => {
                write!(formatter, "remote error ({code}): {message}")
            }
            Self::Transport { operation, source } => {
                write!(formatter, "transport error during {operation}: {source}")
            }
        }
    }
}

impl PeerError {
    pub fn operation(&self) -> Option<&'static str> {
        match self {
            Self::Transport { operation, .. } => Some(operation),
            _ => None,
        }
    }

    pub(crate) fn transport(
        operation: &'static str,
        source: Box<dyn std::error::Error + Send + Sync>,
    ) -> Self {
        Self::Transport { operation, source }
    }

    pub(crate) fn from_anyhow(operation: &'static str, error: anyhow::Error) -> Self {
        Self::transport(
            operation,
            error.reallocate_into_boxed_dyn_error_without_backtrace(),
        )
    }
}

impl std::error::Error for PeerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Transport { source, .. } => Some(source.as_ref()),
            _ => None,
        }
    }
}

impl From<std::io::Error> for PeerError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
