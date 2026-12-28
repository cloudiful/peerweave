use crate::error::{PeerError, PeerResult};
use crate::identity::PeerId;
use crate::limits::Limits;

pub const PROTOCOL_VERSION: u8 = 1;

const TAG_HELLO: u8 = 1;
const TAG_EVENT: u8 = 2;
const TAG_REQUEST: u8 = 3;
const TAG_RESPONSE: u8 = 4;
const TAG_ERROR: u8 = 5;
const TAG_CANCEL: u8 = 6;
const TAG_FORWARD: u8 = 7;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WireMessage {
    Hello {
        version: u8,
        session_id: u64,
    },
    Event {
        session_id: u64,
        payload: Vec<u8>,
    },
    Request {
        session_id: u64,
        request_id: u64,
        capability: String,
        payload: Vec<u8>,
    },
    Response {
        session_id: u64,
        request_id: u64,
        payload: Vec<u8>,
    },
    Error {
        session_id: u64,
        request_id: u64,
        code: u16,
        message: String,
    },
    Cancel {
        session_id: u64,
        request_id: u64,
    },
    Forward {
        session_id: u64,
        request_id: u64,
        target: String,
        capability: String,
        payload: Vec<u8>,
    },
}

impl WireMessage {
    pub fn session_id(&self) -> u64 {
        match self {
            Self::Hello { session_id, .. }
            | Self::Event { session_id, .. }
            | Self::Request { session_id, .. }
            | Self::Response { session_id, .. }
            | Self::Error { session_id, .. }
            | Self::Cancel { session_id, .. }
            | Self::Forward { session_id, .. } => *session_id,
        }
    }
}

fn push_u16(out: &mut Vec<u8>, value: u16) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn push_u32(out: &mut Vec<u8>, value: u32) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn push_u64(out: &mut Vec<u8>, value: u64) {
    out.extend_from_slice(&value.to_be_bytes());
}

fn push_string(out: &mut Vec<u8>, value: &str, max: usize, name: &str) -> PeerResult<()> {
    if value.is_empty() || value.len() > max {
        return Err(PeerError::InvalidIdentity(format!(
            "{name} length is out of range"
        )));
    }
    let length = u32::try_from(value.len())
        .map_err(|_| PeerError::InvalidIdentity(format!("{name} is too long")))?;
    push_u32(out, length);
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn check_payload(payload: &[u8], limits: &Limits) -> PeerResult<()> {
    if payload.len() > limits.max_payload_bytes {
        return Err(PeerError::FrameTooLarge {
            size: payload.len(),
            limit: limits.max_payload_bytes,
        });
    }
    Ok(())
}

pub fn encode_message(message: &WireMessage, limits: &Limits) -> PeerResult<Vec<u8>> {
    let mut out = Vec::new();
    match message {
        WireMessage::Hello {
            version,
            session_id,
        } => {
            out.push(TAG_HELLO);
            out.push(*version);
            push_u64(&mut out, *session_id);
        }
        WireMessage::Event {
            session_id,
            payload,
        } => {
            check_payload(payload, limits)?;
            out.push(TAG_EVENT);
            push_u64(&mut out, *session_id);
            out.extend_from_slice(payload);
        }
        WireMessage::Request {
            session_id,
            request_id,
            capability,
            payload,
        } => {
            check_payload(payload, limits)?;
            out.push(TAG_REQUEST);
            push_u64(&mut out, *session_id);
            push_u64(&mut out, *request_id);
            push_string(
                &mut out,
                capability,
                limits.max_capability_bytes,
                "capability",
            )?;
            out.extend_from_slice(payload);
        }
        WireMessage::Response {
            session_id,
            request_id,
            payload,
        } => {
            check_payload(payload, limits)?;
            out.push(TAG_RESPONSE);
            push_u64(&mut out, *session_id);
            push_u64(&mut out, *request_id);
            out.extend_from_slice(payload);
        }
        WireMessage::Error {
            session_id,
            request_id,
            code,
            message,
        } => {
            if message.is_empty() || message.len() > limits.max_error_bytes {
                return Err(PeerError::FrameTooLarge {
                    size: message.len(),
                    limit: limits.max_error_bytes,
                });
            }
            out.push(TAG_ERROR);
            push_u64(&mut out, *session_id);
            push_u64(&mut out, *request_id);
            push_u16(&mut out, *code);
            let length = u32::try_from(message.len()).map_err(|_| PeerError::FrameTooLarge {
                size: message.len(),
                limit: limits.max_error_bytes,
            })?;
            push_u32(&mut out, length);
            out.extend_from_slice(message.as_bytes());
        }
        WireMessage::Cancel {
            session_id,
            request_id,
        } => {
            out.push(TAG_CANCEL);
            push_u64(&mut out, *session_id);
            push_u64(&mut out, *request_id);
        }
        WireMessage::Forward {
            session_id,
            request_id,
            target,
            capability,
            payload,
        } => {
            check_payload(payload, limits)?;
            out.push(TAG_FORWARD);
            push_u64(&mut out, *session_id);
            push_u64(&mut out, *request_id);
            let target_id = PeerId::new(target.as_str());
            push_string(
                &mut out,
                target_id.as_str(),
                limits.max_peer_id_bytes,
                "target",
            )?;
            push_string(
                &mut out,
                capability,
                limits.max_capability_bytes,
                "capability",
            )?;
            out.extend_from_slice(payload);
        }
    }
    if out.len() > limits.max_frame_bytes {
        return Err(PeerError::FrameTooLarge {
            size: out.len(),
            limit: limits.max_frame_bytes,
        });
    }
    Ok(out)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn remaining(&self) -> &'a [u8] {
        &self.bytes[self.position..]
    }

    fn take_u8(&mut self) -> PeerResult<u8> {
        let value = *self
            .remaining()
            .first()
            .ok_or_else(|| PeerError::Protocol("truncated frame".to_string()))?;
        self.position += 1;
        Ok(value)
    }

    fn take_u16(&mut self) -> PeerResult<u16> {
        let bytes = self.take_exact(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn take_u32(&mut self) -> PeerResult<u32> {
        let bytes = self.take_exact(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn take_u64(&mut self) -> PeerResult<u64> {
        let bytes = self.take_exact(8)?;
        Ok(u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    fn take_exact(&mut self, length: usize) -> PeerResult<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| PeerError::Protocol("frame length overflow".to_string()))?;
        if end > self.bytes.len() {
            return Err(PeerError::Protocol("truncated frame".to_string()));
        }
        let slice = &self.bytes[self.position..end];
        self.position = end;
        Ok(slice)
    }

    fn take_string(&mut self, max: usize, name: &str) -> PeerResult<String> {
        let length = self.take_u32()? as usize;
        if length == 0 || length > max {
            return Err(PeerError::Protocol(format!(
                "{name} length is out of range"
            )));
        }
        let bytes = self.take_exact(length)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| PeerError::Protocol(format!("{name} is not utf-8")))
    }

    fn take_rest(&mut self, max_payload: usize) -> PeerResult<Vec<u8>> {
        let rest = self.remaining();
        if rest.len() > max_payload {
            return Err(PeerError::FrameTooLarge {
                size: rest.len(),
                limit: max_payload,
            });
        }
        self.position = self.bytes.len();
        Ok(rest.to_vec())
    }

    fn finish(&self) -> PeerResult<()> {
        if self.position == self.bytes.len() {
            Ok(())
        } else {
            Err(PeerError::Protocol(
                "frame contains trailing bytes".to_string(),
            ))
        }
    }
}

pub fn decode_message(bytes: &[u8], limits: &Limits) -> PeerResult<WireMessage> {
    if bytes.len() > limits.max_frame_bytes {
        return Err(PeerError::FrameTooLarge {
            size: bytes.len(),
            limit: limits.max_frame_bytes,
        });
    }
    let mut cursor = Cursor::new(bytes);
    let tag = cursor.take_u8()?;
    let message = match tag {
        TAG_HELLO => {
            let version = cursor.take_u8()?;
            if version != PROTOCOL_VERSION {
                return Err(PeerError::Protocol(format!(
                    "unsupported protocol version {version}"
                )));
            }
            let session_id = cursor.take_u64()?;
            if session_id == 0 {
                return Err(PeerError::Protocol("session id is zero".to_string()));
            }
            cursor.finish()?;
            WireMessage::Hello {
                version,
                session_id,
            }
        }
        TAG_EVENT => {
            let session_id = cursor.take_u64()?;
            let payload = cursor.take_rest(limits.max_payload_bytes)?;
            WireMessage::Event {
                session_id,
                payload,
            }
        }
        TAG_REQUEST => {
            let session_id = cursor.take_u64()?;
            let request_id = cursor.take_u64()?;
            let capability = cursor.take_string(limits.max_capability_bytes, "capability")?;
            let payload = cursor.take_rest(limits.max_payload_bytes)?;
            WireMessage::Request {
                session_id,
                request_id,
                capability,
                payload,
            }
        }
        TAG_RESPONSE => {
            let session_id = cursor.take_u64()?;
            let request_id = cursor.take_u64()?;
            let payload = cursor.take_rest(limits.max_payload_bytes)?;
            WireMessage::Response {
                session_id,
                request_id,
                payload,
            }
        }
        TAG_ERROR => {
            let session_id = cursor.take_u64()?;
            let request_id = cursor.take_u64()?;
            let code = cursor.take_u16()?;
            let length = cursor.take_u32()? as usize;
            if length == 0 || length > limits.max_error_bytes {
                return Err(PeerError::Protocol(
                    "error message length is out of range".to_string(),
                ));
            }
            let message_bytes = cursor.take_exact(length)?;
            let message = String::from_utf8(message_bytes.to_vec())
                .map_err(|_| PeerError::Protocol("error message is not utf-8".to_string()))?;
            cursor.finish()?;
            WireMessage::Error {
                session_id,
                request_id,
                code,
                message,
            }
        }
        TAG_CANCEL => {
            let session_id = cursor.take_u64()?;
            let request_id = cursor.take_u64()?;
            cursor.finish()?;
            WireMessage::Cancel {
                session_id,
                request_id,
            }
        }
        TAG_FORWARD => {
            let session_id = cursor.take_u64()?;
            let request_id = cursor.take_u64()?;
            let target = cursor.take_string(limits.max_peer_id_bytes, "target")?;
            let capability = cursor.take_string(limits.max_capability_bytes, "capability")?;
            let payload = cursor.take_rest(limits.max_payload_bytes)?;
            WireMessage::Forward {
                session_id,
                request_id,
                target,
                capability,
                payload,
            }
        }
        other => {
            return Err(PeerError::Protocol(format!("unknown message kind {other}")));
        }
    };
    Ok(message)
}
