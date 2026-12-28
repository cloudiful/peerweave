use crate::error::{PeerError, PeerResult};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameLimits {
    pub max_frame_bytes: usize,
}

impl FrameLimits {
    pub fn new(max_frame_bytes: usize) -> PeerResult<Self> {
        let limits = Self { max_frame_bytes };
        limits.validate()?;
        Ok(limits)
    }

    pub fn validate(&self) -> PeerResult<()> {
        if self.max_frame_bytes == 0 {
            return Err(PeerError::InvalidLimit(
                "max_frame_bytes must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }
}

impl Default for FrameLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WebSocketLimits {
    pub max_frame_bytes: usize,
    pub max_message_bytes: usize,
}

impl WebSocketLimits {
    pub fn new(max_frame_bytes: usize, max_message_bytes: usize) -> PeerResult<Self> {
        let limits = Self {
            max_frame_bytes,
            max_message_bytes,
        };
        limits.validate()?;
        Ok(limits)
    }

    pub fn validate(&self) -> PeerResult<()> {
        if self.max_frame_bytes == 0 || self.max_message_bytes == 0 {
            return Err(PeerError::InvalidLimit(
                "websocket limits must be greater than zero".to_string(),
            ));
        }
        if self.max_frame_bytes > self.max_message_bytes {
            return Err(PeerError::InvalidLimit(
                "max_frame_bytes cannot exceed max_message_bytes".to_string(),
            ));
        }
        Ok(())
    }
}

impl Default for WebSocketLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 1024 * 1024,
            max_message_bytes: 2 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Limits {
    pub max_frame_bytes: usize,
    pub max_payload_bytes: usize,
    pub max_capability_bytes: usize,
    pub max_peer_id_bytes: usize,
    pub max_error_bytes: usize,
    pub max_queue_frames: usize,
    pub max_queue_bytes: usize,
    pub max_in_flight: usize,
    pub max_events: usize,
    pub request_timeout: Duration,
    pub handler_timeout: Duration,
    pub forward_timeout: Duration,
    pub session_idle_timeout: Duration,
    pub write_timeout: Duration,
    pub queue_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame_bytes: 1024 * 1024,
            max_payload_bytes: 512 * 1024,
            max_capability_bytes: 128,
            max_peer_id_bytes: 256,
            max_error_bytes: 1024,
            max_queue_frames: 64,
            max_queue_bytes: 2 * 1024 * 1024,
            max_in_flight: 64,
            max_events: 256,
            request_timeout: Duration::from_secs(10),
            handler_timeout: Duration::from_secs(10),
            forward_timeout: Duration::from_secs(10),
            session_idle_timeout: Duration::from_secs(60),
            write_timeout: Duration::from_secs(10),
            queue_timeout: Duration::from_secs(5),
        }
    }
}

impl Limits {
    pub fn validate(&self) -> PeerResult<()> {
        let positive = [
            ("max_frame_bytes", self.max_frame_bytes),
            ("max_payload_bytes", self.max_payload_bytes),
            ("max_capability_bytes", self.max_capability_bytes),
            ("max_peer_id_bytes", self.max_peer_id_bytes),
            ("max_error_bytes", self.max_error_bytes),
            ("max_queue_frames", self.max_queue_frames),
            ("max_queue_bytes", self.max_queue_bytes),
            ("max_in_flight", self.max_in_flight),
            ("max_events", self.max_events),
        ];
        for (name, value) in positive {
            if value == 0 {
                return Err(PeerError::InvalidLimit(format!(
                    "{name} must be greater than zero"
                )));
            }
        }
        let required_frame = self.max_payload_bytes.checked_add(256).ok_or_else(|| {
            PeerError::InvalidLimit(
                "max_frame_bytes must leave room for protocol headers".to_string(),
            )
        })?;
        if required_frame > self.max_frame_bytes {
            return Err(PeerError::InvalidLimit(
                "max_frame_bytes must leave room for protocol headers".to_string(),
            ));
        }
        if self.max_queue_frames > u32::MAX as usize || self.max_queue_bytes > u32::MAX as usize {
            return Err(PeerError::InvalidLimit(
                "queue limits exceed supported range".to_string(),
            ));
        }
        let durations = [
            ("request_timeout", self.request_timeout),
            ("handler_timeout", self.handler_timeout),
            ("forward_timeout", self.forward_timeout),
            ("session_idle_timeout", self.session_idle_timeout),
            ("write_timeout", self.write_timeout),
            ("queue_timeout", self.queue_timeout),
        ];
        for (name, value) in durations {
            if value.is_zero() {
                return Err(PeerError::InvalidLimit(format!(
                    "{name} must be greater than zero"
                )));
            }
        }
        Ok(())
    }
}
