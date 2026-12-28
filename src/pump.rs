use crate::error::{PeerError, PeerResult};
use crate::stream::{MAX_PACKET, Stream};
use crate::transport::{PeerFrame, PeerReader, PeerWriter};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::time::timeout;

pub trait PacketCodec: Send + Sync {
    fn encode(&self, packet: &[u8]) -> PeerResult<Vec<u8>>;
    fn decode(&self, frame: PeerFrame) -> PeerResult<Vec<u8>>;
}

pub trait PumpHooks: Send {
    fn validate_inbound(&mut self, packet: &[u8], offered: u64) -> PeerResult<()> {
        let _ = (packet, offered);
        Ok(())
    }

    fn packet_received(&mut self, packet: &[u8]) {
        let _ = packet;
    }

    fn packet_sent(&mut self, packet: &[u8], end: u64) {
        let _ = (packet, end);
    }
}

impl PumpHooks for () {}

#[derive(Debug, Clone)]
pub struct StreamPumpConfig {
    pub idle_timeout: Duration,
    pub write_timeout: Duration,
    pub packet_wait: Duration,
    pub packet_limit: usize,
    pub initial_offset: Option<u64>,
}

impl Default for StreamPumpConfig {
    fn default() -> Self {
        Self {
            idle_timeout: Duration::from_secs(25),
            write_timeout: Duration::from_secs(10),
            packet_wait: Duration::from_secs(10),
            packet_limit: MAX_PACKET,
            initial_offset: None,
        }
    }
}

impl StreamPumpConfig {
    pub fn validate(&self) -> PeerResult<()> {
        if self.idle_timeout.is_zero() || self.write_timeout.is_zero() || self.packet_wait.is_zero()
        {
            return Err(PeerError::InvalidLimit(
                "pump durations must be greater than zero".to_string(),
            ));
        }
        if self.packet_limit <= crate::stream::PACKET_HEADER_BYTES || self.packet_limit > MAX_PACKET
        {
            return Err(PeerError::InvalidLimit(
                "pump packet limit is out of range".to_string(),
            ));
        }
        Ok(())
    }
}

fn transport_error(operation: &'static str, error: anyhow::Error) -> PeerError {
    PeerError::from_anyhow(operation, error)
}

async fn receive_packet<R: PeerReader + Send, C: PacketCodec>(
    reader: &mut R,
    codec: &C,
    idle_timeout: Duration,
    cancel: &crate::cancel::Cancel,
) -> PeerResult<Vec<u8>> {
    let frame = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(PeerError::Cancelled),
        result = timeout(idle_timeout, reader.recv()) => match result {
            Err(_) => return Err(PeerError::IdleTimeout(idle_timeout)),
            Ok(Err(error)) => return Err(transport_error("pump read", error)),
            Ok(Ok(None)) => return Err(PeerError::Disconnected),
            Ok(Ok(Some(frame))) => frame,
        },
    };
    codec.decode(frame)
}

pub async fn run_stream_pump<R, W, C, H>(
    mut reader: R,
    mut writer: W,
    stream: &Stream,
    codec: &C,
    hooks: H,
    config: StreamPumpConfig,
    cancel: crate::cancel::Cancel,
) -> PeerResult<()>
where
    R: PeerReader + Send,
    W: PeerWriter + Send,
    C: PacketCodec,
    H: PumpHooks,
{
    config.validate()?;
    cancel.check()?;
    let hooks = std::sync::Mutex::new(hooks);
    let offered = AtomicU64::new(0);
    let read = async {
        loop {
            let packet = receive_packet(&mut reader, codec, config.idle_timeout, &cancel).await?;
            let offered = offered.load(Ordering::Relaxed);
            hooks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .validate_inbound(&packet, offered)?;
            stream
                .ingest(&packet)
                .await
                .map_err(|error| transport_error("pump read", error))?;
            hooks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .packet_received(&packet);
        }
    };
    let write = async {
        let mut offset = config.initial_offset;
        loop {
            let (packet, next) = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(PeerError::Cancelled),
                result = stream.packet(offset, config.packet_wait) => result.map_err(|error| transport_error("pump write", error))?,
            };
            let sent = packet.len().min(config.packet_limit);
            let end = next - (packet.len() - sent) as u64;
            offered.store(end, Ordering::Relaxed);
            let encoded = codec.encode(&packet[..sent])?;
            let write = async {
                writer
                    .send_binary(encoded)
                    .await
                    .map_err(|error| transport_error("pump write", error))?;
                writer
                    .flush()
                    .await
                    .map_err(|error| transport_error("pump flush", error))
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(PeerError::Cancelled),
                result = timeout(config.write_timeout, write) => match result {
                    Err(_) => return Err(PeerError::WriteTimeout(config.write_timeout)),
                    Ok(result) => result?,
                },
            }
            hooks
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .packet_sent(&packet[..sent], end);
            offset = Some(end);
        }
    };
    tokio::pin!(read);
    tokio::pin!(write);
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(PeerError::Cancelled),
        result = &mut read => result,
        result = &mut write => result,
    };
    if result.is_ok() {
        return Err(PeerError::Closed);
    }
    result
}
