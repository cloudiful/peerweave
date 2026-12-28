use crate::error::{PeerError, PeerResult};
use crate::limits::WebSocketLimits;
use crate::transport::{PeerFrame, PeerReader, PeerWriter};
use axum::extract::ws::{Message as AxumMessage, WebSocket};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::WebSocketConfig};

pub struct AxumPeerReader {
    reader: SplitStream<WebSocket>,
    limits: WebSocketLimits,
}

pub struct AxumPeerWriter {
    writer: SplitSink<WebSocket, AxumMessage>,
    limits: WebSocketLimits,
}

pub struct TungstenitePeerReader<S> {
    reader: SplitStream<WebSocketStream<S>>,
    limits: WebSocketLimits,
}

pub struct TungstenitePeerWriter<S> {
    writer: SplitSink<WebSocketStream<S>, WsMessage>,
    limits: WebSocketLimits,
}

pub fn axum_peer_transport(
    socket: WebSocket,
    limits: WebSocketLimits,
) -> (AxumPeerReader, AxumPeerWriter) {
    let (writer, reader) = socket.split();
    (
        AxumPeerReader { reader, limits },
        AxumPeerWriter { writer, limits },
    )
}

pub fn tungstenite_peer_transport<S>(
    socket: WebSocketStream<S>,
    limits: WebSocketLimits,
) -> (TungstenitePeerReader<S>, TungstenitePeerWriter<S>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let (writer, reader) = socket.split();
    (
        TungstenitePeerReader { reader, limits },
        TungstenitePeerWriter { writer, limits },
    )
}

pub fn websocket_config(limits: WebSocketLimits) -> WebSocketConfig {
    let mut config = WebSocketConfig::default();
    config.max_frame_size = Some(limits.max_frame_bytes);
    config.max_message_size = Some(limits.max_message_bytes);
    config
}

fn check_message_len(len: usize, limits: WebSocketLimits) -> PeerResult<()> {
    limits.validate()?;
    if len > limits.max_message_bytes {
        return Err(PeerError::FrameTooLarge {
            size: len,
            limit: limits.max_message_bytes,
        });
    }
    Ok(())
}

fn axum_transport_error(operation: &'static str, error: axum::Error) -> PeerError {
    PeerError::transport(operation, Box::new(error))
}

fn tungstenite_transport_error(
    operation: &'static str,
    error: tokio_tungstenite::tungstenite::Error,
) -> PeerError {
    PeerError::transport(operation, Box::new(error))
}

impl AxumPeerReader {
    pub async fn read_frame(&mut self) -> PeerResult<Option<PeerFrame>> {
        self.limits.validate()?;
        loop {
            let Some(next) = self.reader.next().await else {
                return Ok(None);
            };
            let message = next.map_err(|error| axum_transport_error("websocket read", error))?;
            match message {
                AxumMessage::Text(text) => {
                    let value = text.as_str().to_string();
                    check_message_len(value.len(), self.limits)?;
                    return Ok(Some(PeerFrame::Text(value)));
                }
                AxumMessage::Binary(bytes) => {
                    let value = bytes.to_vec();
                    check_message_len(value.len(), self.limits)?;
                    return Ok(Some(PeerFrame::Binary(value)));
                }
                AxumMessage::Ping(_) | AxumMessage::Pong(_) => continue,
                AxumMessage::Close(_) => return Ok(None),
            }
        }
    }
}

impl AxumPeerWriter {
    pub async fn write_frame(&mut self, frame: PeerFrame) -> PeerResult<()> {
        self.limits.validate()?;
        match frame {
            PeerFrame::Text(text) => {
                check_message_len(text.len(), self.limits)?;
                self.writer
                    .send(AxumMessage::Text(text.into()))
                    .await
                    .map_err(|error| axum_transport_error("websocket write", error))
            }
            PeerFrame::Binary(bytes) => {
                check_message_len(bytes.len(), self.limits)?;
                self.writer
                    .send(AxumMessage::Binary(bytes.into()))
                    .await
                    .map_err(|error| axum_transport_error("websocket write", error))
            }
        }
    }

    pub async fn write_binary(&mut self, bytes: Vec<u8>) -> PeerResult<()> {
        self.write_frame(PeerFrame::Binary(bytes)).await
    }

    pub async fn flush_frames(&mut self) -> PeerResult<()> {
        self.writer
            .flush()
            .await
            .map_err(|error| axum_transport_error("websocket flush", error))
    }
}

impl PeerReader for AxumPeerReader {
    async fn recv(&mut self) -> anyhow::Result<Option<PeerFrame>> {
        self.read_frame().await.map_err(anyhow::Error::from)
    }
}

impl PeerWriter for AxumPeerWriter {
    async fn send_binary(&mut self, bytes: Vec<u8>) -> anyhow::Result<()> {
        self.write_binary(bytes).await.map_err(anyhow::Error::from)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        self.flush_frames().await.map_err(anyhow::Error::from)
    }
}

impl<S> TungstenitePeerReader<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    pub async fn read_frame(&mut self) -> PeerResult<Option<PeerFrame>> {
        self.limits.validate()?;
        loop {
            let Some(next) = self.reader.next().await else {
                return Ok(None);
            };
            let message =
                next.map_err(|error| tungstenite_transport_error("websocket read", error))?;
            match message {
                WsMessage::Text(text) => {
                    let value = text.as_str().to_string();
                    check_message_len(value.len(), self.limits)?;
                    return Ok(Some(PeerFrame::Text(value)));
                }
                WsMessage::Binary(bytes) => {
                    let value = bytes.to_vec();
                    check_message_len(value.len(), self.limits)?;
                    return Ok(Some(PeerFrame::Binary(value)));
                }
                WsMessage::Ping(_) | WsMessage::Pong(_) | WsMessage::Frame(_) => continue,
                WsMessage::Close(_) => return Ok(None),
            }
        }
    }
}

impl<S> TungstenitePeerWriter<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    pub async fn write_frame(&mut self, frame: PeerFrame) -> PeerResult<()> {
        self.limits.validate()?;
        match frame {
            PeerFrame::Text(text) => {
                check_message_len(text.len(), self.limits)?;
                self.writer
                    .send(WsMessage::Text(text.into()))
                    .await
                    .map_err(|error| tungstenite_transport_error("websocket write", error))
            }
            PeerFrame::Binary(bytes) => {
                check_message_len(bytes.len(), self.limits)?;
                self.writer
                    .send(WsMessage::Binary(bytes.into()))
                    .await
                    .map_err(|error| tungstenite_transport_error("websocket write", error))
            }
        }
    }

    pub async fn write_binary(&mut self, bytes: Vec<u8>) -> PeerResult<()> {
        self.write_frame(PeerFrame::Binary(bytes)).await
    }

    pub async fn flush_frames(&mut self) -> PeerResult<()> {
        self.writer
            .flush()
            .await
            .map_err(|error| tungstenite_transport_error("websocket flush", error))
    }
}

impl<S> PeerReader for TungstenitePeerReader<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    async fn recv(&mut self) -> anyhow::Result<Option<PeerFrame>> {
        self.read_frame().await.map_err(anyhow::Error::from)
    }
}

impl<S> PeerWriter for TungstenitePeerWriter<S>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send,
{
    async fn send_binary(&mut self, bytes: Vec<u8>) -> anyhow::Result<()> {
        self.write_binary(bytes).await.map_err(anyhow::Error::from)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        self.flush_frames().await.map_err(anyhow::Error::from)
    }
}
