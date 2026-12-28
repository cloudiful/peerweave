use std::future::Future;

#[cfg(feature = "network")]
pub use crate::framed::{
    FramedReader, FramedWriter, connect_tcp, framed_io, framed_split, from_tcp,
};
#[cfg(feature = "websocket")]
pub use crate::websocket::{
    AxumPeerReader, AxumPeerWriter, TungstenitePeerReader, TungstenitePeerWriter,
    axum_peer_transport, tungstenite_peer_transport, websocket_config,
};

/// One frame of a peer link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerFrame {
    /// A text frame. The handshake frames are text frames.
    Text(String),
    /// A binary frame. The bridge messages are binary frames.
    Binary(Vec<u8>),
}

/// The reading half of a peer link.
pub trait PeerReader {
    fn transport(&self) -> Option<std::sync::Arc<super::stream::Transport>> {
        None
    }

    /// The next frame of the peer, or `None` when the link ended.
    fn recv(&mut self) -> impl Future<Output = anyhow::Result<Option<PeerFrame>>> + Send;
}

/// The writing half of a peer link.
pub trait PeerWriter {
    /// Write a binary frame.
    fn send_binary(&mut self, bytes: Vec<u8>) -> impl Future<Output = anyhow::Result<()>> + Send;
    /// Flush the written frames to the peer.
    fn flush(&mut self) -> impl Future<Output = anyhow::Result<()>> + Send;
}
