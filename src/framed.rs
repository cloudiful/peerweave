use crate::error::{PeerError, PeerResult};
use crate::limits::FrameLimits;
use crate::transport::{PeerFrame, PeerReader, PeerWriter};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;

const HEADER_BYTES: usize = 5;
const KIND_TEXT: u8 = 0;
const KIND_BINARY: u8 = 1;

pub struct FramedReader<R> {
    reader: R,
    limits: FrameLimits,
}

pub struct FramedWriter<W> {
    writer: W,
    limits: FrameLimits,
}

pub type FramedReadHalf<T> = FramedReader<ReadHalf<T>>;
pub type FramedWriteHalf<T> = FramedWriter<WriteHalf<T>>;
pub type FramedIo<T> = (FramedReadHalf<T>, FramedWriteHalf<T>);

impl<R: AsyncRead + Unpin> FramedReader<R> {
    pub fn new(reader: R, limits: FrameLimits) -> PeerResult<Self> {
        limits.validate()?;
        Ok(Self { reader, limits })
    }

    pub async fn read_frame(&mut self) -> PeerResult<Option<PeerFrame>> {
        let mut kind = [0_u8; 1];
        if self.reader.read(&mut kind).await? == 0 {
            return Ok(None);
        }
        let mut length = [0_u8; 4];
        self.reader.read_exact(&mut length).await?;
        let size = u32::from_be_bytes(length) as usize;
        if size > self.limits.max_frame_bytes {
            return Err(PeerError::FrameTooLarge {
                size,
                limit: self.limits.max_frame_bytes,
            });
        }
        let mut payload = vec![0_u8; size];
        self.reader.read_exact(&mut payload).await?;
        match kind[0] {
            KIND_TEXT => {
                let text = String::from_utf8(payload)
                    .map_err(|_| PeerError::InvalidFrame("text frame is not utf-8".to_string()))?;
                Ok(Some(PeerFrame::Text(text)))
            }
            KIND_BINARY => Ok(Some(PeerFrame::Binary(payload))),
            other => Err(PeerError::InvalidFrame(format!(
                "unknown frame kind {other}"
            ))),
        }
    }
}

impl<W: AsyncWrite + Unpin> FramedWriter<W> {
    pub fn new(writer: W, limits: FrameLimits) -> PeerResult<Self> {
        limits.validate()?;
        Ok(Self { writer, limits })
    }

    pub async fn write_frame(&mut self, frame: PeerFrame) -> PeerResult<()> {
        let (kind, payload) = match frame {
            PeerFrame::Text(text) => (KIND_TEXT, text.into_bytes()),
            PeerFrame::Binary(bytes) => (KIND_BINARY, bytes),
        };
        if payload.len() > self.limits.max_frame_bytes {
            return Err(PeerError::FrameTooLarge {
                size: payload.len(),
                limit: self.limits.max_frame_bytes,
            });
        }
        let size = u32::try_from(payload.len()).map_err(|_| PeerError::FrameTooLarge {
            size: payload.len(),
            limit: self.limits.max_frame_bytes,
        })?;
        let mut header = [0_u8; HEADER_BYTES];
        header[0] = kind;
        header[1..].copy_from_slice(&size.to_be_bytes());
        self.writer.write_all(&header).await?;
        self.writer.write_all(&payload).await?;
        Ok(())
    }

    pub async fn write_binary(&mut self, bytes: Vec<u8>) -> PeerResult<()> {
        self.write_frame(PeerFrame::Binary(bytes)).await
    }

    pub async fn flush_frames(&mut self) -> PeerResult<()> {
        self.writer.flush().await?;
        Ok(())
    }

    pub async fn shutdown(&mut self) -> PeerResult<()> {
        self.writer.shutdown().await?;
        Ok(())
    }
}

impl<R: AsyncRead + Unpin + Send> PeerReader for FramedReader<R> {
    async fn recv(&mut self) -> anyhow::Result<Option<PeerFrame>> {
        self.read_frame().await.map_err(anyhow::Error::from)
    }
}

impl<W: AsyncWrite + Unpin + Send> PeerWriter for FramedWriter<W> {
    async fn send_binary(&mut self, bytes: Vec<u8>) -> anyhow::Result<()> {
        self.write_binary(bytes).await.map_err(anyhow::Error::from)
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        self.flush_frames().await.map_err(anyhow::Error::from)
    }
}

pub fn framed_split<R, W>(
    reader: R,
    writer: W,
    limits: FrameLimits,
) -> PeerResult<(FramedReader<R>, FramedWriter<W>)>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    Ok((
        FramedReader::new(reader, limits)?,
        FramedWriter::new(writer, limits)?,
    ))
}

pub fn framed_io<T>(io: T, limits: FrameLimits) -> PeerResult<FramedIo<T>>
where
    T: AsyncRead + AsyncWrite,
{
    let (reader, writer) = tokio::io::split(io);
    framed_split(reader, writer, limits)
}

pub fn from_tcp(stream: TcpStream, limits: FrameLimits) -> PeerResult<FramedIo<TcpStream>> {
    framed_io(stream, limits)
}

pub async fn connect_tcp(
    addr: impl tokio::net::ToSocketAddrs,
    limits: FrameLimits,
) -> PeerResult<FramedIo<TcpStream>> {
    let stream = TcpStream::connect(addr).await?;
    from_tcp(stream, limits)
}
