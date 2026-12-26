use super::transport::{PeerFrame, PeerReader, PeerWriter};
use anyhow::{Result, ensure};
use std::{
    io::ErrorKind,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};
use tokio::io::{
    self, AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, ReadHalf, WriteHalf,
};
use tokio::time::{Sleep, sleep};
use tokio_serial::{SerialPort, SerialPortBuilderExt, SerialStream};

const START: u8 = 0x7e;
const END: u8 = 0x7f;
const ESCAPE: u8 = 0x7d;
const VERSION: u8 = 1;
const TEXT: u8 = 1;
const BINARY: u8 = 2;
const OVERHEAD: usize = 2 + 4;

pub struct SerialReader<T> {
    io: BufReader<ReadHalf<T>>,
    decoder: Decoder,
}

pub struct SerialWriter<T> {
    io: WriteHalf<T>,
    max_frame_bytes: usize,
    poisoned: bool,
}

pub struct NativeSerial {
    stream: SerialStream,
    retry: Option<Pin<Box<Sleep>>>,
}

impl AsyncRead for NativeSerial {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for NativeSerial {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        #[cfg(windows)]
        ready!(Pin::new(&mut self.stream).poll_flush(cx))?;
        loop {
            if let Some(retry) = &mut self.retry {
                ready!(retry.as_mut().poll(cx));
            }
            if self.stream.bytes_to_write()? == 0 {
                self.retry = None;
                return Poll::Ready(Ok(()));
            }
            self.retry = Some(Box::pin(sleep(Duration::from_millis(2))));
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }
}

pub fn open(
    port: &str,
    baud: u32,
    max_frame_bytes: usize,
) -> Result<(SerialReader<NativeSerial>, SerialWriter<NativeSerial>)> {
    let stream = tokio_serial::new(port, baud).open_native_async()?;
    from_serial(stream, max_frame_bytes)
}

pub fn from_serial(
    stream: SerialStream,
    max_frame_bytes: usize,
) -> Result<(SerialReader<NativeSerial>, SerialWriter<NativeSerial>)> {
    from_io(
        NativeSerial {
            stream,
            retry: None,
        },
        max_frame_bytes,
    )
}

pub fn from_io<T: AsyncRead + AsyncWrite + Send>(
    io: T,
    max_frame_bytes: usize,
) -> Result<(SerialReader<T>, SerialWriter<T>)> {
    ensure!(
        max_frame_bytes <= (isize::MAX as usize - 2) / 2 - OVERHEAD,
        "serial frame limit too large"
    );
    let (read, write) = io::split(io);
    Ok((
        SerialReader {
            io: BufReader::new(read),
            decoder: Decoder {
                state: State::Idle,
                body: Vec::new(),
                limit: max_frame_bytes + OVERHEAD,
            },
        },
        SerialWriter {
            io: write,
            max_frame_bytes,
            poisoned: false,
        },
    ))
}

enum State {
    Idle,
    Body,
    Escaped,
    Discard,
}

struct Decoder {
    state: State,
    body: Vec<u8>,
    limit: usize,
}

impl Decoder {
    fn push(&mut self, byte: u8) -> Option<PeerFrame> {
        match byte {
            START => {
                self.body.clear();
                self.state = State::Body;
            }
            END => {
                let complete = matches!(self.state, State::Body);
                self.state = State::Idle;
                if complete {
                    return self.decode();
                }
            }
            _ => match self.state {
                State::Idle | State::Discard => (),
                _ if self.body.len() == self.limit => self.state = State::Discard,
                State::Body if byte == ESCAPE => self.state = State::Escaped,
                State::Body => self.body.push(byte),
                State::Escaped => match byte ^ 0x20 {
                    value @ (START | END | ESCAPE) => {
                        self.body.push(value);
                        self.state = State::Body;
                    }
                    _ => self.state = State::Discard,
                },
            },
        }
        None
    }

    fn decode(&self) -> Option<PeerFrame> {
        let (data, crc) = self.body.split_last_chunk::<4>()?;
        if crc32fast::hash(data) != u32::from_be_bytes(*crc) {
            return None;
        }
        match data {
            [VERSION, TEXT, payload @ ..] => String::from_utf8(payload.to_vec())
                .ok()
                .map(PeerFrame::Text),
            [VERSION, BINARY, payload @ ..] => Some(PeerFrame::Binary(payload.to_vec())),
            _ => None,
        }
    }
}

impl<T: AsyncRead + AsyncWrite + Send> PeerReader for SerialReader<T> {
    async fn recv(&mut self) -> Result<Option<PeerFrame>> {
        loop {
            let bytes = self.io.fill_buf().await?;
            if bytes.is_empty() {
                if matches!(self.decoder.state, State::Idle) {
                    return Ok(None);
                }
                return Err(std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "truncated serial frame",
                )
                .into());
            }
            let mut iter = bytes.iter();
            let frame = iter.find_map(|&byte| self.decoder.push(byte));
            let consumed = bytes.len() - iter.len();
            self.io.consume(consumed);
            if frame.is_some() {
                return Ok(frame);
            }
        }
    }
}

impl<T: AsyncWrite> SerialWriter<T> {
    pub async fn send_frame(&mut self, frame: PeerFrame) -> Result<()> {
        ensure!(!self.poisoned, "serial write interrupted; reopen link");
        let (kind, payload) = match frame {
            PeerFrame::Text(text) => (TEXT, text.into_bytes()),
            PeerFrame::Binary(bytes) => (BINARY, bytes),
        };
        ensure!(
            payload.len() <= self.max_frame_bytes,
            "serial frame too large"
        );
        let header = [VERSION, kind];
        let mut crc = crc32fast::Hasher::new();
        crc.update(&header);
        crc.update(&payload);
        let mut wire = Vec::with_capacity(payload.len() + OVERHEAD + 2);
        wire.push(START);
        for byte in header
            .into_iter()
            .chain(payload)
            .chain(crc.finalize().to_be_bytes())
        {
            if matches!(byte, START | END | ESCAPE) {
                wire.extend([ESCAPE, byte ^ 0x20]);
            } else {
                wire.push(byte);
            }
        }
        wire.push(END);
        self.poisoned = true;
        self.io.write_all(&wire).await?;
        self.poisoned = false;
        Ok(())
    }
}

impl<T: AsyncWrite + Send> PeerWriter for SerialWriter<T> {
    async fn send_binary(&mut self, bytes: Vec<u8>) -> Result<()> {
        self.send_frame(PeerFrame::Binary(bytes)).await
    }

    async fn flush(&mut self) -> Result<()> {
        ensure!(!self.poisoned, "serial write interrupted; reopen link");
        self.poisoned = true;
        self.io.flush().await?;
        self.poisoned = false;
        Ok(())
    }
}
