use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering};

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::Mutex;
use zurvan_common::{Address, BoxFuture, BoxedStream, PacketConn, Result, ZurvanError};

use super::xudp::{XudpFrame, XudpStatus, decode_xudp_frame, encode_xudp_frame, xudp_opt};

struct Reader {
    stream: ReadHalf<BoxedStream>,
    pending: BytesMut,
    destination: Option<Address>,
}

impl Reader {
    async fn fill(&mut self, needed: usize) -> Result<()> {
        while self.pending.len() < needed {
            if self.stream.read_buf(&mut self.pending).await? == 0 {
                if self.pending.is_empty() {
                    return Err(ZurvanError::Closed("VLESS UDP peer closed"));
                }
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
        }
        Ok(())
    }

    async fn frame(&mut self, mux: bool) -> Result<BytesMut> {
        self.fill(2).await?;
        let mut end = 2 + usize::from(u16::from_be_bytes([self.pending[0], self.pending[1]]));
        self.fill(end).await?;
        if mux && end >= 6 && self.pending[5] & xudp_opt::DATA != 0 {
            self.fill(end + 2).await?;
            end += 2 + usize::from(u16::from_be_bytes([
                self.pending[end],
                self.pending[end + 1],
            ]));
            self.fill(end).await?;
        }
        Ok(self.pending.split_to(end))
    }
}

struct Writer {
    stream: WriteHalf<BoxedStream>,
    first: bool,
}

pub(super) struct Datagrams {
    reader: Mutex<Reader>,
    writer: Mutex<Writer>,
    mux: bool,
    session: AtomicU16,
    local: SocketAddr,
}

impl Datagrams {
    pub(super) fn client(stream: BoxedStream, fixed: Option<Address>) -> Self {
        Self::new(stream, fixed, SocketAddr::from(([127, 0, 0, 1], 0)), true)
    }

    pub(super) fn server(stream: BoxedStream, fixed: Option<Address>, local: SocketAddr) -> Self {
        Self::new(stream, fixed, local, false)
    }

    fn new(stream: BoxedStream, fixed: Option<Address>, local: SocketAddr, client: bool) -> Self {
        let (r, w) = tokio::io::split(stream);
        Self {
            mux: fixed.is_none(),
            reader: Mutex::new(Reader {
                stream: r,
                pending: BytesMut::with_capacity(2048),
                destination: fixed,
            }),
            writer: Mutex::new(Writer {
                stream: w,
                first: client,
            }),
            session: AtomicU16::new(1),
            local,
        }
    }
}

impl PacketConn for Datagrams {
    fn recv_from<'a>(&'a self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<(usize, Address)>> {
        Box::pin(async move {
            let mut reader = self.reader.lock().await;
            loop {
                let wire = reader.frame(self.mux).await?;
                let data;
                let payload = if self.mux {
                    let (frame, _) = decode_xudp_frame(&wire)?;
                    if frame.option & xudp_opt::ERROR != 0 {
                        return Err(ZurvanError::Protocol("XUDP peer error".into()));
                    }
                    match frame.status {
                        XudpStatus::End => return Err(ZurvanError::Closed("XUDP session ended")),
                        XudpStatus::KeepAlive => continue,
                        XudpStatus::Keep | XudpStatus::New => {}
                    }
                    if frame.status == XudpStatus::New
                        || self.session.load(Ordering::Relaxed) != frame.session_id
                    {
                        reader.destination = None;
                    }
                    self.session.store(frame.session_id, Ordering::Relaxed);
                    if frame.destination.is_some() {
                        reader.destination = frame.destination;
                    }
                    if frame.option & xudp_opt::DATA == 0 {
                        continue;
                    }
                    data = frame.payload;
                    data.as_slice()
                } else {
                    &wire[2..]
                };
                let dest = reader.destination.clone().ok_or_else(|| {
                    ZurvanError::InvalidAddress("missing XUDP destination".into())
                })?;
                let n = buf.len().min(payload.len());
                buf[..n].copy_from_slice(&payload[..n]);
                return Ok((n, dest));
            }
        })
    }

    fn send_to<'a>(&'a self, buf: &'a [u8], target: &'a Address) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let mut writer = self.writer.lock().await;
            if self.mux {
                let wire = encode_xudp_frame(&XudpFrame {
                    session_id: self.session.load(Ordering::Relaxed),
                    status: if writer.first {
                        XudpStatus::New
                    } else {
                        XudpStatus::Keep
                    },
                    option: xudp_opt::DATA,
                    destination: Some(target.clone()),
                    global_id: None,
                    payload: buf.to_vec(),
                })?;
                writer.stream.write_all(&wire).await?;
                writer.first = false;
            } else {
                let len = u16::try_from(buf.len()).map_err(|_| {
                    ZurvanError::Protocol("VLESS UDP packet exceeds 65535 bytes".into())
                })?;
                writer.stream.write_u16(len).await?;
                writer.stream.write_all(buf).await?;
            }
            writer.stream.flush().await?;
            Ok(buf.len())
        })
    }

    fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.local)
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.writer.lock().await.stream.shutdown().await?;
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::timeout;

    #[tokio::test]
    async fn cancellation_preserves_partial_datagrams() -> Result<()> {
        let local = SocketAddr::from(([127, 0, 0, 1], 443));
        let target = Address::from_socket_addr(local);
        for mux in [false, true] {
            let (mut tx, rx) = tokio::io::duplex(128);
            let server = Datagrams::server(Box::new(rx), (!mux).then(|| target.clone()), local);
            let wire = if mux {
                encode_xudp_frame(&XudpFrame {
                    session_id: 2,
                    status: XudpStatus::New,
                    option: xudp_opt::DATA,
                    destination: Some(target.clone()),
                    global_id: None,
                    payload: b"ping".to_vec(),
                })?
            } else {
                b"\x00\x04ping".to_vec()
            };
            let mut buf = [0; 4];
            for chunk in [&wire[..1], &wire[1..wire.len() - 2]] {
                tx.write_all(chunk).await?;
                assert!(
                    timeout(Duration::from_millis(10), server.recv_from(&mut buf))
                        .await
                        .is_err()
                );
            }
            tx.write_all(&wire[wire.len() - 2..]).await?;
            tx.shutdown().await?;
            assert_eq!(server.recv_from(&mut buf).await?, (4, target.clone()));
            assert_eq!(&buf, b"ping");
            assert!(matches!(
                server.recv_from(&mut buf).await,
                Err(ZurvanError::Closed(_))
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn xudp_roundtrip_preserves_each_destination() -> Result<()> {
        let local = SocketAddr::from(([127, 0, 0, 1], 443));
        let (a, b) = tokio::io::duplex(256);
        let client = Datagrams::client(Box::new(a), None);
        let server = Datagrams::server(Box::new(b), None, local);
        let mut buf = [0; 4];
        for dest in [
            Address::from_socket_addr(local),
            Address::from_socket_addr(SocketAddr::from(([0u16, 0, 0, 0, 0, 0, 0, 1], 443))),
            Address::from_domain("dual.test", 443),
        ] {
            client.send_to(b"ping", &dest).await?;
            assert_eq!(server.recv_from(&mut buf).await?, (4, dest.clone()));
            assert_eq!(&buf, b"ping");
            server.send_to(b"pong", &dest).await?;
            assert_eq!(client.recv_from(&mut buf).await?, (4, dest));
            assert_eq!(&buf, b"pong");
        }
        Ok(())
    }
}
