use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};

use dashmap::DashMap;
use tokio::net::UdpSocket;
use zurvan_common::{
    Address, BoxFuture, BoxedPacketConn, BoxedStream, Dialer, Outbound, PacketConn, Result,
    SessionMeta, ZurvanError,
};
use zurvan_net::{
    DnsResolver, HappyEyeballsConfig, HappyEyeballsDialer, UdpSocketFactory, UdpSocketOptions,
};

#[derive(Debug, Clone)]
pub struct DirectOutboundConfig {
    pub tag: String,
    pub happy_eyeballs: HappyEyeballsConfig,
    pub udp_nat_idle_timeout: Duration,
}

impl Default for DirectOutboundConfig {
    fn default() -> Self {
        Self {
            tag: "direct".to_owned(),
            happy_eyeballs: HappyEyeballsConfig::default(),
            udp_nat_idle_timeout: Duration::from_secs(120),
        }
    }
}

#[derive(Debug)]
struct UdpNatEntry {
    socket: Arc<UdpSocket>,
    last_used_epoch_ms: AtomicU64,
}

#[derive(Debug)]
pub struct FullConeUdpTable {
    entries: DashMap<(SocketAddr, bool), Arc<UdpNatEntry>>,
    udp_options: UdpSocketOptions,
    idle_timeout: Duration,
    epoch: Instant,
    last_reap_epoch_ms: AtomicU64,
}

impl FullConeUdpTable {
    pub fn new(udp_options: UdpSocketOptions, idle_timeout: Duration) -> Self {
        Self {
            entries: DashMap::new(),
            udp_options,
            idle_timeout,
            epoch: Instant::now(),
            last_reap_epoch_ms: AtomicU64::new(0),
        }
    }

    pub fn get_or_bind(&self, client_src: SocketAddr, ipv6: bool) -> Result<Arc<UdpSocket>> {
        let now_ms = self.now_ms();
        let last_reap = self.last_reap_epoch_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(last_reap) >= 30_000
            && self
                .last_reap_epoch_ms
                .compare_exchange(last_reap, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            let _ = self.reap_idle();
        }
        if let Some(entry) = self.entries.get(&(client_src, ipv6)) {
            entry.last_used_epoch_ms.store(now_ms, Ordering::Relaxed);
            return Ok(Arc::clone(&entry.socket));
        }

        let sock = self.bind(ipv6)?;
        let entry = Arc::new(UdpNatEntry {
            socket: Arc::clone(&sock),
            last_used_epoch_ms: AtomicU64::new(now_ms),
        });
        self.entries.insert((client_src, ipv6), entry);
        Ok(sock)
    }

    fn bind(&self, ipv6: bool) -> Result<Arc<UdpSocket>> {
        let bind_addr = if ipv6 {
            SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
        } else {
            SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
        };
        Ok(Arc::new(
            UdpSocketFactory::new(self.udp_options.clone()).bind_tokio(bind_addr)?,
        ))
    }

    pub fn reap_idle(&self) -> usize {
        let now_ms = self.now_ms();
        let timeout_ms = u64::try_from(self.idle_timeout.as_millis()).unwrap_or(u64::MAX);
        let mut removed = 0_usize;
        self.entries.retain(|_, entry| {
            let last = entry.last_used_epoch_ms.load(Ordering::Relaxed);
            let alive = now_ms.saturating_sub(last) < timeout_ms;
            if !alive {
                removed += 1;
            }
            alive
        });
        removed
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }
}

#[derive(Debug)]
pub struct DirectOutbound {
    tag: String,
    dialer: Arc<HappyEyeballsDialer>,
    udp_nat: Arc<FullConeUdpTable>,
}

impl DirectOutbound {
    pub fn new(config: DirectOutboundConfig) -> Self {
        let udp_nat = Arc::new(FullConeUdpTable::new(
            config.happy_eyeballs.udp_options.clone(),
            config.udp_nat_idle_timeout,
        ));
        let dialer = Arc::new(HappyEyeballsDialer::new(config.happy_eyeballs));
        Self {
            tag: config.tag,
            dialer,
            udp_nat,
        }
    }

    pub fn with_resolver(config: DirectOutboundConfig, resolver: Arc<dyn DnsResolver>) -> Self {
        let udp_nat = Arc::new(FullConeUdpTable::new(
            config.happy_eyeballs.udp_options.clone(),
            config.udp_nat_idle_timeout,
        ));
        let dialer = Arc::new(HappyEyeballsDialer::with_resolver(
            config.happy_eyeballs,
            resolver,
        ));
        Self {
            tag: config.tag,
            dialer,
            udp_nat,
        }
    }

    pub fn udp_nat(&self) -> &Arc<FullConeUdpTable> {
        &self.udp_nat
    }
}

impl Outbound for DirectOutbound {
    fn tag(&self) -> &str {
        &self.tag
    }

    fn dial_tcp<'a>(&'a self, meta: &'a SessionMeta) -> BoxFuture<'a, Result<BoxedStream>> {
        Box::pin(async move {
            let target = meta.effective_destination(true);
            let stream = self.dialer.dial_tcp(&target).await?;
            let fm = zurvan_transport::default_tcp_finalmask();
            if target.port != 53 && !fm.is_empty() {
                return Ok(zurvan_transport::wrap_tcp_finalmask(stream, &fm));
            }
            Ok(stream)
        })
    }

    fn dial_udp<'a>(&'a self, meta: &'a SessionMeta) -> BoxFuture<'a, Result<BoxedPacketConn>> {
        Box::pin(async move {
            let target = meta.effective_destination(true);
            let candidates = self.dialer.resolve_candidates(&target).await?;
            let sockets = SessionSockets {
                table: Arc::clone(&self.udp_nat),
                source: meta.source,
                private: meta.user_id.is_some(),
                v4: OnceLock::new(),
                v6: OnceLock::new(),
                ready: Notify::new(),
            };
            let mut first = None;
            let mut last_error = None;
            for candidate in &candidates {
                match sockets.get(candidate.is_ipv6()) {
                    Ok(socket) => {
                        first = Some(socket.local_addr()?);
                        break;
                    }
                    Err(e) => last_error = Some(e),
                }
            }
            let local = first.ok_or_else(|| {
                last_error.unwrap_or_else(|| ZurvanError::InvalidAddress("no UDP targets".into()))
            })?;
            Ok(Box::new(DirectPacketConn {
                sockets,
                local,
                cached: Mutex::new(Some((target, candidates, Instant::now()))),
                dialer: Arc::clone(&self.dialer),
            }) as BoxedPacketConn)
        })
    }
}

#[derive(Debug)]
struct SessionSockets {
    table: Arc<FullConeUdpTable>,
    source: SocketAddr,
    private: bool,
    v4: OnceLock<Arc<UdpSocket>>,
    v6: OnceLock<Arc<UdpSocket>>,
    ready: Notify,
}

impl SessionSockets {
    fn get(&self, ipv6: bool) -> Result<&UdpSocket> {
        let slot = if ipv6 { &self.v6 } else { &self.v4 };
        if let Some(socket) = slot.get() {
            return Ok(socket);
        }
        let socket = if self.private {
            self.table.bind(ipv6)?
        } else {
            self.table.get_or_bind(self.source, ipv6)?
        };
        let result = slot.get_or_init(|| socket);
        self.ready.notify_waiters();
        Ok(result)
    }

    async fn readable(slot: &OnceLock<Arc<UdpSocket>>) -> std::io::Result<&UdpSocket> {
        let Some(socket) = slot.get() else {
            return std::future::pending().await;
        };
        socket.readable().await?;
        Ok(socket)
    }
}

#[derive(Debug)]
struct DirectPacketConn {
    sockets: SessionSockets,
    local: SocketAddr,
    cached: Mutex<Option<(Address, Vec<SocketAddr>, Instant)>>,
    dialer: Arc<HappyEyeballsDialer>,
}

impl PacketConn for DirectPacketConn {
    fn recv_from<'a>(&'a self, buf: &'a mut [u8]) -> BoxFuture<'a, Result<(usize, Address)>> {
        Box::pin(async move {
            loop {
                let ready = self.sockets.ready.notified();
                let socket = tokio::select! {
                    ()=ready=>continue,
                    s=SessionSockets::readable(&self.sockets.v4)=>s?,
                    s=SessionSockets::readable(&self.sockets.v6)=>s?,
                };
                match socket.try_recv_from(buf) {
                    Ok((n, peer)) => return Ok((n, Address::from_socket_addr(peer))),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(e) => return Err(e.into()),
                }
            }
        })
    }

    fn send_to<'a>(&'a self, buf: &'a [u8], target: &'a Address) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            if let zurvan_common::Host::Ip(ip) = target.host {
                let socket = self.sockets.get(ip.is_ipv6())?;
                return Ok(socket
                    .send_to(buf, SocketAddr::new(ip, target.port))
                    .await?);
            }
            let mut cache = self.cached.lock().await;
            let mut entry = match cache.take() {
                Some(entry)
                    if entry.0 == *target && entry.2.elapsed() < Duration::from_secs(30) =>
                {
                    entry
                }
                _ => (
                    target.clone(),
                    self.dialer.resolve_candidates(target).await?,
                    Instant::now(),
                ),
            };
            let mut error = ZurvanError::InvalidAddress("no UDP targets".into());
            for (index, addr) in entry.1.iter().enumerate() {
                let result = match self.sockets.get(addr.is_ipv6()) {
                    Ok(socket) => socket.send_to(buf, *addr).await.map_err(ZurvanError::Io),
                    Err(e) => Err(e),
                };
                match result {
                    Ok(n) => {
                        entry.1.swap(0, index);
                        entry.2 = Instant::now();
                        *cache = Some(entry);
                        return Ok(n);
                    }
                    Err(e) => error = e,
                }
            }
            Err(error)
        })
    }

    fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.local)
    }

    fn close(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::timeout;
    use zurvan_common::Network;

    struct DualResolver;
    impl DnsResolver for DualResolver {
        fn resolve<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<IpAddr>>> {
            Box::pin(async {
                Ok(vec![
                    IpAddr::V6(Ipv4Addr::new(127, 0, 0, 2).to_ipv6_mapped()),
                    IpAddr::V4(Ipv4Addr::LOCALHOST),
                ])
            })
        }
    }

    fn session() -> SessionMeta {
        SessionMeta::new(
            Network::Udp,
            SocketAddr::from(([127, 0, 0, 1], 9000)),
            Address::from_socket_addr(SocketAddr::from(([0, 0, 0, 0], 0))),
            "xhttp",
        )
        .with_user("a")
    }

    #[tokio::test]
    async fn concurrent_associations_do_not_share_replies() -> Result<()> {
        let direct = DirectOutbound::new(DirectOutboundConfig::default());
        let a = direct.dial_udp(&session()).await?;
        let b = direct.dial_udp(&session()).await?;
        assert_ne!(a.local_addr()?, b.local_addr()?);
        Ok(())
    }

    #[tokio::test]
    async fn retries_unroutable_domain_on_ipv4() -> Result<()> {
        let mut config = DirectOutboundConfig::default();
        config.happy_eyeballs.udp_options.only_v6 = Some(true);
        let direct = DirectOutbound::with_resolver(config, Arc::new(DualResolver));
        let conn = direct.dial_udp(&session()).await?;
        let server = UdpSocket::bind("127.0.0.1:0").await?;
        let dest = Address::from_domain("dual.test", server.local_addr()?.port());
        conn.send_to(b"ping", &dest).await?;
        let mut buf = [0; 4];
        timeout(Duration::from_secs(2), server.recv_from(&mut buf))
            .await
            .map_err(|_| ZurvanError::Closed("missing fallback"))??;
        assert_eq!(&buf, b"ping");
        Ok(())
    }

    #[tokio::test]
    async fn one_association_receives_both_families() -> Result<()> {
        let Ok(v6) = UdpSocket::bind("[::1]:0").await else {
            return Ok(());
        };
        let v4 = UdpSocket::bind("127.0.0.1:0").await?;
        let direct = DirectOutbound::new(DirectOutboundConfig::default());
        let conn = direct.dial_udp(&session()).await?;
        for server in [&v4, &v6, &v4] {
            let dest = Address::from_socket_addr(server.local_addr()?);
            let mut buf = [0; 4];
            let exchange = async {
                conn.send_to(b"ping", &dest).await?;
                let (_, peer) = server.recv_from(&mut buf).await?;
                server.send_to(b"pong", peer).await?;
                let (n, from) = conn.recv_from(&mut buf).await?;
                assert_eq!(from, dest);
                assert_eq!(&buf[..n], b"pong");
                Ok::<_, ZurvanError>(())
            };
            timeout(Duration::from_secs(2), exchange)
                .await
                .map_err(|_| ZurvanError::Closed("missing UDP reply"))??;
        }
        Ok(())
    }
}
