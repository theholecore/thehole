use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub(super) const INITIAL: u32 = 256 * 1024;
const MAX: u32 = 1024 * 1024;
const MIN_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug)]
pub(super) struct Health {
    epoch: Instant,
    pending: AtomicU64,
    best: AtomicU64,
    recent: AtomicU64,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            pending: AtomicU64::new(0),
            best: AtomicU64::new(u64::MAX),
            recent: AtomicU64::new(0),
        }
    }
}

impl Health {
    fn now(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis())
            .unwrap_or(u64::MAX)
            .saturating_add(1)
    }

    pub(super) fn observe(&self, elapsed: Duration) {
        let ms = u64::try_from(elapsed.as_millis())
            .unwrap_or(u64::MAX)
            .clamp(1, 60_000);
        self.best.fetch_min(ms, Relaxed);
        self.recent.store(ms, Relaxed);
        self.pending.store(0, Relaxed);
    }

    pub(super) fn concurrency(&self, ceiling: usize, latency: u64) -> usize {
        let threshold = self.best.load(Relaxed).saturating_mul(2).max(250);
        if latency > threshold {
            ceiling.div_ceil(2)
        } else {
            ceiling
        }
    }

    pub(super) fn score(&self) -> (bool, u64) {
        let started = self.pending.load(Relaxed);
        let age = if started == 0 {
            0
        } else {
            self.now().saturating_sub(started)
        };
        let latency = age.max(self.recent.load(Relaxed));
        let limit = self.best.load(Relaxed).saturating_mul(4).clamp(750, 2000);
        (latency > limit, latency)
    }
}

#[derive(Default)]
struct Traffic {
    read: AtomicU64,
    written: AtomicU64,
}

pub(super) struct Metered<S> {
    inner: S,
    traffic: Arc<Traffic>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Metered<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        let n = buf.filled().len() - before;
        if n != 0 {
            self.traffic.read.fetch_add(n as u64, Relaxed);
        }
        result
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Metered<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = result {
            self.traffic.written.fetch_add(n as u64, Relaxed);
        }
        result
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(n)) = result {
            self.traffic.written.fetch_add(n as u64, Relaxed);
        }
        result
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

pub(super) struct Flow {
    traffic: Arc<Traffic>,
    health: Arc<Health>,
    probe: Option<(Instant, u64)>,
    last_bytes: u64,
    next: Instant,
    window: u32,
    low_samples: u8,
}

impl Flow {
    pub(super) fn wrap<S>(inner: S, health: Arc<Health>) -> (Metered<S>, Self) {
        let traffic = Arc::new(Traffic::default());
        let io = Metered {
            inner,
            traffic: traffic.clone(),
        };
        (
            io,
            Self {
                traffic,
                health,
                probe: None,
                last_bytes: 0,
                next: Instant::now(),
                window: INITIAL,
                low_samples: 0,
            },
        )
    }

    fn target(&mut self, received: u64) -> u32 {
        if received >= u64::from(self.window / 2) {
            self.low_samples = 0;
            (self.window * 2).min(MAX)
        } else if received < u64::from(self.window / 8) {
            self.low_samples += 1;
            if self.low_samples >= 4 {
                self.low_samples = 0;
                (self.window / 2).max(INITIAL)
            } else {
                self.window
            }
        } else {
            self.low_samples = 0;
            self.window
        }
    }

    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        ping: &mut h2::PingPong,
        mut resize: impl FnMut(u32) -> bool,
    ) {
        let read = self.traffic.read.load(Relaxed);
        let total = read.wrapping_add(self.traffic.written.load(Relaxed));
        if let Some((started, before)) = self.probe {
            let Poll::Ready(Ok(_)) = ping.poll_pong(cx) else {
                return;
            };
            self.probe = None;
            self.health.observe(started.elapsed());
            let target = self.target(read.saturating_sub(before));
            if target != self.window && resize(target) {
                self.window = target;
                cx.waker().wake_by_ref();
            }
            self.last_bytes = total;
            self.next = Instant::now() + MIN_INTERVAL;
        } else if total.wrapping_sub(self.last_bytes) >= 4096
            && Instant::now() >= self.next
            && ping.send_ping(h2::Ping::opaque()).is_ok()
        {
            self.probe = Some((Instant::now(), read));
            self.health.pending.store(self.health.now(), Relaxed);
            cx.waker().wake_by_ref();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_follow_demand_with_bounds_and_hysteresis() {
        let (_, mut flow) = Flow::wrap((), Arc::default());
        let mut sample = |n| {
            flow.window = flow.target(n);
            flow.window
        };
        assert_eq!(sample(0), INITIAL);
        assert_eq!(sample(INITIAL.into()), 2 * INITIAL);
        assert_eq!(sample(u64::MAX), MAX);
        assert_eq!(sample(u64::MAX), MAX);
        for _ in 0..3 {
            assert_eq!(sample(1024), MAX);
        }
        assert_eq!(sample(1024), MAX / 2);
        for _ in 0..4 {
            sample(0);
        }
        assert_eq!(sample(0), INITIAL);
    }

    #[test]
    fn pending_probe_marks_stall_and_a_fast_ack_restores_health() {
        let health = Health {
            epoch: Instant::now().checked_sub(Duration::from_secs(10)).unwrap(),
            ..Health::default()
        };
        health.observe(Duration::from_millis(130));
        health.pending.store(1, Relaxed);
        assert!(health.score().0);
        health.observe(Duration::from_millis(140));
        assert!(!health.score().0);
    }
}
