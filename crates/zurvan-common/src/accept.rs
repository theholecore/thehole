use std::future::Future;
use std::io::{self, ErrorKind};
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

const INITIAL_BACKOFF: Duration = Duration::from_millis(10);
const MAX_BACKOFF: Duration = Duration::from_millis(250);
const WARN_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptErrorAction {
    RetryNow,
    Backoff,
    Fatal,
}

pub fn classify_accept_error(err: &io::Error) -> AcceptErrorAction {
    if matches!(err.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported)
        || matches!(err.raw_os_error(), Some(9))
    {
        return AcceptErrorAction::Fatal;
    }

    match err.kind() {
        ErrorKind::ConnectionAborted
        | ErrorKind::ConnectionReset
        | ErrorKind::BrokenPipe
        | ErrorKind::Interrupted
        | ErrorKind::WouldBlock
        | ErrorKind::TimedOut
        | ErrorKind::NetworkUnreachable
        | ErrorKind::HostUnreachable
        | ErrorKind::NetworkDown => AcceptErrorAction::RetryNow,
        _ => AcceptErrorAction::Backoff,
    }
}

#[derive(Debug)]
pub struct TcpAcceptor<'a> {
    label: &'a str,
    backoff: Duration,
    last_warn: Option<Instant>,
    suppressed: u64,
}

impl<'a> TcpAcceptor<'a> {
    pub const fn new(label: &'a str) -> Self {
        Self {
            label,
            backoff: INITIAL_BACKOFF,
            last_warn: None,
            suppressed: 0,
        }
    }

    pub async fn accept(
        &mut self,
        listener: &TcpListener,
        cancel: &CancellationToken,
    ) -> Option<(TcpStream, SocketAddr)> {
        self.next_with(cancel, || listener.accept()).await
    }

    pub async fn next_with<T, F, Fut>(
        &mut self,
        cancel: &CancellationToken,
        mut accept_fn: F,
    ) -> Option<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = io::Result<T>>,
    {
        loop {
            let res = tokio::select! {
                biased;
                () = cancel.cancelled() => return None,
                res = accept_fn() => res,
            };

            match res {
                Ok(item) => {
                    self.backoff = INITIAL_BACKOFF;
                    return Some(item);
                }
                Err(err) => match classify_accept_error(&err) {
                    AcceptErrorAction::RetryNow => {
                        debug!(listener = self.label, error = %err, "transient accept error");
                    }
                    AcceptErrorAction::Backoff => {
                        let now = Instant::now();
                        let should_log = self
                            .last_warn
                            .is_none_or(|prev| now.saturating_duration_since(prev) >= WARN_INTERVAL);
                        if should_log {
                            warn!(
                                listener = self.label,
                                error = %err,
                                backoff_ms = self.backoff.as_millis(),
                                suppressed = self.suppressed,
                                "accept backpressure error, backing off"
                            );
                            self.last_warn = Some(now);
                            self.suppressed = 0;
                        } else {
                            self.suppressed = self.suppressed.saturating_add(1);
                        }

                        let delay = self.backoff;
                        self.backoff = self.backoff.saturating_mul(2).min(MAX_BACKOFF);

                        tokio::select! {
                            biased;
                            () = cancel.cancelled() => return None,
                            () = tokio::time::sleep(delay) => {}
                        }
                    }
                    AcceptErrorAction::Fatal => {
                        error!(listener = self.label, error = %err, "fatal accept error, stopping listener");
                        return None;
                    }
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn classify_accept_errors_correctly() {
        assert_eq!(
            classify_accept_error(&io::Error::from_raw_os_error(24)),
            AcceptErrorAction::Backoff
        );
        assert_eq!(
            classify_accept_error(&io::Error::from_raw_os_error(23)),
            AcceptErrorAction::Backoff
        );
        assert_eq!(
            classify_accept_error(&io::Error::from(ErrorKind::OutOfMemory)),
            AcceptErrorAction::Backoff
        );
        assert_eq!(
            classify_accept_error(&io::Error::from(ErrorKind::ConnectionAborted)),
            AcceptErrorAction::RetryNow
        );
        assert_eq!(
            classify_accept_error(&io::Error::from(ErrorKind::ConnectionReset)),
            AcceptErrorAction::RetryNow
        );
        assert_eq!(
            classify_accept_error(&io::Error::from(ErrorKind::Interrupted)),
            AcceptErrorAction::RetryNow
        );
        assert_eq!(
            classify_accept_error(&io::Error::from_raw_os_error(9)),
            AcceptErrorAction::Fatal
        );
        assert_eq!(
            classify_accept_error(&io::Error::from(ErrorKind::InvalidInput)),
            AcceptErrorAction::Fatal
        );
    }

    #[tokio::test]
    async fn recovers_from_emfile_and_resets_backoff() {
        let cancel = CancellationToken::new();
        let mut acceptor = TcpAcceptor::new("test-emfile");
        let calls = AtomicUsize::new(0);

        let started = Instant::now();
        let item = acceptor
            .next_with(&cancel, || {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n < 2 {
                        Err(io::Error::from_raw_os_error(24))
                    } else {
                        Ok(42_u32)
                    }
                }
            })
            .await;

        assert_eq!(item, Some(42));
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(started.elapsed() >= Duration::from_millis(25));
        assert_eq!(acceptor.backoff, INITIAL_BACKOFF);
        assert_eq!(acceptor.suppressed, 1);
    }

    #[tokio::test]
    async fn retries_connection_aborted_immediately() {
        let cancel = CancellationToken::new();
        let mut acceptor = TcpAcceptor::new("test-abort");
        let calls = AtomicUsize::new(0);

        let started = Instant::now();
        let item = acceptor
            .next_with(&cancel, || {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n < 5 {
                        Err(io::Error::from(ErrorKind::ConnectionAborted))
                    } else {
                        Ok(7_u32)
                    }
                }
            })
            .await;

        assert_eq!(item, Some(7));
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert!(started.elapsed() < Duration::from_millis(50));
    }

    #[tokio::test]
    async fn stops_on_fatal_error() {
        let cancel = CancellationToken::new();
        let mut acceptor = TcpAcceptor::new("test-fatal");

        let item: Option<u32> = acceptor
            .next_with(&cancel, || async {
                Err(io::Error::from_raw_os_error(9))
            })
            .await;

        assert_eq!(item, None);
    }

    #[tokio::test]
    async fn cancels_immediately_during_emfile_backoff() {
        let cancel = CancellationToken::new();
        let mut acceptor = TcpAcceptor::new("test-cancel");
        acceptor.backoff = Duration::from_secs(10);

        let child = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            child.cancel();
        });

        let started = Instant::now();
        let item: Option<u32> = acceptor
            .next_with(&cancel, || async {
                Err(io::Error::from_raw_os_error(24))
            })
            .await;

        assert_eq!(item, None);
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[tokio::test]
    async fn accepts_real_tcp_connection_and_honors_cancel() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = CancellationToken::new();
        let mut acceptor = TcpAcceptor::new("test-tcp");

        let client = tokio::spawn(async move { TcpStream::connect(addr).await });
        let accepted = acceptor.accept(&listener, &cancel).await;
        assert!(accepted.is_some());
        assert!(client.await.unwrap().is_ok());

        cancel.cancel();
        assert!(acceptor.accept(&listener, &cancel).await.is_none());
    }
}
