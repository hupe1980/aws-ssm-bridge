//! Fan-out of agent output to session consumers.
//!
//! A session may have several readers — an interactive shell painting the
//! terminal, a log tap, the smux demultiplexer behind a port forward.  They all
//! see the same byte stream.
//!
//! # Why every subscriber is lossless
//!
//! An earlier design fanned out over a `broadcast` channel, which silently drops
//! the oldest messages when a receiver falls behind.  For terminal output that
//! is merely ugly; for the smux framing layer it is fatal, because a dropped
//! chunk desynchronises the frame parser and every subsequent byte is garbage
//! attributed to the wrong stream.
//!
//! Each subscriber therefore gets its own bounded queue.  When a queue fills,
//! that one subscriber is evicted and its [`OutputStream`] reports
//! [`lagged`](OutputStream::lagged) — an explicit, observable failure instead of
//! silent corruption.  Other subscribers and the session itself are unaffected.

use crate::budget::{Budget, Charge};
use crate::metrics::{self, names};
use bytes::Bytes;
use futures_util::Stream;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::mpsc;
use tracing::{debug, warn};

/// Default per-subscriber queue depth, in messages.
///
/// At the 1 KiB default chunk size this is ~8 MiB of headroom, which is more
/// than any consumer that is actually making progress will ever need.
pub const DEFAULT_SUBSCRIBER_CAPACITY: usize = 8192;

/// A borrowed view of the session's output stream.
///
/// Implements [`Stream<Item = Bytes>`](futures_util::Stream); the chunk
/// boundaries are those of the underlying protocol messages and carry no
/// meaning, so consumers should treat this as a byte stream.
///
/// The stream ends when the session closes, or when this subscriber is evicted
/// for falling too far behind — [`lagged`](Self::lagged) distinguishes the two.
pub struct OutputStream {
    rx: mpsc::Receiver<Queued>,
    lagged: Arc<AtomicBool>,
}

impl OutputStream {
    /// Receive the next chunk, or `None` once the stream has ended.
    pub async fn recv(&mut self) -> Option<Bytes> {
        self.rx.recv().await.map(|item| item.data)
    }

    pub(crate) fn discard(&mut self) {
        self.rx.close();
        while self.rx.try_recv().is_ok() {}
    }

    pub(crate) async fn recv_frame(
        &mut self,
    ) -> Option<(crate::binary_protocol::PayloadType, Bytes)> {
        self.rx.recv().await.map(|item| (item.kind, item.data))
    }

    /// Whether this subscriber was evicted for falling behind.
    ///
    /// Only meaningful once the stream has ended.  `true` means bytes were lost
    /// and any framing built on top of this stream must be considered corrupt;
    /// `false` means the session closed normally.
    pub fn lagged(&self) -> bool {
        self.lagged.load(Ordering::Acquire)
    }

    /// An already-ended stream, for subscribing to a closed session.
    fn ended() -> Self {
        let (_tx, rx) = mpsc::channel(1);
        Self {
            rx,
            lagged: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl Stream for OutputStream {
    type Item = Bytes;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Bytes>> {
        self.rx.poll_recv(cx).map(|item| item.map(|item| item.data))
    }
}

impl std::fmt::Debug for OutputStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutputStream")
            .field("lagged", &self.lagged())
            .finish()
    }
}

#[derive(Debug)]
struct Queued {
    kind: crate::binary_protocol::PayloadType,
    data: Bytes,
    _shared: Arc<Charge>,
    _reader: Charge,
}

#[derive(Debug)]
struct Subscriber {
    tx: mpsc::Sender<Queued>,
    budget: Arc<Budget>,
    lagged: Arc<AtomicBool>,
}

/// Distributes agent output to every [`OutputStream`] subscriber.
#[derive(Debug)]
pub(crate) struct OutputFanout {
    budget: Arc<Budget>,
    reader_limit: usize,
    subscribers: Mutex<Vec<Subscriber>>,
    closed: AtomicBool,
}

impl OutputFanout {
    #[cfg(test)]
    pub(crate) fn new() -> Self {
        Self::bounded(Budget::new(64 << 20), 16 << 20)
    }

    pub(crate) fn bounded(budget: Arc<Budget>, reader_limit: usize) -> Self {
        Self {
            budget,
            reader_limit,
            closed: AtomicBool::new(false),
            subscribers: Mutex::new(Vec::new()),
        }
    }

    /// Add a subscriber with the given queue depth.
    ///
    /// Subscribing to an already-closed fan-out yields an immediately-ended
    /// stream rather than one that blocks forever.
    pub(crate) fn subscribe(&self, capacity: usize) -> OutputStream {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        let lagged = Arc::new(AtomicBool::new(false));

        let mut subscribers = self.lock();
        // Check `closed` while holding the lock: `close()` sets the flag and
        // then takes the same lock, so this ordering cannot miss a concurrent
        // close and leave a subscriber attached to a dead session.
        if self.closed.load(Ordering::Acquire) {
            return OutputStream::ended();
        }
        subscribers.push(Subscriber {
            budget: Budget::new(self.reader_limit),
            tx,
            lagged: Arc::clone(&lagged),
        });

        OutputStream { rx, lagged }
    }

    /// Deliver a chunk to every subscriber, evicting any that cannot keep up.
    pub(crate) fn send(&self, data: Bytes) -> bool {
        self.send_frame(crate::binary_protocol::PayloadType::Output, data)
    }
    pub(crate) fn send_frame(
        &self,
        kind: crate::binary_protocol::PayloadType,
        data: Bytes,
    ) -> bool {
        let mut subscribers = self.lock();
        if subscribers.is_empty() {
            return true;
        }
        let shared = self.budget.reserve(data.len()).ok().map(Arc::new);
        subscribers.retain(|sub| {
            if sub.tx.is_closed() {
                return false;
            }
            if let (Some(charge), Ok(reader), Ok(slot)) = (
                &shared,
                sub.budget.reserve(data.len()),
                sub.tx.try_reserve(),
            ) {
                slot.send(Queued {
                    kind,
                    data: data.clone(),
                    _shared: charge.clone(),
                    _reader: reader,
                });
                return true;
            }
            if !sub.tx.is_closed() {
                sub.lagged.store(true, Ordering::Release);
                metrics::counter(names::SUBSCRIBERS_EVICTED, 1);
                warn!("output limit reached; evicting subscriber");
            }
            false
        });
        shared.is_some()
    }

    /// End every subscriber's stream and reject future subscriptions.
    pub(crate) fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        debug!("closing session output fan-out");
        self.lock().clear();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Subscriber>> {
        self.subscribers.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    #[tokio::test]
    async fn shared_exhaustion_interrupts_readers_before_overcommit() {
        let budget = Budget::new(4);
        let fanout = OutputFanout::bounded(budget.clone(), 8);
        let mut reader = fanout.subscribe(4);
        assert!(fanout.send(Bytes::from_static(b"1234")));
        assert!(!fanout.send(Bytes::from_static(b"!")));
        assert!(reader.lagged());
        assert_eq!(budget.stats().peak, 4);
        assert_eq!(budget.stats().refused, 1);
        assert_eq!(reader.recv().await.unwrap(), &b"1234"[..]);
        assert!(reader.recv().await.is_none());
        assert_eq!(budget.stats().retained, 0);
    }

    #[tokio::test]
    async fn shared_bytes_release_after_last_consumer() {
        for _ in 0..100 {
            let budget = Budget::new(12);
            let fanout = OutputFanout::bounded(budget.clone(), 4);
            let mut fast = fanout.subscribe(8);
            let mut slow = fanout.subscribe(8);
            let data = Bytes::from_static(b"four");
            fanout.send(data.clone());
            assert_eq!(fast.recv().await, Some(data.clone()));
            assert_eq!(budget.stats().retained, 4);
            fanout.send(Bytes::from_static(b"x"));
            assert_eq!(fast.recv().await.unwrap(), b"x"[..]);
            assert_eq!(slow.recv().await, Some(data));
            assert!(slow.recv().await.is_none() && slow.lagged());
            assert!(!fast.lagged());
            assert_eq!(budget.stats().retained, 0);
            assert_eq!(budget.stats().peak, 5);
        }
    }

    #[tokio::test]
    async fn seeded_pressure_and_shutdown_return_all_charges() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(904);
        for _ in 0..100 {
            let limit = rng.gen_range(2..4096);
            let budget = Budget::new(limit + 1);
            let fanout = OutputFanout::bounded(budget.clone(), limit);
            let mut fast = fanout.subscribe(4);
            let mut slow = fanout.subscribe(4);
            for size in [limit - 1, 1, 1] {
                let bytes = Bytes::from(vec![rng.gen(); size]);
                assert!(fanout.send(bytes.clone()));
                assert_eq!(fast.recv().await.unwrap(), bytes);
            }
            assert!(slow.lagged());
            assert!(!fast.lagged());
            assert_eq!(budget.stats().peak, limit + 1);
            assert!(budget.reserve(2).is_err());
            if rng.gen_bool(0.5) {
                while slow.recv().await.is_some() {}
            }
            drop(slow);
            fanout.close();
            assert!(fast.recv().await.is_none());
            assert_eq!(budget.stats().retained, 0);
        }
    }

    #[tokio::test]
    async fn every_subscriber_sees_every_chunk() {
        let fanout = OutputFanout::new();
        let mut a = fanout.subscribe(8);
        let mut b = fanout.subscribe(8);

        fanout.send(Bytes::from_static(b"one"));
        fanout.send(Bytes::from_static(b"two"));

        assert_eq!(a.next().await.unwrap(), Bytes::from_static(b"one"));
        assert_eq!(a.next().await.unwrap(), Bytes::from_static(b"two"));
        assert_eq!(b.next().await.unwrap(), Bytes::from_static(b"one"));
        assert_eq!(b.next().await.unwrap(), Bytes::from_static(b"two"));
    }

    #[tokio::test]
    async fn close_ends_open_streams() {
        let fanout = OutputFanout::new();
        let mut stream = fanout.subscribe(8);
        fanout.send(Bytes::from_static(b"before"));
        fanout.close();

        // Buffered data is still delivered, then the stream ends.
        assert_eq!(stream.next().await.unwrap(), Bytes::from_static(b"before"));
        assert!(stream.next().await.is_none());
        assert!(!stream.lagged(), "a clean close is not a lag");
    }

    #[tokio::test]
    async fn subscribing_after_close_yields_an_ended_stream() {
        let fanout = OutputFanout::new();
        fanout.close();
        let mut stream = fanout.subscribe(8);
        assert!(stream.next().await.is_none());
    }

    /// A slow consumer must be evicted rather than back-pressuring the session,
    /// and must be able to tell that it lost bytes.
    #[tokio::test]
    async fn slow_subscriber_is_evicted_and_reports_lagging() {
        let fanout = OutputFanout::new();
        let mut slow = fanout.subscribe(2);
        let mut healthy = fanout.subscribe(64);

        for i in 0..10u8 {
            fanout.send(Bytes::from(vec![i]));
        }

        // The slow subscriber gets what fitted, then ends with the lag flag set.
        let mut received = 0;
        while slow.next().await.is_some() {
            received += 1;
        }
        assert!(
            received <= 2,
            "received {received} chunks from a depth-2 queue"
        );
        assert!(slow.lagged(), "eviction must be observable");

        // The healthy subscriber is untouched.
        for i in 0..10u8 {
            assert_eq!(healthy.next().await.unwrap(), Bytes::from(vec![i]));
        }
    }

    #[tokio::test]
    async fn dropped_subscribers_are_reaped() {
        let fanout = OutputFanout::new();
        let keep = fanout.subscribe(8);
        drop(fanout.subscribe(8));

        fanout.send(Bytes::from_static(b"x"));
        assert_eq!(
            fanout.lock().len(),
            1,
            "the dropped subscriber must be reaped"
        );
        drop(keep);
    }

    #[tokio::test]
    async fn close_is_idempotent() {
        let fanout = OutputFanout::new();
        fanout.close();
        fanout.close();
        let mut stream = fanout.subscribe(4);
        assert!(stream.next().await.is_none());
    }

    /// Polling an idle stream must park the task rather than spin.
    #[tokio::test]
    async fn idle_stream_parks_instead_of_spinning() {
        let fanout = OutputFanout::new();
        let mut stream = fanout.subscribe(8);
        let result =
            tokio::time::timeout(std::time::Duration::from_millis(50), stream.next()).await;
        assert!(result.is_err(), "an idle stream must not resolve");
    }
}
