//! A session that rebuilds itself when the connection drops.
//!
//! SSM sessions die for boring reasons: a laptop lid closes, a NAT table
//! expires, an agent restarts during patching. [`ReconnectingSession`] watches
//! for that, tries to resume the same session, and keeps your output stream and your
//! handle valid across the gap.
//!
//! ```no_run
//! use aws_ssm_bridge::{ReconnectConfig, ReconnectingSession};
//! use futures_util::StreamExt;
//!
//! # async fn example() -> aws_ssm_bridge::Result<()> {
//! let session = ReconnectingSession::connect("i-0123456789abcdef0", ReconnectConfig::default())
//!     .await?;
//!
//! // This stream survives reconnects; the underlying session does not.
//! let mut output = session.output();
//! tokio::spawn(async move {
//!     while let Some(chunk) = output.next().await {
//!         print!("{}", String::from_utf8_lossy(&chunk));
//!     }
//! });
//!
//! session.send(&b"tail -f /var/log/syslog\r"[..]).await?;
//! # Ok(()) }
//! ```
//!
//! # Resumed, or replaced
//!
//! A successful `ssm:ResumeSession` opens a channel for the same session.
//! The client carries its counters and delivery state into that channel.
//! Check [readiness](ReconnectingSession::is_ready) separately. Applications
//! must verify progress using their own data.
//!
//! A session that has *timed out* cannot be resumed. Replacement requires explicit opt-in,
//! because that starts a new process: shell state — the working directory, environment,
//! running foreground job, scrollback — is gone, along with anything printed
//! while disconnected.
//!
//! [`ReconnectEvent::Resumed`] and [`ReconnectEvent::Reconnected`] distinguish
//! the two; the session ID is unchanged in the first and new in the second.
//!
//! Only failures that a retry could plausibly fix trigger a reconnect:
//! [`CloseReason::is_recoverable`] decides. A session the agent closed, or one
//! you terminated, stays closed.

use bytes::Bytes;
use rand::Rng;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, watch, RwLock};

use tracing::debug;

use crate::channels::{OutputFanout, OutputStream};
use crate::errors::{Error, Result};
use crate::session::{CloseReason, Session, SessionConfig, SessionManager};
use crate::shutdown::ShutdownSignal;

/// How hard to try, and how long to wait between attempts.
#[derive(Debug, Clone)]
pub struct ReconnectConfig {
    /// Permit starting a new process after expiry or exhausted delivery.
    /// Enabling this can run a command document a second time.
    pub allow_replacement: bool,
    /// Total budget for backoff and calls after one disconnect.
    pub recovery_timeout: Duration,
    /// Attempt limit per disconnect. Zero leaves only the time budget.
    pub max_attempts: u32,
    /// Delay before the first retry.
    pub initial_delay: Duration,
    /// Ceiling on the backoff delay.
    pub max_delay: Duration,
    /// Template for each new session.
    pub session: SessionConfig,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            allow_replacement: false,
            recovery_timeout: Duration::from_secs(120),
            max_attempts: 10,
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(60),
            session: SessionConfig::default(),
        }
    }
}

/// Lifecycle notifications from a [`ReconnectingSession`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ReconnectEvent {
    /// The underlying session ended.
    Disconnected {
        /// Why it ended.
        reason: CloseReason,
    },
    /// About to try again.
    Reconnecting {
        /// Attempt number, starting at 1.
        attempt: u32,
        /// How long the supervisor will wait first.
        delay: Duration,
    },
    /// A channel for the **same** session is ready for input.
    ///
    /// `session_id` is unchanged from before the disconnect — that is what
    /// distinguishes this from [`Reconnected`](Self::Reconnected), where the id
    /// is new because the shell is.
    Resumed {
        /// ID of the session that carried on, unchanged.
        session_id: String,
        /// How many attempts it took.
        attempts: u32,
    },
    /// A new session is ready for input.
    Reconnected {
        /// ID of the new session — different from the old one.
        session_id: String,
        /// How many attempts it took.
        attempts: u32,
    },
    /// No further attempts will be made.
    GaveUp {
        /// Attempts made before stopping.
        attempts: u32,
        /// Why the supervisor stopped.
        reason: String,
    },
}

/// Latest supervisor observations, including events missed by late subscribers.
#[derive(Clone, Debug)]
pub struct RecoveryStatus {
    /// Session identity at first connect.
    pub original_id: String,
    /// Identity of the most recently adopted session.
    pub session_id: String,
    /// One-based transport generation, including resumes.
    pub generation: u64,
    /// At least one output chunk has been observed in this generation.
    /// Only the application can confirm the meaning of that output.
    pub output_seen: bool,
    /// A replacement or output pump failure interrupted continuity.
    pub delivery_gap: bool,
    /// Most recent lifecycle event, absent before the first disconnect.
    pub last_event: Option<ReconnectEvent>,
    /// Remote termination could not be confirmed.
    pub cleanup_failed: bool,
}

struct Inner {
    manager: SessionManager,
    config: ReconnectConfig,
    current: RwLock<Option<Arc<Session>>>,
    output: OutputFanout,
    initial_output: std::sync::Mutex<Option<OutputStream>>,
    events: broadcast::Sender<ReconnectEvent>,
    shutdown: ShutdownSignal,
    status: watch::Sender<RecoveryStatus>,
    stopped: ShutdownSignal,
}

/// A session handle that outlives the sessions underneath it.
///
/// Cheap to clone; every clone drives the same supervisor.
#[derive(Clone)]
pub struct ReconnectingSession {
    inner: Arc<Inner>,
    _guard: Arc<StopOnDrop>,
}

impl ReconnectingSession {
    /// Open the first session and start supervising it.
    ///
    /// Fails if the *initial* connection fails: a target that cannot be reached
    /// at all is a configuration problem, and retrying it silently would hide a
    /// typo'd instance ID behind a minute of backoff.
    pub async fn connect(target: impl Into<String>, config: ReconnectConfig) -> Result<Self> {
        let manager = SessionManager::new().await?;
        Self::connect_with(target, config, manager).await
    }

    /// Open the first session using an existing manager.
    pub async fn connect_with(
        target: impl Into<String>,
        mut config: ReconnectConfig,
        manager: SessionManager,
    ) -> Result<Self> {
        config.session.target = target.into();

        let session = Arc::new(manager.start_session(config.session.clone()).await?);
        let (events, _) = broadcast::channel(64);
        let (status, _) = watch::channel(RecoveryStatus {
            original_id: session.id().to_owned(),
            session_id: session.id().to_owned(),
            generation: 1,
            output_seen: false,
            delivery_gap: false,
            last_event: None,
            cleanup_failed: false,
        });
        let output = OutputFanout::bounded(
            crate::budget::Budget::new(config.session.buffer_bytes),
            config.session.output_bytes,
        );
        let initial_output =
            std::sync::Mutex::new(Some(output.subscribe(config.session.output_buffer)));
        let inner = Arc::new(Inner {
            manager,
            config,
            current: RwLock::new(Some(Arc::clone(&session))),
            output,
            initial_output,
            events,
            status,
            shutdown: ShutdownSignal::new(),
            stopped: ShutdownSignal::new(),
        });
        tokio::spawn(supervise(Arc::clone(&inner), session));
        Ok(Self {
            _guard: Arc::new(StopOnDrop(inner.shutdown.clone())),
            inner,
        })
    }

    /// The target this session connects to.
    pub fn target(&self) -> &str {
        &self.inner.config.session.target
    }

    /// The current underlying session, if one is connected right now.
    ///
    /// Do not hold this across an await if you care about reconnects — it is a
    /// snapshot, and it may be closed by the time you use it.
    pub async fn current(&self) -> Option<Arc<Session>> {
        self.inner.current.read().await.clone()
    }

    /// The first reader includes bounded output from opening. Later readers
    /// start at registration. Streams span generations. Inspect `lagged()`
    /// after draining and `status()` for replacement and recovery failures.
    pub fn output(&self) -> OutputStream {
        self.inner
            .initial_output
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .unwrap_or_else(|| {
                self.inner
                    .output
                    .subscribe(self.inner.config.session.output_buffer)
            })
    }

    /// Subscribe to reconnection events.
    pub fn events(&self) -> broadcast::Receiver<ReconnectEvent> {
        self.inner.events.subscribe()
    }

    /// Watch the latest recovery status. Slow observers see the newest
    /// snapshot and can compare generation numbers to detect missed changes.
    pub fn subscribe_status(&self) -> watch::Receiver<RecoveryStatus> {
        self.inner.status.subscribe()
    }

    /// Current transport generation. The first session has generation one.
    pub fn generation(&self) -> u64 {
        self.inner.status.borrow().generation
    }

    /// Read the latest recovery state without depending on event delivery.
    pub fn status(&self) -> RecoveryStatus {
        self.inner.status.borrow().clone()
    }

    /// Whether a session is connected and ready right now.
    pub async fn is_ready(&self) -> bool {
        matches!(self.current().await, Some(s) if s.is_ready() && !s.is_closed())
    }

    /// Wait through a same-session resume, but never retry a submitted write
    /// or carry pending input into a replacement process.
    pub async fn send(&self, data: impl Into<Bytes>) -> Result<()> {
        let data = data.into();
        let mut status = self.inner.status.subscribe();
        let id = status.borrow().session_id.clone();
        let budget = self.inner.config.session.ready_timeout;
        let send = async {
            loop {
                status.borrow_and_update();
                if let Some(session) = self.current().await {
                    if session.id() != id {
                        return Err(Error::SessionClosed(
                            "session replaced; input discarded".into(),
                        ));
                    }
                    if !session.is_closed() {
                        return session.send(data).await;
                    }
                }
                status
                    .changed()
                    .await
                    .map_err(|_| Error::SessionClosed("supervisor stopped".into()))?;
            }
        };
        tokio::select! {
            biased;
            () = self.inner.shutdown.cancelled() => Err(Error::SessionClosed("supervisor stopped".into())),
            result = tokio::time::timeout(budget, send) => result.map_err(|_|Error::Timeout(budget))?,
        }
    }

    /// Stop supervising and wait for remote cleanup.
    pub async fn terminate(&self) -> Result<()> {
        self.inner.shutdown.shutdown();
        self.inner.stopped.cancelled().await;
        if self.inner.status.borrow().cleanup_failed {
            return Err(Error::transport("could not confirm remote termination"));
        }
        Ok(())
    }
}

struct StopOnDrop(ShutdownSignal);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.shutdown();
    }
}

impl std::fmt::Debug for ReconnectingSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReconnectingSession")
            .field("generation", &self.generation())
            .finish()
    }
}

impl Inner {
    fn emit(&self, event: ReconnectEvent) {
        self.status
            .send_modify(|s| s.last_event = Some(event.clone()));
        let _ = self.events.send(event);
    }

    async fn release(&self, session: &Session) {
        if session.terminate().await.is_err() {
            self.status.send_modify(|s| s.cleanup_failed = true);
        }
    }
}

// One pump across all generations. Drain it before installing a successor.
async fn supervise(inner: Arc<Inner>, mut session: Arc<Session>) {
    let mut attempts: u32;
    let failure = loop {
        let mut output = session.output();
        let mut first = true;
        let mut exhausted = false;
        while let Some(chunk) = tokio::select! {
            biased;
            () = inner.shutdown.cancelled() => None,
            chunk = output.recv() => chunk,
        } {
            if first {
                inner.status.send_modify(|s| s.output_seen = true);
                first = false;
            }
            if !inner.output.send(chunk) {
                exhausted = true;
                break;
            }
        }
        attempts = 0;
        if inner.shutdown.is_shutdown() {
            break None;
        }
        if exhausted || output.lagged() {
            inner.status.send_modify(|s| s.delivery_gap = true);
            break Some("recovery reader fell behind".to_owned());
        }
        let reason = session
            .close_reason()
            .unwrap_or(CloseReason::Transport("connection lost".into()));
        inner.emit(ReconnectEvent::Disconnected {
            reason: reason.clone(),
        });
        if !reason.is_recoverable() {
            break Some(reason.to_string());
        }
        let budget = inner.config.recovery_timeout;
        let began = tokio::time::Instant::now();
        let result = tokio::select! {
            biased;
            () = inner.shutdown.cancelled() => break None,
            result = tokio::time::timeout(budget, recover(&inner, &session, &reason, &mut attempts)) =>
                result.unwrap_or(Err(Error::Timeout(budget))),
        };
        let (next, resumed) = match result {
            Ok(pair) => pair,
            Err(error) => break Some(error.to_string()),
        };
        // Own the successor before waiting, so cancellation and timeout
        // both reach the supervisor's final release path.
        session = Arc::new(next);
        let remaining = budget.saturating_sub(began.elapsed());
        let ready = tokio::select! {
            biased;
            () = inner.shutdown.cancelled() => break None,
            result = tokio::time::timeout(remaining, session.wait_ready()) =>
                result.unwrap_or(Err(Error::Timeout(budget))),
        };
        if let Err(error) = ready {
            break Some(error.to_string());
        }
        let session_id = session.id().to_owned();
        let event = if resumed {
            ReconnectEvent::Resumed {
                session_id: session_id.clone(),
                attempts,
            }
        } else {
            ReconnectEvent::Reconnected {
                session_id: session_id.clone(),
                attempts,
            }
        };
        let mut current = inner.current.write().await;
        *current = Some(Arc::clone(&session));
        inner.status.send_modify(|s| {
            s.generation += 1;
            s.session_id = session_id;
            s.delivery_gap |= !resumed;
            s.output_seen = false;
            s.last_event = Some(event.clone());
        });
        let _ = inner.events.send(event);
    };

    inner.shutdown.shutdown();
    *inner.current.write().await = None;
    inner.output.close();
    if let Some(reason) = failure {
        inner.emit(ReconnectEvent::GaveUp { attempts, reason });
    }
    inner.release(&session).await;
    inner.stopped.shutdown();
    debug!("reconnect supervisor finished");
}

async fn recover(
    inner: &Inner,
    session: &Session,
    reason: &CloseReason,
    attempts: &mut u32,
) -> Result<(Session, bool)> {
    let config = &inner.config;
    let mut resume = reason.is_resumable();
    if !resume {
        if !config.allow_replacement {
            return Err(Error::SessionClosed(
                "delivery failed; replacement disabled".into(),
            ));
        }
        inner.release(session).await;
    }
    let mut ceiling = config.initial_delay.min(config.max_delay);
    while config.max_attempts == 0 || *attempts < config.max_attempts {
        if config.recovery_timeout.is_zero() {
            return Err(Error::Timeout(config.recovery_timeout));
        }
        *attempts = attempts.saturating_add(1);
        let delay = jitter(ceiling);
        inner.emit(ReconnectEvent::Reconnecting {
            attempt: *attempts,
            delay,
        });
        tokio::time::sleep(delay).await;
        ceiling = ceiling.saturating_mul(2).min(config.max_delay);
        if resume {
            match inner
                .manager
                .resume_session(session.id(), config.session.clone(), session.continuity())
                .await
            {
                Ok(Some(next)) => {
                    // Handle snapshots from an earlier generation must no longer own
                    // remote termination once the same id has been adopted.
                    session.disarm_termination();
                    return Ok((next, true));
                }
                Ok(None) if config.allow_replacement => {
                    session.disarm_termination();
                    resume = false;
                }
                Ok(None) => {
                    session.disarm_termination();
                    return Err(Error::SessionClosed(
                        "session expired; replacement disabled".into(),
                    ));
                }
                Err(e) if e.is_retriable() => continue,
                Err(e) => return Err(e),
            }
        }
        match inner.manager.start_session(config.session.clone()).await {
            Ok(next) => return Ok((next, false)),
            Err(e) if e.is_retriable() => {}
            Err(e) => return Err(e),
        }
    }
    Err(Error::transport("recovery attempts exhausted"))
}

/// A uniform sample from `[0, ceiling]`.
pub(crate) fn jitter(ceiling: Duration) -> Duration {
    let millis = ceiling.as_millis().min(u128::from(u64::MAX)) as u64;
    if millis == 0 {
        return Duration::ZERO;
    }
    Duration::from_millis(rand::thread_rng().gen_range(0..=millis))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_bound_both_attempts_and_delay() {
        let config = ReconnectConfig::default();
        assert_eq!(config.max_attempts, 10);
        assert_eq!(config.initial_delay, Duration::from_secs(1));
        assert_eq!(config.max_delay, Duration::from_secs(60));
    }

    /// Full jitter must be able to produce both ends of the range, and never
    /// exceed the ceiling — a delay above `max_delay` would defeat the cap.
    #[test]
    fn jitter_stays_within_the_ceiling() {
        let ceiling = Duration::from_millis(1000);
        let samples: Vec<Duration> = (0..500).map(|_| jitter(ceiling)).collect();

        assert!(
            samples.iter().all(|d| *d <= ceiling),
            "jitter exceeded the ceiling"
        );
        assert!(
            samples.iter().any(|d| *d < ceiling / 2),
            "jitter should reach the low half of the range"
        );
        assert!(
            samples.iter().any(|d| *d > ceiling / 2),
            "jitter should reach the high half of the range"
        );
    }

    #[test]
    fn jitter_of_zero_is_zero() {
        assert_eq!(jitter(Duration::ZERO), Duration::ZERO);
    }

    /// Only failures a retry could fix should restart the loop. Reconnecting
    /// after a clean agent close would resurrect a session the operator ended.
    #[test]
    fn only_recoverable_closures_trigger_a_reconnect() {
        assert!(CloseReason::Transport("reset".into()).is_recoverable());
        assert!(CloseReason::PeerUnresponsive {
            idle: Duration::from_secs(120)
        }
        .is_recoverable());
        assert!(CloseReason::DeliveryFailed {
            sequence: 1,
            attempts: 3000
        }
        .is_recoverable());

        assert!(!CloseReason::Terminated.is_recoverable());
        assert!(!CloseReason::AgentClosed {
            exit_code: Some(0),
            detail: None
        }
        .is_recoverable());
        assert!(!CloseReason::Protocol("bad digest".into()).is_recoverable());
    }

    #[test]
    fn events_are_cloneable_for_broadcast() {
        let event = ReconnectEvent::Reconnected {
            session_id: "s-1".into(),
            attempts: 3,
        };
        let debug = format!("{:?}", event.clone());
        assert!(debug.contains("s-1"), "{debug}");
    }
}
