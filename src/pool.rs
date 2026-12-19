//! Managing many concurrent sessions.
//!
//! A pool is worth having when you fan out across a fleet: it caps how many
//! sessions you hold open, indexes them by ID and target, and terminates the lot
//! on shutdown. Remote release failures are reported to the caller.
//!
//! Queries hide disconnected sessions immediately. The next async start,
//! [`SessionPool::reap`] or shutdown releases them. No background task
//! or asynchronous work is triggered by inspecting the pool.
//!
//! ```no_run
//! use aws_ssm_bridge::{PoolConfig, SessionPool};
//!
//! # async fn example() -> aws_ssm_bridge::Result<()> {
//! let pool = SessionPool::new(PoolConfig { max_sessions: 25, ..Default::default() }).await?;
//!
//! let session = pool.start("i-0123456789abcdef0").await?;
//! session.wait_ready().await?;
//! session.send(&b"uptime\r"[..]).await?;
//!
//! println!("{} sessions live", pool.stats().live);
//! pool.shutdown().await?;
//! # Ok(()) }
//! ```

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Mutex as AsyncMutex, Semaphore};
use tokio::time::Instant;

use crate::errors::{Error, Result};
use crate::session::{Session, SessionConfig, SessionManager};
use crate::shutdown::ShutdownSignal;

/// Shared, burst-free allowance for logical StartSession calls.
///
/// Create one per account and region and clone it into cooperating pools.
/// The scope is a label, not a global registry. Independent constructors do
/// not share state. SDK retries and other processes are outside this limit.
#[derive(Clone, Debug)]
pub struct StartPacer(Arc<Pacing>);

#[derive(Debug)]
struct Pacing {
    scope: String,
    interval: Duration,
    places: Semaphore,
    next: AsyncMutex<Option<Instant>>,
}

impl StartPacer {
    /// Set the maximum starts per second and the number of pending waiters,
    /// including the caller currently sleeping until its dispatch time.
    pub fn new(
        scope: impl Into<String>,
        starts_per_second: u32,
        max_waiting: usize,
    ) -> Result<Self> {
        let scope = scope.into();
        if scope.trim().is_empty()
            || starts_per_second == 0
            || !(1..=Semaphore::MAX_PERMITS).contains(&max_waiting)
        {
            return Err(Error::Config(
                "start pacing requires a scope, positive rate and valid queue capacity".into(),
            ));
        }
        Ok(Self(Arc::new(Pacing {
            scope,
            interval: Duration::from_nanos(1_000_000_000u64.div_ceil(u64::from(starts_per_second))),
            places: Semaphore::new(max_waiting),
            next: AsyncMutex::new(None),
        })))
    }

    /// The caller-supplied account and region label.
    pub fn scope(&self) -> &str {
        &self.0.scope
    }

    async fn wait(&self) -> Result<()> {
        let _place = self
            .0
            .places
            .try_acquire()
            .map_err(|_| Error::Config("start queue is full".into()))?;
        // Tokio's FIFO mutex orders eligible callers. Dropping this future
        // releases both guards without consuming a future dispatch slot.
        let mut next = self.0.next.lock().await;
        if let Some(at) = *next {
            if at > Instant::now() {
                tokio::time::sleep_until(at).await;
            }
        }
        *next = Some(Instant::now() + self.0.interval);
        Ok(())
    }
}

/// Limits and defaults for a [`SessionPool`].
#[derive(Debug, Clone)]
pub struct PoolConfig {
    /// Maximum live sessions plus pending starts; `0` means unlimited.
    pub max_sessions: usize,
    /// Allow more than one session to the same target.
    pub allow_duplicate_targets: bool,
    /// Optional shared allowance. Defaults to immediate dispatch.
    pub start_pacer: Option<StartPacer>,
    /// Maximum wait for a dispatch slot when pacing is enabled (default 30s).
    pub queue_timeout: Duration,
    /// Template applied to sessions started through [`SessionPool::start`].
    pub session_defaults: SessionConfig,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            max_sessions: 100,
            allow_duplicate_targets: true,
            start_pacer: None,
            queue_timeout: Duration::from_secs(30),
            session_defaults: SessionConfig::default(),
        }
    }
}

/// A point-in-time view of a pool.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStats {
    /// Sessions currently open.
    pub live: usize,
    /// Sessions started over the pool's lifetime.
    pub started: u64,
    /// Sessions that have ended, however they ended.
    pub ended: u64,
    /// Reservations including queue waiters and in-flight starts.
    pub pending: usize,
    /// Starts dispatched but still waiting for a session or late release.
    pub in_flight: usize,
    /// Cumulative time spent waiting for dispatch, including cancelled waits.
    pub queue_wait: Duration,
    /// Local admission refusals, including queue timeouts.
    pub rejected: u64,
    /// Starts that returned a service throttling error after SDK retries.
    pub throttled: u64,
    /// Ended sessions still retained for cleanup.
    pub awaiting_release: usize,
    /// Remote release errors observed by this pool.
    pub cleanup_failures: u64,
}

/// A bounded collection of concurrent sessions.
pub struct SessionPool {
    manager: SessionManager,
    config: PoolConfig,
    state: Mutex<State>,
    stop: ShutdownSignal,
}

#[derive(Default)]
struct State {
    sessions: HashMap<String, Arc<Session>>,
    pending: HashMap<String, usize>,
    stats: PoolStats,
}

struct Reservation<'a> {
    pool: &'a SessionPool,
    target: String,
    queued_at: Option<Instant>,
    dispatched: bool,
    committed: bool,
}

impl Reservation<'_> {
    fn remove(&self, state: &mut State) {
        if let Some(at) = self.queued_at {
            state.stats.queue_wait += at.elapsed();
        }
        if self.dispatched {
            state.stats.in_flight -= 1;
        }
        state.stats.pending -= 1;
        let count = state
            .pending
            .get_mut(&self.target)
            .expect("reserved target");
        *count -= 1;
        if *count == 0 {
            state.pending.remove(&self.target);
        }
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.committed {
            self.remove(&mut self.pool.lock());
        }
    }
}

impl SessionPool {
    /// Build a pool with its own [`SessionManager`].
    pub async fn new(config: PoolConfig) -> Result<Self> {
        Ok(Self::with_manager(config, SessionManager::new().await?))
    }

    /// Build a pool around an existing manager.
    pub fn with_manager(config: PoolConfig, manager: SessionManager) -> Self {
        Self {
            manager,
            config,
            state: Mutex::default(),
            stop: ShutdownSignal::new(),
        }
    }

    /// Start a shell session against `target` using the pool's defaults.
    pub async fn start(&self, target: impl Into<String>) -> Result<Arc<Session>> {
        let config = SessionConfig {
            target: target.into(),
            ..self.config.session_defaults.clone()
        };
        self.start_with(config).await
    }

    /// Start a session with an explicit configuration.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] if the pool is full, or if a session to this
    /// target already exists and duplicates are disallowed. A full pacing
    /// queue also returns [`Error::Config`]. Expired queue waits return
    /// [`Error::Timeout`]. Shutdown permanently closes admission and wakes
    /// waiters with [`Error::SessionClosed`].
    pub async fn start_with(&self, config: SessionConfig) -> Result<Arc<Session>> {
        self.reap().await?;
        let mut reservation = self.reserve(&config.target)?;
        if let Some(pacer) = &self.config.start_pacer {
            let at = Instant::now();
            reservation.queued_at = Some(at);
            let waited = tokio::select! {
                biased;
                () = self.stop.cancelled() => Err(stopped()),
                () = tokio::time::sleep(self.config.queue_timeout) => Err(Error::Timeout(self.config.queue_timeout)),
                result = pacer.wait() => result,
            };
            if let Err(error) = waited {
                self.lock().stats.rejected += 1;
                return Err(error);
            }
        }
        {
            let mut state = self.lock();
            if self.stop.is_shutdown() {
                state.stats.rejected += 1;
                return Err(stopped());
            }
            if let Some(at) = reservation.queued_at.take() {
                let elapsed = at.elapsed();
                state.stats.queue_wait += elapsed;
                // The runtime can round a sleep up to its next timer tick.
                if elapsed >= self.config.queue_timeout {
                    state.stats.rejected += 1;
                    return Err(Error::Timeout(self.config.queue_timeout));
                }
            }
            state.stats.in_flight += 1;
            reservation.dispatched = true;
        }
        let session = self
            .manager
            .start_session(config)
            .await
            .inspect_err(|error| {
                if is_throttled(error) {
                    self.lock().stats.throttled += 1;
                }
            })?;
        let session = Arc::new(session);
        {
            let mut state = self.lock();
            if !self.stop.is_shutdown() {
                state
                    .sessions
                    .insert(session.id().to_owned(), session.clone());
                reservation.remove(&mut state);
                reservation.committed = true;
                state.stats.started += 1;
                return Ok(session);
            }
        }
        // Shutdown won the race with a remote start. Never publish this session.
        session
            .terminate()
            .await
            .inspect_err(|_| self.lock().stats.cleanup_failures += 1)?;
        Err(stopped())
    }

    fn reserve(&self, target: &str) -> Result<Reservation<'_>> {
        let mut state = self.lock();
        self.admit(&mut state, target)?;
        *state.pending.entry(target.to_owned()).or_default() += 1;
        state.stats.pending += 1;
        Ok(Reservation {
            pool: self,
            target: target.to_owned(),
            queued_at: None,
            dispatched: false,
            committed: false,
        })
    }

    /// Add an externally created session to the pool.
    /// Call [`Self::reap`] first to release any disconnected entries occupying slots.
    ///
    /// Useful when a session was built with [`SessionBuilder`] but should share
    /// the pool's lifecycle management.
    ///
    /// [`SessionBuilder`]: crate::SessionBuilder
    pub fn insert(&self, session: Arc<Session>) -> Result<Arc<Session>> {
        let mut state = self.lock();
        self.admit(&mut state, &session.config().target)?;
        if session.is_closed() || state.sessions.contains_key(session.id()) {
            state.stats.rejected += 1;
            return Err(Error::Config(
                "cannot insert closed or previously inserted session".into(),
            ));
        }
        state
            .sessions
            .insert(session.id().to_owned(), Arc::clone(&session));
        state.stats.started += 1;
        Ok(session)
    }

    /// Look up a live session by ID.
    pub fn get(&self, session_id: &str) -> Option<Arc<Session>> {
        self.lock()
            .sessions
            .get(session_id)
            .filter(|s| !s.is_closed())
            .cloned()
    }

    /// Every live session against `target`.
    pub fn for_target(&self, target: &str) -> Vec<Arc<Session>> {
        self.matching(|s| !s.is_closed() && s.config().target == target)
    }

    /// Every live session.
    pub fn sessions(&self) -> Vec<Arc<Session>> {
        self.matching(|s| !s.is_closed())
    }

    /// IDs of every live session.
    pub fn session_ids(&self) -> Vec<String> {
        self.lock()
            .sessions
            .values()
            .filter(|s| !s.is_closed())
            .map(|s| s.id().to_owned())
            .collect()
    }

    /// Current counts. Inspection never discards pending release work.
    pub fn stats(&self) -> PoolStats {
        let state = self.lock();
        let live = state.sessions.values().filter(|s| !s.is_closed()).count();
        PoolStats {
            live,
            awaiting_release: state.sessions.len() - live,
            ended: state.stats.started.saturating_sub(live as u64),
            ..state.stats
        }
    }

    /// Terminate one session. An unknown ID is a no-op.
    pub async fn terminate(&self, session_id: &str) -> Result<()> {
        let session = self.lock().sessions.get(session_id).cloned();
        if let Some(session) = session {
            self.release(session).await?;
        }
        Ok(())
    }

    /// Terminate every session against `target`.
    pub async fn terminate_target(&self, target: &str) -> Result<()> {
        self.release_all(self.matching(|s| s.config().target == target))
            .await
    }

    /// Release ended sessions without disturbing live ones. A cancelled call
    /// leaves unfinished entries available to a subsequent reap or shutdown.
    pub async fn reap(&self) -> Result<()> {
        self.release_all(self.matching(Session::is_closed)).await
    }

    /// Permanently close admission and release live and disconnected sessions.
    /// In-flight starts release their own late results. Await those callers if
    /// shutdown reports outstanding starts.
    pub async fn shutdown(&self) -> Result<()> {
        let sessions = {
            let state = self.lock();
            self.stop.shutdown();
            state.sessions.values().cloned().collect()
        };
        self.release_all(sessions).await?;
        if self.lock().stats.in_flight > 0 {
            return Err(Error::SessionClosed(
                "pool closed with outstanding starts; await their results to confirm cleanup"
                    .into(),
            ));
        }
        Ok(())
    }

    fn matching(&self, predicate: impl Fn(&Session) -> bool) -> Vec<Arc<Session>> {
        self.lock()
            .sessions
            .values()
            .filter(|s| predicate(s))
            .cloned()
            .collect()
    }

    async fn release(&self, session: Arc<Session>) -> Result<()> {
        // Session shares the remote result. Only the caller retiring this
        // exact entry updates the count, even when another caller races us.
        let result = session.terminate().await;
        let mut state = self.lock();
        if state
            .sessions
            .get(session.id())
            .is_some_and(|s| Arc::ptr_eq(s, &session))
        {
            state.sessions.remove(session.id());
            if result.is_err() {
                state.stats.cleanup_failures += 1;
            }
        }
        result
    }

    async fn release_all(&self, sessions: Vec<Arc<Session>>) -> Result<()> {
        futures_util::future::join_all(sessions.into_iter().map(|s| self.release(s)))
            .await
            .into_iter()
            .collect()
    }

    fn admit(&self, state: &mut State, target: &str) -> Result<()> {
        let result = if self.stop.is_shutdown() {
            Err(stopped())
        } else {
            admit(&self.config, state, target)
        };
        if result.is_err() {
            state.stats.rejected += 1;
        }
        result
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn is_throttled(error: &Error) -> bool {
    matches!(error, Error::Aws { code: Some(code), .. }
        if code.starts_with("Throttl") || code.starts_with("RequestThrottl") || code == "TooManyRequestsException")
}

fn stopped() -> Error {
    Error::SessionClosed("session pool is shut down".into())
}

impl std::fmt::Debug for SessionPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPool")
            .field("stats", &self.stats())
            .field("max_sessions", &self.config.max_sessions)
            .finish()
    }
}

fn admit(config: &PoolConfig, state: &State, target: &str) -> Result<()> {
    let used = state.sessions.len() + state.stats.pending;
    if config.max_sessions > 0 && used >= config.max_sessions {
        return Err(Error::Config(format!(
            "session pool is full ({} of {} in use)",
            used, config.max_sessions
        )));
    }
    if !config.allow_duplicate_targets
        && (state.pending.contains_key(target)
            || state.sessions.values().any(|s| s.config().target == target))
    {
        return Err(Error::Config(
            "a session to this target is open or pending".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(max_sessions: usize, allow_duplicates: bool) -> PoolConfig {
        PoolConfig {
            max_sessions,
            allow_duplicate_targets: allow_duplicates,
            ..Default::default()
        }
    }

    #[test]
    fn defaults_are_permissive_but_bounded() {
        let config = PoolConfig::default();
        assert_eq!(config.max_sessions, 100);
        assert!(config.allow_duplicate_targets);
    }

    #[test]
    fn an_empty_pool_admits_under_every_policy() {
        let sessions = State::default();
        assert!(
            admit(&config(0, true), &sessions, "i-a").is_ok(),
            "0 means unlimited"
        );
        assert!(admit(&config(1, true), &sessions, "i-a").is_ok());
        assert!(admit(&config(1, false), &sessions, "i-a").is_ok());
    }

    fn test_pool(config: PoolConfig) -> SessionPool {
        let sdk = aws_config::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("eu-central-1"))
            .endpoint_url("http://127.0.0.1:1")
            .build();
        SessionPool::with_manager(config, SessionManager::from_conf(&sdk))
    }

    #[test]
    fn invalid_start_allowance_is_rejected() {
        assert!(StartPacer::new("", 1, 1).is_err());
        assert!(StartPacer::new("fleet", 0, 1).is_err());
        assert!(StartPacer::new("fleet", 1, 0).is_err());
        assert!(StartPacer::new("fleet", 1, usize::MAX).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn two_groups_share_fifo_without_bursts_or_accumulated_credit() {
        let pacer = StartPacer::new("fleet", 3, 25).unwrap();
        let other = pacer.clone();
        let start = Instant::now();
        let times = futures_util::future::join_all((0..25).map(|i| {
            let group = if i % 2 == 0 { &pacer } else { &other };
            async move {
                group.wait().await.unwrap();
                start.elapsed()
            }
        }))
        .await;
        assert_eq!(times[0], Duration::ZERO);
        for pair in times.windows(2) {
            let gap = pair[1] - pair[0];
            assert!(gap >= Duration::from_nanos(333_333_334));
            // Tokio timers round up to milliseconds on each dispatch.
            assert!(gap <= Duration::from_millis(335));
        }
        tokio::time::advance(Duration::from_secs(30)).await;
        other.wait().await.unwrap();
        let last = Instant::now();
        pacer.wait().await.unwrap();
        assert!(last.elapsed() >= Duration::from_nanos(333_333_334));
    }

    #[tokio::test(start_paused = true)]
    async fn cancellation_releases_places_targets_and_capacity() {
        use rand::{Rng, SeedableRng};
        let pacer = StartPacer::new("fleet", 1, 2).unwrap();
        let pool = test_pool(PoolConfig {
            start_pacer: Some(pacer.clone()),
            queue_timeout: Duration::from_millis(10),
            ..config(3, false)
        });
        let mut random = rand::rngs::StdRng::seed_from_u64(42);
        for _ in 0..100 {
            pacer.wait().await.unwrap();
            let mut first = Box::pin(pool.start("a"));
            assert!(futures::poll!(&mut first).is_pending());
            assert!(matches!(pool.start("a").await, Err(Error::Config(_))));
            let mut second = Box::pin(pool.start("b"));
            assert!(futures::poll!(&mut second).is_pending());
            assert!(matches!(pool.start("c").await, Err(Error::Config(_))));
            assert_eq!(pool.stats().pending, 2);
            if random.gen_bool(0.5) {
                std::mem::swap(&mut first, &mut second);
            }
            drop(first);
            assert!(matches!(second.await, Err(Error::Timeout(_))));
            assert_eq!(pool.stats().pending, 0);
            assert!(pool.lock().pending.is_empty());
            assert_eq!(pacer.0.places.available_permits(), 2);
        }
        assert_eq!(pool.stats().rejected, 300);
        assert!(pool.stats().queue_wait >= Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_waiters_and_closes_admission() {
        let pacer = StartPacer::new("fleet", 1, 2).unwrap();
        let pool = test_pool(PoolConfig {
            start_pacer: Some(pacer.clone()),
            ..config(1, true)
        });
        pacer.wait().await.unwrap();
        let mut waiting = Box::pin(pool.start("a"));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert!(matches!(pool.start("b").await, Err(Error::Config(_))));
        pool.shutdown().await.unwrap();
        assert!(matches!(waiting.await, Err(Error::SessionClosed(_))));
        pool.shutdown().await.unwrap();
        assert!(matches!(
            pool.start("c").await,
            Err(Error::SessionClosed(_))
        ));
        assert_eq!(pool.stats().pending, 0);
    }

    #[test]
    fn only_service_throttling_counts_as_throttling() {
        let service = |code: &str| Error::Aws {
            operation: "StartSession",
            code: Some(code.into()),
            message: String::new(),
        };
        assert!(is_throttled(&service("ThrottlingException")));
        assert!(!is_throttled(&service("TargetNotConnected")));
        assert!(!is_throttled(&Error::Timeout(Duration::from_secs(3))));
        assert!(!is_throttled(&Error::Config("start queue is full".into())));
    }

    #[test]
    fn stats_start_at_zero() {
        assert_eq!(
            PoolStats::default(),
            PoolStats {
                live: 0,
                started: 0,
                ended: 0,
                ..Default::default()
            }
        );
    }
}
