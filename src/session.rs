//! Session lifecycle: starting, using and ending an SSM session.
//!
//! [`SessionManager`] calls `ssm:StartSession` and hands back a [`Session`] with
//! the data channel already open. A session is alive until something ends it,
//! and *anything* that ends it — a clean [`terminate`](Session::terminate), the
//! agent hanging up, a dead network, a protocol violation — resolves
//! [`Session::closed`] and records a [`CloseReason`].
//!
//! That single rule is what makes the higher layers work: the port forwarder
//! stops accepting when the tunnel dies, the pool reaps dead entries, and
//! [`ReconnectingSession`] knows when to rebuild. A session cannot be
//! simultaneously "connected" and not running.
//!
//! [`ReconnectingSession`]: crate::ReconnectingSession

use bytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};
use zeroize::Zeroizing;

use crate::binary_protocol::{PayloadType, DEFAULT_PAYLOAD_CHUNK_SIZE};
use crate::channels::{OutputFanout, OutputStream, DEFAULT_SUBSCRIBER_CAPACITY};
use crate::connection::{self, Command, ConnectionParams, Continuity, EndpointPolicy};
use crate::crypto::SessionCrypto;
use crate::documents::{SessionType, SsmDocument};
use crate::errors::{Error, Result};
use crate::metrics::{self, names};
use crate::signing::UpgradeSigner;

/// Longest `Target` that `ssm:StartSession` accepts.
///
/// Counted in **characters**, not bytes: the API's length constraints are
/// expressed over the string, so a multi-byte target is not penalised for its
/// encoding.
const MAX_TARGET_CHARS: usize = 400;

/// Longest `Reason` that `ssm:StartSession` accepts, in characters.
///
/// The API's pattern is `^.{1,256}$`, so an empty reason is rejected as well as
/// an over-long one.
const MAX_REASON_CHARS: usize = 256;

/// Why a session ended.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CloseReason {
    /// The local application called [`Session::terminate`].
    Terminated,
    /// The agent closed the channel.
    AgentClosed {
        /// Exit status of the remote process, when the agent reported one.
        exit_code: Option<i32>,
        /// The agent's own explanation, when it sent one.
        ///
        /// A `channel_closed` message carries a JSON body whose `Output` field
        /// says *why* — "Connection refused" from a port forward whose target
        /// is down, a plugin error, an operator termination. Without this the
        /// only signal is "the session ended", which is rarely enough to act
        /// on.
        detail: Option<String>,
    },
    /// No traffic arrived from the agent within the idle timeout.
    PeerUnresponsive {
        /// How long the channel had been silent.
        idle: Duration,
    },
    /// The agent never acknowledged a message despite repeated retransmission.
    DeliveryFailed {
        /// Sequence number that was never acknowledged.
        sequence: i64,
        /// Number of transmission attempts made.
        attempts: u32,
    },
    /// The WebSocket transport failed.
    Transport(String),
    /// The peer violated the SSM protocol, or required something unsupported.
    Protocol(String),
}

impl std::fmt::Debug for CloseReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}

impl std::fmt::Display for CloseReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CloseReason::Terminated => f.write_str("terminated by the local application"),
            CloseReason::AgentClosed { exit_code, detail } => {
                f.write_str("the agent closed the session")?;
                if detail.is_some() {
                    f.write_str(" (remote detail available)")?;
                }
                if let Some(code) = exit_code {
                    write!(f, " (exit code {code})")?;
                }
                Ok(())
            }
            CloseReason::PeerUnresponsive { idle } => {
                write!(f, "no traffic from the agent for {idle:?}")
            }
            CloseReason::DeliveryFailed { sequence, attempts } => write!(
                f,
                "message {sequence} was never acknowledged after {attempts} attempts"
            ),
            CloseReason::Transport(e) => write!(f, "transport failure: {e}"),
            CloseReason::Protocol(e) => write!(f, "protocol failure: {e}"),
        }
    }
}

impl CloseReason {
    /// Whether the session ended for a reason a reconnect could plausibly fix.
    pub fn is_recoverable(&self) -> bool {
        matches!(
            self,
            CloseReason::PeerUnresponsive { .. }
                | CloseReason::DeliveryFailed { .. }
                | CloseReason::Transport(_)
        )
    }

    /// Whether a reconnect should **resume** this session rather than replace
    /// it.
    ///
    /// Narrower than [`is_recoverable`](Self::is_recoverable), and the gap is
    /// [`DeliveryFailed`](Self::DeliveryFailed): resuming carries the
    /// unacknowledged backlog back to the agent that just spent its entire
    /// retransmission budget not acknowledging it. The reference plugin
    /// terminates the session outright in that case; replacing it keeps a
    /// recovery path without re-presenting what was already refused.
    pub fn is_resumable(&self) -> bool {
        matches!(
            self,
            CloseReason::PeerUnresponsive { .. } | CloseReason::Transport(_)
        )
    }
}

// ---------------------------------------------------------------------------
// SessionCore
// ---------------------------------------------------------------------------

/// State shared between a [`Session`] handle and the tasks driving its channel.
pub(crate) struct SessionCore {
    session_id: String,
    fanout: OutputFanout,
    subscriber_capacity: usize,

    /// Set once the agent will accept data; cleared by `pause_publication`.
    sendable: AtomicBool,
    sendable_notify: Notify,

    closed: AtomicBool,
    closed_notify: Notify,
    close_reason: Mutex<Option<CloseReason>>,

    /// Woken whenever an acknowledgement frees space in the outgoing buffer.
    ack_notify: Notify,

    /// Sequence, buffer and cipher state that outlives this channel. Held here
    /// so `crypto()` reaches it from every call site unchanged.
    continuity: Arc<Continuity>,
    agent_version: OnceLock<String>,
    banner: Mutex<Option<String>>,
    exit_code: Mutex<Option<i32>>,
}

impl SessionCore {
    pub(crate) fn new(
        session_id: String,
        subscriber_capacity: usize,
        continuity: Arc<Continuity>,
    ) -> Self {
        Self {
            session_id,
            fanout: OutputFanout::bounded(Arc::clone(&continuity.budget), continuity.reader_limit),
            subscriber_capacity,
            sendable: AtomicBool::new(false),
            sendable_notify: Notify::new(),
            closed: AtomicBool::new(false),
            closed_notify: Notify::new(),
            close_reason: Mutex::new(None),
            ack_notify: Notify::new(),
            continuity,
            agent_version: OnceLock::new(),
            banner: Mutex::new(None),
            exit_code: Mutex::new(None),
        }
    }

    /// End the session, recording why. Only the first caller's reason is kept.
    pub(crate) fn close(&self, reason: CloseReason) {
        let mut stored = lock(&self.close_reason);
        if stored.is_some() {
            return;
        }
        // A terminal close cannot fill an unresolved sequence gap. Keep
        // transport failures resumable so the replacement reader can drain it.
        let reason = if matches!(reason, CloseReason::AgentClosed { .. })
            && !self.continuity.incoming.is_empty()
        {
            CloseReason::Protocol("session ended with missing output sequences".into())
        } else {
            reason
        };
        *stored = Some(reason.clone());
        self.closed.store(true, Ordering::Release);
        drop(stored);
        if matches!(reason, CloseReason::DeliveryFailed { .. }) {
            metrics::counter(names::DELIVERY_FAILURES, 1);
        }
        if reason == CloseReason::Terminated {
            info!("session terminated");
        } else {
            warn!(%reason, "session ended");
        }
        metrics::counter(names::SESSIONS_ENDED, 1);

        self.fanout.close();
        self.closed_notify.notify_waiters();
        // Release anyone parked on readiness or buffer space so they observe the
        // close instead of waiting for a signal that will never come.
        self.sendable_notify.notify_waiters();
        self.ack_notify.notify_waiters();
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Resolves once the session has ended, immediately if it already has.
    pub(crate) async fn closed(&self) {
        // Register before the flag check. `notify_waiters` only wakes futures
        // that are *already enqueued*, and merely constructing a `Notified` does
        // not enqueue it — that happens on the first poll, or eagerly via
        // `enable()`. Without the `enable()` a close landing between the check
        // and the first await wakes nobody and parks this task forever.
        let notified = self.closed_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_closed() {
            return;
        }
        notified.await;
    }

    pub(crate) fn close_reason(&self) -> Option<CloseReason> {
        lock(&self.close_reason).clone()
    }

    pub(crate) fn set_sendable(&self, sendable: bool) {
        let previous = self.sendable.swap(sendable, Ordering::Release);
        if sendable && !previous {
            self.sendable_notify.notify_waiters();
        }
    }

    pub(crate) fn is_sendable(&self) -> bool {
        self.sendable.load(Ordering::Acquire)
    }

    /// Resolves once the agent will accept data.
    pub(crate) async fn wait_sendable(&self) {
        loop {
            // `enable()` before the check, for the reason spelled out on
            // [`Self::closed`]: constructing the future does not enqueue it.
            let notified = self.sendable_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_sendable() || self.is_closed() {
                return;
            }
            notified.await;
        }
    }

    pub(crate) fn notify_ack(&self) {
        self.ack_notify.notify_waiters();
    }

    /// A future that resolves on the next acknowledgement.
    ///
    /// Returned already enqueued, so a caller can create it, test whether it
    /// still needs to wait, and only then await — without racing an
    /// acknowledgement that lands in between. Awaiting a stale one simply parks
    /// until the *next* acknowledgement, which is why the ordering matters:
    /// the one that frees buffer space must not be the one that is missed.
    pub(crate) fn ack_notified(&self) -> impl std::future::Future<Output = ()> + '_ {
        let notified = self.ack_notify.notified();
        // `Box::pin` so the caller gets a nameable, `Unpin` future it can hold
        // across the `track()` attempt.
        let mut notified = Box::pin(notified);
        notified.as_mut().enable();
        notified
    }

    pub(crate) fn emit_output(&self, kind: crate::binary_protocol::PayloadType, data: Bytes) {
        if !self.fanout.send_frame(kind, data) {
            self.close(CloseReason::Protocol(
                "session output byte budget exhausted".into(),
            ));
        }
    }

    pub(crate) fn subscribe(&self) -> OutputStream {
        self.fanout.subscribe(self.subscriber_capacity)
    }

    pub(crate) fn crypto(&self) -> Option<Arc<SessionCrypto>> {
        self.continuity.crypto()
    }

    pub(crate) fn set_crypto(&self, crypto: Arc<SessionCrypto>) {
        self.continuity.set_crypto(crypto);
    }

    pub(crate) fn set_agent_version(&self, version: Option<&str>) {
        if let Some(v) = version {
            let _ = self.agent_version.set(v.to_owned());
        }
    }

    pub(crate) fn agent_version(&self) -> Option<&str> {
        self.agent_version.get().map(String::as_str)
    }

    pub(crate) fn set_session_banner(&self, banner: Option<String>) {
        *lock(&self.banner) = banner;
    }

    pub(crate) fn banner(&self) -> Option<String> {
        lock(&self.banner).clone()
    }

    pub(crate) fn set_exit_code(&self, code: i32) -> Result<()> {
        let mut status = lock(&self.exit_code);
        if status.is_some_and(|previous| previous != code) {
            return Err(Error::protocol("conflicting exit statuses"));
        }
        *status = Some(code);
        Ok(())
    }

    pub(crate) fn exit_code(&self) -> Option<i32> {
        *lock(&self.exit_code)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// How a session is started and how its data channel behaves.
///
/// Prefer [`SessionBuilder`] for anything beyond the defaults.
///
/// [`SessionBuilder`]: crate::SessionBuilder
#[derive(Debug, Clone)]
pub struct SessionConfig {
    /// What to connect to: an instance ID, `mi-` managed instance, ECS target
    /// or ARN. See [`SessionManager::start_session`] for the accepted forms.
    ///
    /// At most 400 characters. The *shape* is not checked here; AWS validates
    /// that authoritatively.
    pub target: String,

    /// The SSM document to run, and its parameters.
    ///
    /// `None` starts a plain shell session, which is what `aws ssm
    /// start-session` does with no `--document-name`.
    pub document: Option<DocumentSpec>,

    /// Free-text reason recorded in CloudTrail for this session.
    ///
    /// At most 256 characters, and not empty — leave it `None` rather than
    /// setting an empty string.
    pub reason: Option<String>,

    /// How long to wait for the session to become ready before giving up.
    pub ready_timeout: Duration,
    /// Fail closed unless the agent confirms KMS session encryption.
    pub require_encryption: bool,

    /// How often to send a WebSocket keep-alive ping.
    pub heartbeat_interval: Duration,

    /// Declare the connection dead after this long with no inbound traffic.
    ///
    /// Must exceed [`heartbeat_interval`](Self::heartbeat_interval); the
    /// gateway replies to pings, so a healthy channel is never idle for longer
    /// than one interval plus a round trip.
    pub idle_timeout: Duration,

    /// Bytes per protocol message when splitting caller data.
    ///
    /// Defaults to [`DEFAULT_PAYLOAD_CHUNK_SIZE`], matching the reference
    /// plugin. Larger chunks trade acknowledgement granularity for throughput
    /// and are worth raising for bulk port-forward traffic.
    pub payload_chunk_size: usize,

    /// Queue depth for each [`Session::output`] subscriber, in messages.
    ///
    /// A subscriber that exceeds this backlog is evicted; see [`OutputStream`].
    pub output_buffer: usize,
    /// Retained user data across pending writes, retries, reordering and output.
    /// Control frames, transient encoding and caller-owned results are separate.
    pub buffer_bytes: usize,
    /// Maximum queued output bytes per subscriber, in addition to the message cap.
    pub output_bytes: usize,

    /// Which endpoints the data channel may connect to.
    pub endpoint_policy: EndpointPolicy,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            target: String::new(),
            document: None,
            reason: None,
            ready_timeout: Duration::from_secs(30),
            require_encryption: false,
            heartbeat_interval: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(120),
            payload_chunk_size: DEFAULT_PAYLOAD_CHUNK_SIZE,
            output_buffer: DEFAULT_SUBSCRIBER_CAPACITY,
            buffer_bytes: 64 << 20,
            output_bytes: 16 << 20,
            endpoint_policy: EndpointPolicy::AwsOnly,
        }
    }
}

impl SessionConfig {
    /// Start a session against `target` with default settings.
    pub fn new(target: impl Into<String>) -> Self {
        Self {
            target: target.into(),
            ..Default::default()
        }
    }

    /// The session type implied by the configured document.
    pub fn session_type(&self) -> SessionType {
        self.document
            .as_ref()
            .map_or(SessionType::StandardStream, |d| d.session_type)
    }

    fn validate(&self) -> Result<()> {
        if self.require_encryption && !cfg!(feature = "kms") {
            return Err(Error::Unsupported(
                "required encryption needs the kms feature".into(),
            ));
        }
        if self.ready_timeout.is_zero()
            || self.heartbeat_interval.is_zero()
            || tokio::time::Instant::now()
                .checked_add(self.ready_timeout)
                .is_none()
        {
            return Err(Error::Config(
                "set a positive, finite readiness and heartbeat interval".into(),
            ));
        }
        if self.output_bytes == 0 || self.output_bytes > self.buffer_bytes {
            return Err(Error::Config(
                "output_bytes must be positive and no larger than buffer_bytes".into(),
            ));
        }
        if let Some(doc) = &self.document {
            let expected = match doc.name.as_str() {
                "AWS-StartPortForwardingSession" | "AWS-StartPortForwardingSessionToRemoteHost" => {
                    SessionType::Port
                }
                ""
                | "SSM-SessionManagerRunShell"
                | "AWS-StartInteractiveCommand"
                | "AWS-StartNonInteractiveCommand"
                | "AWS-StartSSHSession"
                | "AWS-PasswordReset" => SessionType::StandardStream,
                _ => doc.session_type,
            };
            if doc.session_type != expected {
                return Err(Error::Config(
                    "document and declared stream type disagree".into(),
                ));
            }
        }
        if self.output_buffer == 0 || self.output_buffer > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::Config("invalid output queue depth".into()));
        }

        if self.target.trim().is_empty() {
            return Err(Error::Config("target must not be empty".into()));
        }
        // Length only, never a pattern: AWS validates the shape of a target
        // authoritatively, and a client-side guess breaks new target types
        // before this crate learns about them.
        let target_chars = self.target.chars().count();
        if target_chars > MAX_TARGET_CHARS {
            return Err(Error::Config(format!(
                "target is {target_chars} characters; ssm:StartSession accepts \
                 at most {MAX_TARGET_CHARS}"
            )));
        }
        if let Some(reason) = &self.reason {
            let reason_chars = reason.chars().count();
            if reason_chars == 0 {
                return Err(Error::Config(
                    "reason must not be empty; leave it unset instead".into(),
                ));
            }
            if reason_chars > MAX_REASON_CHARS {
                return Err(Error::Config(format!(
                    "reason is {reason_chars} characters; ssm:StartSession \
                     accepts at most {MAX_REASON_CHARS}"
                )));
            }
        }
        if self.payload_chunk_size == 0 {
            return Err(Error::Config(
                "payload_chunk_size must be at least 1".into(),
            ));
        }
        if self.payload_chunk_size > crate::binary_protocol::MAX_PAYLOAD_SIZE {
            return Err(Error::Config(format!(
                "payload_chunk_size {} exceeds the {}-byte protocol limit",
                self.payload_chunk_size,
                crate::binary_protocol::MAX_PAYLOAD_SIZE
            )));
        }
        if self.idle_timeout <= self.heartbeat_interval {
            return Err(Error::Config(format!(
                "idle_timeout ({:?}) must exceed heartbeat_interval ({:?}), \
                 otherwise a healthy connection is declared dead between pings",
                self.idle_timeout, self.heartbeat_interval
            )));
        }
        Ok(())
    }
}

/// A resolved SSM document name and its parameters.
#[derive(Clone, PartialEq, Eq)]
pub struct DocumentSpec {
    /// Document name, e.g. `AWS-StartPortForwardingSession`.
    pub name: String,
    /// Document parameters as the `StartSession` API expects them.
    pub parameters: std::collections::HashMap<String, Vec<String>>,
    /// The session type this document produces.
    pub session_type: SessionType,
}

impl std::fmt::Debug for DocumentSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocumentSpec")
            .field("session_type", &self.session_type)
            .finish_non_exhaustive()
    }
}

impl DocumentSpec {
    /// Build a spec from any [`SsmDocument`].
    pub fn new(document: &impl SsmDocument) -> Self {
        Self {
            name: document.document_name().to_owned(),
            parameters: document.parameters(),
            session_type: document.session_type(),
        }
    }
}

// ---------------------------------------------------------------------------
// Session
// ---------------------------------------------------------------------------

/// Everything [`Session::open`] needs.
///
/// A struct rather than eight positional arguments: three of them are
/// `Option`s of similar-looking types, and a call site that mixed two up would
/// still compile.
pub(crate) struct Opening {
    pub session_id: String,
    pub config: SessionConfig,
    pub stream_url: String,
    pub token: Zeroizing<String>,
    pub ssm: Option<Arc<aws_sdk_ssm::Client>>,
    pub signer: Option<UpgradeSigner>,
    /// Stream state to inherit; [`Continuity::fresh`] for a new session.
    pub continuity: Arc<Continuity>,
    #[cfg(feature = "kms")]
    pub kms: Option<aws_sdk_kms::Client>,
}

/// An open SSM session.
///
/// Cheap to share: wrap it in an [`Arc`] and hand it to as many tasks as you
/// like. Every method takes `&self`.
///
/// # Ending a session
///
/// Call [`terminate`](Self::terminate) to shut down cleanly — it closes the
/// data channel *and* calls `ssm:TerminateSession` so AWS releases the session
/// immediately. Dropping a `Session` without terminating aborts the local tasks
/// but leaves the AWS-side session to expire on its own idle timeout.
pub struct Session {
    core: Arc<SessionCore>,
    commands: mpsc::Sender<Command>,
    config: SessionConfig,
    ssm: Option<Arc<aws_sdk_ssm::Client>>,
    continuity: Arc<Continuity>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    initial_output: Mutex<Option<OutputStream>>,
    ready_deadline: tokio::time::Instant,
    released: tokio::sync::OnceCell<Result<()>>,
    disarmed: AtomicBool,
}

impl Session {
    pub(crate) async fn open(opening: Opening) -> Result<Self> {
        let Opening {
            session_id,
            config,
            stream_url,
            token,
            ssm,
            signer,
            continuity,
            #[cfg(feature = "kms")]
            kms,
        } = opening;
        let core = Arc::new(SessionCore::new(
            session_id.clone(),
            config.output_buffer,
            Arc::clone(&continuity),
        ));

        // A short command can finish before connect returns.
        let initial_output = Mutex::new(Some(core.subscribe()));
        let ready_deadline = tokio::time::Instant::now() + config.ready_timeout;
        let (commands, tasks) = tokio::time::timeout_at(
            ready_deadline,
            connection::connect(
                Arc::clone(&core),
                ConnectionParams {
                    intent: connection::Intent::new(&config),
                    session_id,
                    target: config.target.clone(),
                    stream_url,
                    token,
                    chunk_size: config.payload_chunk_size,
                    endpoint_policy: config.endpoint_policy,
                    signer,
                    continuity: Arc::clone(&continuity),
                    heartbeat_interval: config.heartbeat_interval,
                    idle_timeout: config.idle_timeout,
                    #[cfg(feature = "kms")]
                    kms,
                },
            ),
        )
        .await
        .map_err(|_| Error::Timeout(config.ready_timeout))??;

        metrics::counter(names::SESSIONS_STARTED, 1);
        Ok(Self {
            core,
            commands,
            config,
            ssm,
            continuity,
            tasks: Mutex::new(tasks),
            initial_output,
            ready_deadline,
            released: tokio::sync::OnceCell::new(),
            disarmed: AtomicBool::new(false),
        })
    }

    /// Open a session on a data channel someone else obtained.
    ///
    /// `ssm:StartSession` returns a session ID, a stream URL and a token. When
    /// that call happens somewhere else — a broker service that holds the IAM
    /// permissions, a Lambda that mints short-lived sessions, a test harness
    /// standing in for the gateway — pass its three values here and skip the
    /// AWS round trip entirely.
    ///
    /// The resulting session has no SSM client, so [`terminate`](Self::terminate)
    /// closes the data channel but cannot call `ssm:TerminateSession`. Whoever
    /// started the session owns releasing it.
    ///
    /// For protected sessions use `attach_with_kms` and provide the original target.
    ///
    /// ```no_run
    /// # use aws_ssm_bridge::{Session, SessionConfig};
    /// # async fn example(id: String, url: String, token: String) -> aws_ssm_bridge::Result<()> {
    /// let session = Session::attach(id, url, token, SessionConfig::new("i-0123456789abcdef0"))
    ///     .await?;
    /// session.wait_ready().await?;
    /// # Ok(()) }
    /// ```
    pub async fn attach(
        session_id: impl Into<String>,
        stream_url: impl Into<String>,
        token: impl Into<String>,
        config: SessionConfig,
    ) -> Result<Self> {
        config.validate()?;
        if config.require_encryption {
            return Err(Error::Config(
                "required encryption needs attach_with_kms".into(),
            ));
        }
        let continuity = Continuity::fresh(&config);
        Self::open(Opening {
            session_id: session_id.into(),
            config,
            stream_url: stream_url.into(),
            token: Zeroizing::new(token.into()),
            ssm: None,
            signer: None,
            continuity,
            #[cfg(feature = "kms")]
            kms: None,
        })
        .await
    }

    /// Attach using a caller-provided KMS client and the original target in
    /// `config`. Requires encryption. Remote teardown stays with the broker.
    #[cfg(feature = "kms")]
    pub async fn attach_with_kms(
        session_id: impl Into<String>,
        stream_url: impl Into<String>,
        token: impl Into<String>,
        mut config: SessionConfig,
        kms: aws_sdk_kms::Client,
    ) -> Result<Self> {
        config.require_encryption = true;
        config.validate()?;
        let continuity = Continuity::fresh(&config);
        Self::open(Opening {
            session_id: session_id.into(),
            config,
            stream_url: stream_url.into(),
            token: Zeroizing::new(token.into()),
            ssm: None,
            signer: None,
            continuity,
            kms: Some(kms),
        })
        .await
    }

    /// The AWS session ID, as returned by `StartSession`.
    pub fn id(&self) -> &str {
        &self.core.session_id
    }

    /// The configuration this session was started with.
    pub fn config(&self) -> &SessionConfig {
        &self.config
    }

    /// The stream state a resumed channel must inherit from this one.
    pub(crate) fn continuity(&self) -> Arc<Continuity> {
        Arc::clone(&self.continuity)
    }

    /// Current, peak and refused data queue reservations, retained across resume.
    pub fn buffer_stats(&self) -> crate::BufferStats {
        self.continuity.budget.stats()
    }

    /// Version of the SSM agent on the target, once the handshake has run.
    pub fn agent_version(&self) -> Option<&str> {
        self.core.agent_version()
    }

    /// The agent's operator message (login banner), if it sent one.
    pub fn banner(&self) -> Option<String> {
        self.core.banner()
    }

    /// Exit status of the remote process, once it has exited.
    pub fn exit_code(&self) -> Option<i32> {
        self.core.exit_code()
    }

    /// Whether session data is encrypted end-to-end with a KMS-derived key.
    pub fn is_encrypted(&self) -> bool {
        self.core.crypto().is_some()
    }

    /// Whether the agent has finished its handshake and will accept data.
    pub fn is_ready(&self) -> bool {
        !self.is_closed() && self.core.is_sendable()
    }

    /// Whether the session has ended.
    pub fn is_closed(&self) -> bool {
        self.core.is_closed()
    }

    /// Why the session ended, or `None` while it is still open.
    pub fn close_reason(&self) -> Option<CloseReason> {
        self.core.close_reason()
    }

    /// Resolve once the session has ended, for whatever reason.
    ///
    /// Cancel-safe, so it composes in `tokio::select!`:
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # async fn f(session: Arc<aws_ssm_bridge::Session>) {
    /// tokio::select! {
    ///     () = session.closed() => println!("gone: {:?}", session.close_reason()),
    ///     _ = tokio::time::sleep(std::time::Duration::from_secs(60)) => {}
    /// }
    /// # }
    /// ```
    pub async fn closed(&self) {
        self.core.closed().await;
    }

    /// Wait for the session to become ready.
    ///
    /// Ready means the agent will accept data: the handshake completing where
    /// one is negotiated, and the first output otherwise — a plain, unencrypted
    /// shell negotiates no handshake at all.
    ///
    /// Returns an error if the session ends first or
    /// [`SessionConfig::ready_timeout`] elapses. You do not need to call this
    /// before [`send`](Self::send) — outbound data is held until the agent is
    /// ready — but port forwarding and anything that must not race the
    /// handshake should await it explicitly.
    pub async fn wait_ready(&self) -> Result<()> {
        let Err(error) = self.await_ready().await else {
            return Ok(());
        };
        match self.terminate().await {
            Ok(()) => Err(error),
            Err(cleanup) => Err(Error::Cleanup {
                primary: Box::new(error),
                cleanup: Box::new(cleanup),
            }),
        }
    }

    // Forwarding owns release even when the handshake is cancelled.
    pub(crate) async fn await_ready(&self) -> Result<()> {
        Err(tokio::select! {
            biased;
            () = self.core.wait_sendable() => {
                if self.core.is_sendable() && !self.is_closed() { return Ok(()); }
                self.closed_error()
            }
            _ = tokio::time::sleep_until(self.ready_deadline) => Error::Timeout(self.config.ready_timeout),
        })
    }

    // A caller which has not yet received the handle cannot release it on
    // cancellation. Only use this for ownership transfer, never a borrowed wait.
    pub(crate) async fn wait_owned_ready(&self) -> Result<()> {
        let mut guard = self.ssm.as_ref().map(|client| PendingStart {
            client: client.clone(),
            id: Some(self.id().to_owned()),
        });
        let result = self.wait_ready().await;
        if let Some(pending) = &mut guard {
            pending.id = None;
        }
        result
    }

    /// Subscribe to the session's output.
    ///
    /// The first subscriber receives buffered output from channel opening.
    /// Later subscribers start at registration. Check `lagged()` after draining.
    pub fn output(&self) -> OutputStream {
        lock(&self.initial_output)
            .take()
            .unwrap_or_else(|| self.core.subscribe())
    }

    /// Send bytes to the remote process's standard input.
    ///
    /// Returns once the data is queued, not once the agent has acknowledged it;
    /// delivery is guaranteed by the retransmission layer, and a permanent
    /// failure ends the session with [`CloseReason::DeliveryFailed`].
    ///
    /// Large buffers are split into [`SessionConfig::payload_chunk_size`]
    /// chunks automatically. Data sent before the handshake completes is held,
    /// not dropped.
    ///
    /// Send `\r`, not `\n`, for Enter: a remote pty maps CR to NL, but Windows
    /// shells behind winpty do not accept a bare LF.
    pub async fn send(&self, data: impl Into<Bytes>) -> Result<()> {
        let data = data.into();
        if data.len() > self.config.buffer_bytes / 2 {
            return Err(Error::Config(
                "write exceeds half the session budget; send smaller chunks".into(),
            ));
        }
        // Detach small slices from arbitrarily large caller-owned backing stores.
        let data = self.continuity.budget.copy(&data)?;
        self.dispatch(Command::Data(data)).await
    }

    /// Tell the remote pty the terminal has been resized.
    pub async fn send_terminal_size(&self, cols: u16, rows: u16) -> Result<()> {
        let payload = serde_json::to_vec(&serde_json::json!({ "cols": cols, "rows": rows }))?;
        debug!(cols, rows, "sending terminal size");
        self.dispatch(Command::Control {
            payload_type: PayloadType::Size,
            data: Bytes::from(payload),
        })
        .await
    }

    async fn dispatch(&self, command: Command) -> Result<()> {
        if self.core.is_closed() {
            return Err(self.closed_error());
        }
        // Race the enqueue against closure so a caller is never parked forever
        // on a queue whose consumer has already exited.
        tokio::select! {
            biased;
            () = self.core.closed() => Err(self.closed_error()),
            result = self.commands.send(command) => {
                result.map_err(|_| self.closed_error())
            }
        }
    }

    fn closed_error(&self) -> Error {
        Error::SessionClosed(
            self.core
                .close_reason()
                .map_or_else(|| "session is closing".to_owned(), |r| r.to_string()),
        )
    }

    /// Shut the session down cleanly.
    ///
    /// Closes the data channel and calls `ssm:TerminateSession` so AWS releases
    /// the session immediately rather than waiting for its idle timeout.
    /// Concurrent callers share the remote release outcome, even after EOF.
    pub async fn terminate(&self) -> Result<()> {
        self.core.close(CloseReason::Terminated);
        let outcome = self
            .released
            .get_or_init(|| async {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
                let tasks = std::mem::take(&mut *lock(&self.tasks));
                for mut task in tasks {
                    if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
                        task.abort();
                    }
                }
                if !self.disarmed.load(Ordering::Acquire) {
                    if let Some(ssm) = &self.ssm {
                        let ended =
                            matches!(self.close_reason(), Some(CloseReason::AgentClosed { .. }));
                        return release(ssm, self.id(), ended).await;
                    }
                }
                Ok(())
            })
            .await;
        match outcome {
            Ok(()) => Ok(()),
            Err(Error::Timeout(duration)) => Err(Error::Timeout(*duration)),
            Err(Error::Aws {
                message,
                code,
                operation,
            }) => Err(Error::Aws {
                operation,
                message: message.clone(),
                code: code.clone(),
            }),
            Err(error) => Err(Error::aws(error.to_string())),
        }
    }

    pub(crate) fn disarm_termination(&self) {
        self.disarmed.store(true, Ordering::Release);
    }
}

async fn release(ssm: &aws_sdk_ssm::Client, id: &str, agent_closed: bool) -> Result<()> {
    use aws_smithy_types::error::metadata::ProvideErrorMetadata;
    let budget = Duration::from_secs(5);
    match tokio::time::timeout(budget, ssm.terminate_session().session_id(id).send())
        .await
        .map_err(|_| Error::Timeout(budget))?
    {
        Ok(_) => Ok(()),
        // A short command can finish and retire its AWS session before our
        // TerminateSession arrives. Never suppress other validation failures.
        Err(e)
            if agent_closed
                && e.code() == Some("ValidationException")
                && e.message() == Some("Session is not in a valid state") =>
        {
            Ok(())
        }
        Err(e) => Err(Error::from(e).operation("TerminateSession")),
    }
}

// Cancellation after receiving an ID must not leave the remote session unattended.
struct PendingStart {
    client: Arc<aws_sdk_ssm::Client>,
    pub(crate) id: Option<String>,
}

impl Drop for PendingStart {
    fn drop(&mut self) {
        if let (Some(id), Ok(rt)) = (self.id.take(), tokio::runtime::Handle::try_current()) {
            let client = Arc::clone(&self.client);
            rt.spawn(async move {
                if release(&client, &id, false).await.is_err() {
                    warn!("cancelled start could not release the AWS session");
                }
            });
        }
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // Mark closed so any surviving OutputStream sees EOF rather than hanging.
        self.core.close(CloseReason::Terminated);
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
    }
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("id", &self.id())
            .field("target", &self.config.target)
            .field("ready", &self.is_ready())
            .field("closed", &self.is_closed())
            .field("encrypted", &self.is_encrypted())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// SessionManager
// ---------------------------------------------------------------------------

/// Starts sessions against an AWS account.
///
/// Holds the SSM (and, with the `kms` feature, KMS) clients, so create one and
/// reuse it for every session — each client owns a connection pool.
#[derive(Clone)]
pub struct SessionManager {
    ssm: Arc<aws_sdk_ssm::Client>,
    /// Signs the data-channel upgrade. `None` when the resolved configuration
    /// has no credentials provider or no region, in which case the upgrade is
    /// sent unsigned.
    signer: Option<UpgradeSigner>,
    #[cfg(feature = "kms")]
    kms: Option<aws_sdk_kms::Client>,
}

impl SessionManager {
    /// Build a manager from the ambient AWS configuration.
    ///
    /// Uses the standard credential and region resolution chain: environment
    /// variables, `~/.aws/config`, SSO, instance metadata.
    pub async fn new() -> Result<Self> {
        let config = aws_config::load_from_env().await;
        Ok(Self::from_conf(&config))
    }

    /// Build a manager pinned to a region, resolving credentials as usual.
    pub async fn for_region(region: impl Into<String>) -> Result<Self> {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(region.into()))
            .load()
            .await;
        Ok(Self::from_conf(&config))
    }

    /// Build a manager from an existing [`aws_config::SdkConfig`].
    ///
    /// Use this to share credential providers, retry settings or an HTTP client
    /// with the rest of your application.
    pub fn from_conf(config: &aws_config::SdkConfig) -> Self {
        // Both halves are required: a signature names a region, and there is
        // no sensible default for one. Missing either means the upgrade is sent
        // unsigned rather than signed wrongly.
        let signer = match (config.credentials_provider(), config.region()) {
            (Some(credentials), Some(region)) => {
                Some(UpgradeSigner::new(credentials, region.to_string()))
            }
            _ => {
                warn!(
                    "no credentials provider or no region in the AWS configuration; \
                     the data channel upgrade will not be signed"
                );
                None
            }
        };

        Self {
            ssm: Arc::new(aws_sdk_ssm::Client::new(config)),
            signer,
            #[cfg(feature = "kms")]
            kms: Some(aws_sdk_kms::Client::new(config)),
        }
    }

    /// The underlying SSM client, for API calls this crate does not wrap.
    pub fn ssm_client(&self) -> &aws_sdk_ssm::Client {
        &self.ssm
    }

    /// Start a session and open its data channel.
    ///
    /// `target` may be any of:
    ///
    /// | Form | Example |
    /// |------|---------|
    /// | EC2 instance | `i-0123456789abcdef0` |
    /// | Managed instance | `mi-0123456789abcdef0` |
    /// | ECS Exec task | `ecs:cluster_task-id_container-runtime-id` |
    /// | ARN | `arn:aws:ec2:eu-central-1:111122223333:instance/i-0…` |
    ///
    /// Targets are not pattern-matched client-side beyond a non-empty check:
    /// AWS validates them authoritatively, and guessing the format here only
    /// breaks new target types before this crate learns about them.
    pub async fn start_session(&self, config: SessionConfig) -> Result<Session> {
        config.validate()?;

        info!("starting SSM session");

        let deadline = tokio::time::Instant::now() + config.ready_timeout;
        let mut request = self.ssm.start_session().target(&config.target);
        if let Some(document) = &config.document {
            // `ShellSession` is spelled as the empty document name, because a
            // plain shell is what `StartSession` gives you when the field is
            // absent. Sending `DocumentName: ""` is not the same thing — the
            // API rejects it — so an empty name must mean "omit", not "send".
            if !document.name.is_empty() {
                request = request.document_name(&document.name);
            }
            if !document.parameters.is_empty() {
                request = request.set_parameters(Some(document.parameters.clone()));
            }
        }
        if let Some(reason) = &config.reason {
            request = request.reason(reason);
        }

        // A cancelled owner can no longer receive a late ID. Keep only the
        // bounded control-plane request alive and return its guard with the ID.
        let budget = config.ready_timeout;
        // StartSession has no idempotency token. A retry after dispatch can
        // start a second process even if the first response was lost.
        let request = request.customize().config_override(
            aws_sdk_ssm::config::Builder::new()
                .retry_config(aws_smithy_types::retry::RetryConfig::disabled()),
        );
        let client = self.ssm.clone();
        let (response, session_id, mut pending) = tokio::spawn(async move {
            let response = tokio::time::timeout_at(deadline, request.send())
                .await
                .map_err(|_| Error::Timeout(budget))?
                .map_err(|e| Error::from(e).operation("StartSession"))?;
            let id = response
                .session_id()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| {
                    Error::aws("StartSession returned no session ID").operation("StartSession")
                })?
                .to_owned();
            let pending = PendingStart {
                client,
                id: Some(id.clone()),
            };
            Ok::<_, Error>((response, id, pending))
        })
        .await
        .map_err(|_| Error::transport("start task stopped"))??;
        let open = async {
            let stream_url = response
                .stream_url()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| Error::aws("StartSession returned no stream URL"))?
                .to_owned();
            let token = Zeroizing::new(
                response
                    .token_value()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| Error::aws("StartSession returned no token"))?
                    .to_owned(),
            );

            info!("SSM session created");

            let continuity = Continuity::fresh(&config);
            Session::open(Opening {
                session_id: session_id.clone(),
                config,
                stream_url,
                token,
                ssm: Some(Arc::clone(&self.ssm)),
                signer: self.signer.clone(),
                continuity,
                #[cfg(feature = "kms")]
                kms: self.kms.clone(),
            })
            .await
        };
        let result = tokio::time::timeout_at(deadline, open)
            .await
            .unwrap_or(Err(Error::Timeout(budget)));
        match result {
            Ok(mut session) => {
                pending.id = None;
                session.ready_deadline = deadline;
                Ok(session)
            }
            Err(primary) => {
                let cleanup = release(&self.ssm, &session_id, false).await;
                pending.id = None;
                match cleanup {
                    Ok(()) => Err(primary),
                    Err(cleanup) => Err(Error::Cleanup {
                        primary: Box::new(primary),
                        cleanup: Box::new(cleanup),
                    }),
                }
            }
        }
    }

    /// Start and wait for readiness with one deadline across the API and channel.
    pub async fn start_ready(&self, config: SessionConfig) -> Result<Session> {
        let session = self.start_session(config).await?;
        session.wait_owned_ready().await?;
        Ok(session)
    }

    /// Resume a **disconnected** session, keeping the remote process alive.
    ///
    /// `ssm:ResumeSession` returns a fresh stream URL and token for the same
    /// `SessionId`, and the agent carries on counting where it left off — so
    /// `continuity` must be the state of the channel being replaced, not a new
    /// one. Handing it fresh state would restart both sequence counters at zero
    /// and silently break the session in both directions.
    ///
    /// An identity-only response follows the reference plugin's expiry
    /// convention. Reject incomplete credentials rather than infer expiry.
    pub(crate) async fn resume_session(
        &self,
        session_id: &str,
        config: SessionConfig,
        continuity: Arc<Continuity>,
    ) -> Result<Option<Session>> {
        config.validate()?;
        info!("resuming SSM session");

        let response = self
            .ssm
            .resume_session()
            .session_id(session_id)
            .send()
            .await
            .map_err(|e| Error::from(e).operation("ResumeSession"))?;

        if response.session_id() != Some(session_id) {
            return Err(Error::protocol(
                "resume returned a different session identity",
            ));
        }
        let (stream_url, token) = match (
            response.stream_url().filter(|v| !v.is_empty()),
            response.token_value().filter(|v| !v.is_empty()),
        ) {
            (Some(url), Some(token)) => (url, token),
            (None, None) => return Ok(None),
            _ => return Err(Error::protocol("incomplete resume credentials")),
        };

        Session::open(Opening {
            session_id: session_id.to_owned(),
            config,
            stream_url: stream_url.to_owned(),
            token: Zeroizing::new(token.to_owned()),
            ssm: Some(Arc::clone(&self.ssm)),
            signer: self.signer.clone(),
            continuity,
            #[cfg(feature = "kms")]
            kms: self.kms.clone(),
        })
        .await
        .map(Some)
    }

    /// Terminate a session by ID without holding a [`Session`] handle.
    pub async fn terminate_session(&self, session_id: &str) -> Result<()> {
        self.ssm
            .terminate_session()
            .session_id(session_id)
            .send()
            .await
            .map_err(|e| Error::from(e).operation("TerminateSession"))?;
        Ok(())
    }
}

impl std::fmt::Debug for SessionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionManager").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        SessionConfig::new("i-0123456789abcdef0")
            .validate()
            .expect("defaults must be usable");
    }

    #[test]
    fn empty_target_is_rejected() {
        assert!(SessionConfig::new("   ").validate().is_err());
        assert!(SessionConfig::new("").validate().is_err());
    }

    /// `StartSession` caps `Target` at 400 characters and `Reason` at 256.
    /// Catching that here costs nothing; catching it at the API costs a round
    /// trip and reports it in the service's words rather than the caller's.
    #[test]
    fn oversized_target_and_reason_are_rejected() {
        let mut config = SessionConfig::new("i".repeat(401));
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("400"), "{err}");

        config = SessionConfig::new("i-abc");
        config.reason = Some("r".repeat(257));
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("256"), "{err}");
    }

    /// Exactly at the limit is valid — an off-by-one here rejects a request the
    /// service would have accepted, which is the worse direction to be wrong in.
    #[test]
    fn target_and_reason_at_the_limit_are_accepted() {
        let mut config = SessionConfig::new("i".repeat(400));
        config.reason = Some("r".repeat(256));
        assert!(config.validate().is_ok());
    }

    /// The API counts **characters**, not bytes (`^.{1,256}$`). A byte-length
    /// check would refuse a perfectly legal reason the moment it stopped being
    /// ASCII — an incident reference in Japanese, say.
    #[test]
    fn the_limits_count_characters_not_bytes() {
        let mut config = SessionConfig::new("i-abc");
        let reason = "é".repeat(256);
        assert_eq!(reason.len(), 512, "the fixture must be multi-byte");
        config.reason = Some(reason);
        assert!(
            config.validate().is_ok(),
            "256 characters is 256 characters whatever they encode to"
        );

        let target = "ü".repeat(400);
        assert_eq!(target.len(), 800, "the fixture must be multi-byte");
        assert!(SessionConfig::new(target).validate().is_ok());
    }

    /// The API pattern is `^.{1,256}$`, so an empty reason is not "no reason" —
    /// it is a value the service rejects. Omitting it is the caller's job.
    #[test]
    fn an_empty_reason_is_rejected_rather_than_silently_dropped() {
        let mut config = SessionConfig::new("i-abc");
        config.reason = Some(String::new());
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("reason"), "{err}");
    }

    /// An idle timeout at or below the ping interval declares healthy
    /// connections dead, so it is refused at construction rather than
    /// producing mysterious disconnects in production.
    #[test]
    fn idle_timeout_must_exceed_the_heartbeat_interval() {
        let mut config = SessionConfig::new("i-abc");
        config.heartbeat_interval = Duration::from_secs(30);
        config.idle_timeout = Duration::from_secs(30);
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("idle_timeout"), "{err}");

        config.idle_timeout = Duration::from_secs(31);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn chunk_size_bounds_are_enforced() {
        let mut config = SessionConfig::new("i-abc");
        config.payload_chunk_size = 0;
        assert!(config.validate().is_err());

        config.payload_chunk_size = crate::binary_protocol::MAX_PAYLOAD_SIZE + 1;
        assert!(config.validate().is_err());

        config.payload_chunk_size = crate::binary_protocol::MAX_PAYLOAD_SIZE;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn session_type_follows_the_document() {
        let shell = SessionConfig::new("i-abc");
        assert_eq!(shell.session_type(), SessionType::StandardStream);

        let forward = SessionConfig {
            document: Some(DocumentSpec::new(
                &crate::documents::PortForwardingSession::new(3306),
            )),
            ..SessionConfig::new("i-abc")
        };
        assert_eq!(forward.session_type(), SessionType::Port);
    }

    #[test]
    fn resumed_core_keeps_outstanding_byte_charges_once() {
        let state = Continuity::fresh(&SessionConfig::default());
        let original = SessionCore::new("one".into(), 8, state.clone());
        let wire = state.budget.track(Bytes::from_static(b"pending")).unwrap();
        assert!(state.outgoing.track(wire, 1));
        original.close(CloseReason::Transport("disconnect".into()));
        let resumed = SessionCore::new("one".into(), 8, state);
        assert_eq!(resumed.continuity.budget.stats().retained, 7);
        assert!(resumed.continuity.outgoing.acknowledge(1));
        assert_eq!(resumed.continuity.budget.stats().retained, 0);
        assert_eq!(resumed.continuity.budget.stats().peak, 7);
    }

    #[tokio::test]
    async fn close_records_the_first_reason_only() {
        let core = SessionCore::new(
            "s-1".into(),
            8,
            Continuity::fresh(&SessionConfig::default()),
        );
        core.close(CloseReason::Transport("socket reset".into()));
        core.close(CloseReason::Terminated);
        assert_eq!(
            core.close_reason(),
            Some(CloseReason::Transport("socket reset".into())),
            "the original cause must survive a later terminate"
        );
    }

    #[tokio::test]
    async fn closed_resolves_for_waiters_registered_before_and_after() {
        let core = Arc::new(SessionCore::new(
            "s-1".into(),
            8,
            Continuity::fresh(&SessionConfig::default()),
        ));

        let waiter = tokio::spawn({
            let core = Arc::clone(&core);
            async move { core.closed().await }
        });
        tokio::task::yield_now().await;
        core.close(CloseReason::Terminated);

        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("a registered waiter must be woken")
            .unwrap();

        // And a waiter arriving afterwards returns immediately.
        tokio::time::timeout(Duration::from_secs(1), core.closed())
            .await
            .expect("closing must be latched, not edge-triggered");
    }

    /// Anything parked waiting to send must be released when the session dies,
    /// otherwise a caller hangs forever on a channel that will never open.
    #[tokio::test]
    async fn closing_releases_tasks_waiting_to_send() {
        let core = Arc::new(SessionCore::new(
            "s-1".into(),
            8,
            Continuity::fresh(&SessionConfig::default()),
        ));
        let waiter = tokio::spawn({
            let core = Arc::clone(&core);
            async move { core.wait_sendable().await }
        });
        tokio::task::yield_now().await;
        core.close(CloseReason::Terminated);

        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .expect("wait_sendable must not outlive the session")
            .unwrap();
    }

    #[tokio::test]
    async fn output_stops_when_the_session_closes() {
        use futures_util::StreamExt;

        let core = SessionCore::new(
            "s-1".into(),
            8,
            Continuity::fresh(&SessionConfig::default()),
        );
        let mut output = core.subscribe();
        core.emit_output(
            crate::binary_protocol::PayloadType::Output,
            Bytes::from_static(b"hello"),
        );
        core.close(CloseReason::Terminated);

        assert_eq!(output.next().await.unwrap(), Bytes::from_static(b"hello"));
        assert!(output.next().await.is_none());
    }

    /// Resuming is narrower than recovering, and the gap is `DeliveryFailed`.
    ///
    /// A resume carries the unacknowledged backlog back to the same agent — the
    /// one that just spent its whole retransmission budget not acknowledging
    /// it. The reference plugin terminates outright there; replacing keeps a
    /// recovery path without re-presenting what was already refused.
    #[test]
    fn delivery_failure_is_recoverable_but_not_resumable() {
        let failed = CloseReason::DeliveryFailed {
            sequence: 7,
            attempts: 3000,
        };
        assert!(failed.is_recoverable(), "a replacement can still help");
        assert!(
            !failed.is_resumable(),
            "resuming would re-send exactly what the agent refused"
        );
    }

    #[test]
    fn a_dead_or_broken_channel_is_resumable() {
        assert!(CloseReason::Transport("reset".into()).is_resumable());
        assert!(CloseReason::PeerUnresponsive {
            idle: Duration::from_secs(120)
        }
        .is_resumable());
    }

    /// Nothing the agent or the protocol decided is resumed: a resume would
    /// reopen a session the other end has already finished with.
    #[test]
    fn a_deliberate_or_protocol_close_is_neither() {
        for reason in [
            CloseReason::Terminated,
            CloseReason::AgentClosed {
                exit_code: Some(0),
                detail: None,
            },
            CloseReason::Protocol("bad digest".into()),
        ] {
            assert!(!reason.is_recoverable(), "{reason}");
            assert!(!reason.is_resumable(), "{reason}");
        }
    }

    #[test]
    fn close_reason_recoverability_is_classified() {
        assert!(CloseReason::Transport("reset".into()).is_recoverable());
        assert!(CloseReason::PeerUnresponsive {
            idle: Duration::from_secs(120)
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
    fn close_reason_messages_name_the_cause() {
        assert!(CloseReason::AgentClosed {
            exit_code: Some(3),
            detail: None
        }
        .to_string()
        .contains('3'));
        assert!(CloseReason::DeliveryFailed {
            sequence: 9,
            attempts: 3000
        }
        .to_string()
        .contains("3000"));
    }

    #[tokio::test]
    async fn pause_publication_stops_sending_until_resumed() {
        let core = Arc::new(SessionCore::new(
            "s-1".into(),
            8,
            Continuity::fresh(&SessionConfig::default()),
        ));
        core.set_sendable(true);
        assert!(core.is_sendable());

        core.set_sendable(false);
        assert!(!core.is_sendable());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), core.wait_sendable())
                .await
                .is_err(),
            "a paused session must not report itself sendable"
        );

        core.set_sendable(true);
        tokio::time::timeout(Duration::from_millis(50), core.wait_sendable())
            .await
            .expect("resuming must release waiters");
    }
}

#[cfg(test)]
#[path = "live_recovery.rs"]
mod live_recovery;
