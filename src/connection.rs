//! The MGS data channel: WebSocket transport, framing and message routing.
//!
//! # Task topology
//!
//! ```text
//!                    ┌──────────────┐
//!   Session::send ──►│ command task │──┐
//!                    └──────────────┘  │
//!                    ┌──────────────┐  ├──► writer task ──► WebSocket sink
//!   retransmit ─────►│  scheduler   │──┤
//!                    └──────────────┘  │
//!                    ┌──────────────┐  │
//!   heartbeat ──────►│    pinger    │──┘
//!                    └──────────────┘
//!
//!   WebSocket stream ──► reader task ──┬──► output fan-out (consumers)
//!                                      ├──► acknowledgements (writer task)
//!                                      └──► handshake / control handling
//! ```
//!
//! The WebSocket is split so the reader never waits on the writer. Exactly one
//! task owns the sink; everything else enqueues on a bounded channel, which
//! gives backpressure without a mutex on the hot path.
//!
//! Every task exits when [`SessionCore::close`] fires, and every exit path calls
//! it — so a failure anywhere (dead peer, protocol violation, socket error)
//! tears the whole session down and wakes anyone waiting on it. There is no
//! state in which the session looks alive but nothing is running.

use bytes::Bytes;
use futures_util::{
    stream::{SplitSink, SplitStream},
    SinkExt, StreamExt,
};
use serde::Serialize;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{self, Message},
    MaybeTlsStream, WebSocketStream,
};
use tracing::{debug, error, info, trace, warn};
use zeroize::Zeroizing;

use crate::ack::{self, IncomingBuffer, OutgoingBuffer, RetransmitAction};
use crate::binary_protocol::{
    ClientMessage, ControlFlag, MessageType, PayloadType, MAX_PAYLOAD_SIZE,
};
use crate::errors::{Error, Result};
use crate::handshake::{
    self, EncryptionChallengeRequest, HandshakeComplete, HandshakeHandler, HandshakeRequest,
};
use crate::metrics::{self, names};
use crate::session::{CloseReason, SessionCore};
use crate::signing::{self, UpgradeSigner};

/// Schema version sent in the data-channel open message.
const MESSAGE_SCHEMA_VERSION: &str = "1.0";

/// How often the retransmit scheduler examines the outgoing buffer.
///
/// Matches `config.ResendSleepInterval` in the reference plugin.
const RETRANSMIT_TICK: Duration = Duration::from_millis(100);

/// Retransmission attempts before the session is declared unrecoverable.
///
/// Matches `config.ResendMaxAttempt`.
const MAX_RETRANSMIT_ATTEMPTS: u32 = 3000;

/// Unacknowledged messages held in each direction.
///
/// Matches `config.{In,Out}goingMessageBufferCapacity`.
const MESSAGE_BUFFER_CAPACITY: usize = 10_000;

/// Depth of the queue feeding the writer task.
const WRITER_QUEUE_DEPTH: usize = 1024;

/// Depth of the queue feeding the command task from [`Session::send`].
///
/// [`Session::send`]: crate::Session::send
pub(crate) const COMMAND_QUEUE_DEPTH: usize = 256;

/// WebSocket dial attempts before giving up.
///
/// Only network-level failures are retried; an HTTP error from the service
/// (expired token, wrong signature) will not fix itself.
const CONNECT_ATTEMPTS: u32 = 3;

type WsStream = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;
type WsSink = SplitSink<WsStream, Message>;
type WsSource = SplitStream<WsStream>;

// ---------------------------------------------------------------------------
// Endpoint policy
// ---------------------------------------------------------------------------

/// Which WebSocket endpoints the client is willing to connect to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EndpointPolicy {
    /// Require `wss://` and an AWS-operated SSM messages endpoint.
    ///
    /// Accepts the regional, FIPS and VPC-endpoint hostname forms:
    ///
    /// ```text
    /// wss://ssmmessages.us-east-1.amazonaws.com/…
    /// wss://ssmmessages-fips.us-gov-west-1.amazonaws.com/…
    /// wss://ssmmessages.cn-north-1.amazonaws.com.cn/…
    /// wss://vpce-0abc-1def.ssmmessages.eu-central-1.vpce.amazonaws.com/…
    /// ```
    #[default]
    AwsOnly,
    /// Accept any `wss://` or `ws://` URL.
    ///
    /// Intended for tests against a local mock gateway. Using this against
    /// untrusted input removes the guard that keeps a tampered `StartSession`
    /// response from redirecting the session token to a host of the attacker's
    /// choosing.
    AllowAny,
}

impl EndpointPolicy {
    /// Check a stream URL against this policy.
    pub(crate) fn validate(self, raw: &str) -> Result<()> {
        let url = url::Url::parse(raw)
            .map_err(|e| Error::Endpoint(format!("stream URL is not a valid URL: {e}")))?;

        if !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || raw
                .bytes()
                .any(|b| b.is_ascii_control() || b == b'\\' || b == b' ')
        {
            return Err(Error::Endpoint(
                "invalid stream URL authority or fragment".into(),
            ));
        }
        if self == EndpointPolicy::AllowAny {
            return match url.scheme() {
                "ws" | "wss" => Ok(()),
                _ => Err(Error::Endpoint(
                    "stream URL scheme must be ws or wss".into(),
                )),
            };
        }
        if url.scheme() != "wss" || url.port_or_known_default() != Some(443) {
            return Err(Error::Endpoint(
                "stream URL must use wss:// on port 443".into(),
            ));
        }
        let host = url.host_str().unwrap_or_default();
        let regional = host
            .strip_suffix(".amazonaws.com")
            .or_else(|| host.strip_suffix(".amazonaws.com.cn"));
        let approved = regional.is_some_and(|prefix| {
            let labels: Vec<_> = prefix.split('.').collect();
            let region = match labels.as_slice() {
                ["ssmmessages" | "ssmmessages-fips", region] => region,
                [id, "ssmmessages" | "ssmmessages-fips", region, "vpce"]
                    if id.starts_with("vpce-") && id.len() > 5 =>
                {
                    region
                }
                _ => return false,
            };
            region.split('-').count() >= 3
                && region.split('-').all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
                })
                && region.ends_with(|c: char| c.is_ascii_digit())
        });
        if !approved {
            return Err(Error::Endpoint(
                "expected an AWS SSM messages endpoint; verify region and PrivateLink DNS".into(),
            ));
        }
        Ok(())
    }
}

/// Caller intent is independent of the mode reported by the remote peer.
#[derive(Debug)]
pub(crate) struct Intent {
    port: bool,
    ssh: bool,
    local_port: String,
    require_encryption: bool,
}

impl Intent {
    pub(crate) fn new(config: &crate::SessionConfig) -> Self {
        let doc = config.document.as_ref();
        Self {
            port: config.session_type() == crate::SessionType::Port,
            ssh: doc.is_some_and(|d| d.name == "AWS-StartSSHSession"),
            local_port: doc
                .and_then(|d| d.parameters.get("localPortNumber"))
                .and_then(|v| v.first())
                .map(|s| s.trim())
                .filter(|v| !v.is_empty())
                .unwrap_or("0")
                .into(),
            require_encryption: config.require_encryption,
        }
    }

    fn validate(&self, request: &HandshakeRequest) -> Result<()> {
        use handshake::ActionType;
        let mut types = request
            .requested_client_actions
            .iter()
            .filter(|a| a.action_type == ActionType::SessionType);
        let params = types
            .next()
            .map(|a| &a.action_parameters)
            .ok_or_else(|| Error::protocol("missing agent session type"))?;
        let keys = request
            .requested_client_actions
            .iter()
            .filter(|a| a.action_type == ActionType::KmsEncryption)
            .count();
        if types.next().is_some() || keys > 1 {
            return Err(Error::protocol("duplicate handshake action"));
        }
        if self.require_encryption && keys != 1 {
            return Err(Error::Crypto(
                "session requires KMS encryption; check session preferences".into(),
            ));
        }
        match params["SessionType"].as_str() {
            Some("Standard_Stream" | "InteractiveCommands" | "NonInteractiveCommands")
                if !self.port && !self.ssh =>
            {
                Ok(())
            }
            Some("Port") if self.port || self.ssh => {
                let props = &params["Properties"];
                let port = props["localPortNumber"].as_str().unwrap_or("").trim();
                let kind = props["type"].as_str().unwrap_or("");
                if !(props.is_null() || props.is_object())
                    || [
                        "localPortNumber",
                        "localConnectionType",
                        "localUnixSocket",
                        "type",
                    ]
                    .iter()
                    .any(|key| props.get(*key).is_some_and(|v| !v.is_string()))
                    || !matches!(
                        props["localConnectionType"].as_str(),
                        None | Some("" | "tcp")
                    )
                    || props["localUnixSocket"]
                        .as_str()
                        .is_some_and(|v| !v.is_empty())
                    || (self.ssh
                        && (kind == "LocalPortForwarding" || !port.is_empty() && port != "0"))
                    || (self.port
                        && (!matches!(kind, "" | "LocalPortForwarding")
                            || (if port.is_empty() { "0" } else { port }) != self.local_port))
                {
                    return Err(Error::protocol(
                        "agent listener conflicts with requested session",
                    ));
                }
                Ok(())
            }
            _ => Err(Error::protocol(
                "agent session type conflicts with requested document",
            )),
        }
    }
}

// ---------------------------------------------------------------------------
// Data channel open message
// ---------------------------------------------------------------------------

/// First message on the channel: authenticates the WebSocket to the gateway.
///
/// The token travels in this JSON body, never in the URL — matching
/// `FinalizeDataChannelHandshake` in the reference plugin and keeping the
/// credential out of proxy logs and connection traces.
#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct OpenDataChannelInput<'a> {
    message_schema_version: &'a str,
    request_id: String,
    token_value: &'a str,
    client_id: &'a str,
    client_version: &'a str,
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

/// Work submitted to the data channel by the owning [`Session`].
///
/// [`Session`]: crate::Session
#[derive(Debug)]
pub(crate) enum Command {
    /// Stream bytes to the remote process (chunked and, if negotiated, encrypted).
    Data(Bytes),
    /// Send a single control payload verbatim.
    Control {
        payload_type: PayloadType,
        data: Bytes,
    },
}

/// The stream state that survives a channel being rebuilt.
///
/// `ssm:ResumeSession` hands back a new URL and token for the **same** session,
/// and the agent keeps counting where it left off — both sides of the reference
/// reset their counters in `Initialize` and never in `Reconnect`. A resumed
/// channel that restarted at zero would have its input discarded as
/// already-seen and its output parked in a reorder buffer forever, in silence.
///
/// So everything that is per-*session* rather than per-*connection* lives here
/// and is handed to the next channel.
pub(crate) struct Continuity {
    /// Sequence counter for everything this client sends — one stream, one
    /// counter — behind the mutex that serialises the whole outbound path.
    ///
    /// Two tasks reach `send_payload` concurrently: the reader answering a
    /// handshake or an encryption challenge, and the command task streaming
    /// caller data. Allocating the number, recording the message for
    /// retransmission and handing it to the writer must happen as one critical
    /// section. Interleaved, two messages would be stamped with the same
    /// sequence number and the counter would skip one, leaving a gap the agent
    /// waits on forever — the session hangs with no error anywhere.
    pub sequence: tokio::sync::Mutex<i64>,
    /// Sent but unacknowledged. Carried over rather than cleared, so a resume
    /// retransmits what the old channel never delivered.
    pub outgoing: OutgoingBuffer,
    /// Next `output_stream_data` sequence expected from the agent.
    pub expected: std::sync::atomic::AtomicI64,
    /// Out-of-order inbound messages.
    pub incoming: IncomingBuffer,
    pub(crate) budget: Arc<crate::budget::Budget>,
    pub(crate) reader_limit: usize,
    confirmed: std::sync::atomic::AtomicBool,
    /// The negotiated session cipher, if any.
    ///
    /// A resume does **not** re-run the handshake, so there is nothing to
    /// re-negotiate this with. Losing it would make `decrypt_if_needed` fall
    /// through and hand the caller ciphertext as if it were plaintext.
    pub crypto: OnceLock<Arc<crate::crypto::SessionCrypto>>,
}

impl Continuity {
    /// State for a brand-new session.
    ///
    /// A resumed session does not build a new one — it keeps the `Arc`, which
    /// is what makes the counters, the unacknowledged backlog, the reorder
    /// buffer and the cipher continuous across the rebuilt channel.
    pub(crate) fn fresh(config: &crate::SessionConfig) -> Arc<Self> {
        Arc::new(Self {
            sequence: tokio::sync::Mutex::new(0),
            outgoing: OutgoingBuffer::new(MESSAGE_BUFFER_CAPACITY, MAX_RETRANSMIT_ATTEMPTS),
            expected: std::sync::atomic::AtomicI64::new(0),
            incoming: IncomingBuffer::new(MESSAGE_BUFFER_CAPACITY),
            budget: crate::budget::Budget::new(config.buffer_bytes),
            reader_limit: config.output_bytes,
            confirmed: std::sync::atomic::AtomicBool::new(false),
            crypto: OnceLock::new(),
        })
    }

    pub(crate) fn crypto(&self) -> Option<Arc<crate::crypto::SessionCrypto>> {
        self.crypto.get().cloned()
    }

    pub(crate) fn set_crypto(&self, crypto: Arc<crate::crypto::SessionCrypto>) {
        let _ = self.crypto.set(crypto);
    }
}

impl std::fmt::Debug for Continuity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Continuity")
            .field("expected", &self.expected)
            .field("unacknowledged", &self.outgoing.len())
            .field("encrypted", &self.crypto.get().is_some())
            .finish_non_exhaustive()
    }
}

/// Everything the data channel needs to establish itself.
pub(crate) struct ConnectionParams {
    pub intent: Intent,
    pub session_id: String,
    pub target: String,
    pub stream_url: String,
    pub token: Zeroizing<String>,
    pub chunk_size: usize,
    pub endpoint_policy: EndpointPolicy,
    /// Signs the WebSocket upgrade, when the caller holds credentials.
    ///
    /// `None` for [`Session::attach`], whose caller may have none — the session
    /// was started somewhere else. The reference plugin also sends an unsigned
    /// upgrade when the stream URL is already presigned.
    ///
    /// [`Session::attach`]: crate::Session::attach
    pub signer: Option<UpgradeSigner>,
    /// Stream state inherited from the channel this one replaces, or fresh.
    pub continuity: Arc<Continuity>,
    pub heartbeat_interval: Duration,
    pub idle_timeout: Duration,
    #[cfg(feature = "kms")]
    pub kms: Option<aws_sdk_kms::Client>,
}

// ---------------------------------------------------------------------------
// Connect
// ---------------------------------------------------------------------------

/// Open the data channel and spawn the tasks that drive it.
///
/// Returns the command sender for [`Session`] and the spawned task handles, so
/// the session can abort them if it is dropped without a clean terminate.
///
/// [`Session`]: crate::Session
pub(crate) async fn connect(
    core: Arc<SessionCore>,
    params: ConnectionParams,
) -> Result<(mpsc::Sender<Command>, Vec<JoinHandle<()>>)> {
    params.endpoint_policy.validate(&params.stream_url)?;

    info!("opening SSM data channel");
    let signer = params
        .signer
        .as_ref()
        .filter(|_| params.endpoint_policy == EndpointPolicy::AwsOnly);
    let ws = dial(&params.stream_url, signer).await?;
    let (mut sink, source) = ws.split();

    // Authenticate the channel before anything else is written to it.
    let open = OpenDataChannelInput {
        message_schema_version: MESSAGE_SCHEMA_VERSION,
        request_id: uuid::Uuid::new_v4().to_string(),
        token_value: &params.token,
        client_id: &params.session_id,
        client_version: handshake::CLIENT_PROTOCOL_VERSION,
    };
    // Held in a Zeroizing buffer: this string contains the session token.
    let open_json = Zeroizing::new(serde_json::to_string(&open)?);
    sink.send(Message::Text(open_json.as_str().into()))
        .await
        .map_err(|_| Error::transport("failed to open the data channel"))?;
    debug!("data channel open message sent");

    let (writer_tx, writer_rx) = mpsc::channel::<Message>(WRITER_QUEUE_DEPTH);
    let (command_tx, command_rx) = mpsc::channel::<Command>(COMMAND_QUEUE_DEPTH);

    let shared = Arc::new(ChannelState {
        intent: params.intent,
        core: Arc::clone(&core),
        writer_tx: writer_tx.clone(),
        stream: Arc::clone(&params.continuity),
        last_inbound: Mutexed::new(Instant::now()),
        chunk_size: params.chunk_size.clamp(1, MAX_PAYLOAD_SIZE),
    });

    #[cfg(feature = "kms")]
    let handshake_handler = match params.kms {
        Some(client) => HandshakeHandler::with_kms(handshake::KmsContext {
            client,
            session_id: params.session_id.clone(),
            target_id: params.target.clone(),
        }),
        None => HandshakeHandler::new(),
    };
    #[cfg(not(feature = "kms"))]
    let handshake_handler = {
        let _ = &params.target;
        HandshakeHandler::new()
    };

    // Idle resumed shells may send neither a handshake nor start_publication.
    // Probe the new socket only when the original negotiation was confirmed.
    let probe = if shared.confirmed() {
        let nonce = Bytes::copy_from_slice(uuid::Uuid::new_v4().as_bytes());
        sink.send(Message::Ping(nonce.clone()))
            .await
            .map_err(|_| Error::transport("resume probe failed"))?;
        Some(nonce)
    } else {
        None
    };
    let tasks = vec![
        tokio::spawn(writer_task(sink, writer_rx, Arc::clone(&core))),
        tokio::spawn(reader_task(
            source,
            Arc::clone(&shared),
            handshake_handler,
            probe,
        )),
        tokio::spawn(command_task(command_rx, Arc::clone(&shared))),
        tokio::spawn(retransmit_task(Arc::clone(&shared))),
        tokio::spawn(heartbeat_task(
            Arc::clone(&shared),
            params.heartbeat_interval,
            params.idle_timeout,
        )),
    ];

    Ok((command_tx, tasks))
}

/// Dial the WebSocket, retrying only failures that a retry can fix.
///
/// The upgrade request is rebuilt on every attempt rather than reused. Two
/// reasons, and both are correctness rather than tidiness: `Sec-WebSocket-Key`
/// must be fresh per handshake, and a SigV4 signature carries the timestamp it
/// was made at — a retry after the backoff must not present a stale one into a
/// five-minute skew window.
async fn dial(url: &str, signer: Option<&UpgradeSigner>) -> Result<WsStream> {
    let mut backoff = Duration::from_millis(200);
    for attempt in 1..=CONNECT_ATTEMPTS {
        let mut request = signing::upgrade_request(url)?;
        match signer {
            // A presigned URL authenticates itself; signing it again would put
            // two credentials on one request. `IsPresignedURL` in the reference
            // makes the same call.
            Some(_) if signing::is_presigned(url) => {
                debug!("stream URL is presigned; not signing the upgrade");
            }
            Some(signer) => signer.sign(&mut request).await?,
            None => {}
        }
        // Send small terminal input and protocol acknowledgements immediately.
        match connect_async_with_config(request, None, true).await {
            Ok((ws, response)) => {
                debug!(status = ?response.status(), attempt, "WebSocket connected");
                return Ok(ws);
            }
            Err(e) => {
                // An HTTP rejection means the token or signature is bad; a TLS
                // failure means the trust chain is wrong. Neither improves on
                // a second attempt, and retrying just delays a clear error.
                let tungstenite::Error::Io(io) = e else {
                    return Err(Error::protocol(
                        "WebSocket upgrade refused; check TLS, signing and token validity",
                    ));
                };
                if attempt == CONNECT_ATTEMPTS {
                    return Err(Error::transport(format!(
                        "WebSocket connection failed ({:?}); check network access",
                        io.kind()
                    )));
                }
                warn!(attempt, kind = ?io.kind(), "WebSocket dial failed; retrying");
                tokio::time::sleep(backoff).await;
                backoff *= 2;
            }
        }
    }
    unreachable!("the loop returns on the final attempt")
}

// ---------------------------------------------------------------------------
// Shared channel state
// ---------------------------------------------------------------------------

/// A `std::sync::Mutex` wrapper that never propagates poisoning.
struct Mutexed<T>(std::sync::Mutex<T>);

impl<T> Mutexed<T> {
    fn new(value: T) -> Self {
        Self(std::sync::Mutex::new(value))
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, T> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// State shared by every task driving one data channel.
struct ChannelState {
    intent: Intent,
    core: Arc<SessionCore>,
    writer_tx: mpsc::Sender<Message>,
    /// Sequence and buffer state shared with whatever channel replaces this
    /// one; see [`Continuity`].
    stream: Arc<Continuity>,
    /// When the last frame of any kind arrived; drives dead-peer detection.
    last_inbound: Mutexed<Instant>,
    chunk_size: usize,
}

impl ChannelState {
    fn confirmed(&self) -> bool {
        self.stream
            .confirmed
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn resume_publication(&self) {
        if self.confirmed() {
            self.core.set_sendable(true);
        }
    }

    fn confirm(&self) {
        self.stream
            .confirmed
            .store(true, std::sync::atomic::Ordering::Release);
        self.core.set_sendable(true);
    }

    fn mark_inbound(&self) {
        *self.last_inbound.lock() = Instant::now();
    }

    fn idle_for(&self) -> Duration {
        self.last_inbound.lock().elapsed()
    }

    /// Enqueue a frame, waiting for room. Fails once the writer has stopped.
    async fn write(&self, message: Message) -> Result<()> {
        self.writer_tx
            .send(message)
            .await
            .map_err(|_| Error::transport("the data channel writer has stopped"))
    }

    /// Enqueue a frame without waiting; used where blocking would be worse than
    /// dropping (acknowledgements, keep-alive pings).
    fn try_write(&self, message: Message) -> bool {
        self.writer_tx.try_send(message).is_ok()
    }
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Owns the WebSocket sink and writes whatever the other tasks queue.
async fn writer_task(mut sink: WsSink, mut rx: mpsc::Receiver<Message>, core: Arc<SessionCore>) {
    loop {
        tokio::select! {
            biased;
            () = core.closed() => break,
            message = rx.recv() => {
                let Some(message) = message else { break };
                if sink.send(message).await.is_err() {
                    // Distinguish a socket dying under us from an orderly close
                    // that the reader has already reported.
                    if core.is_closed() {
                        debug!("write failed during shutdown");
                    } else {
                        core.close(CloseReason::Transport("WebSocket write failed".into()));
                    }
                    break;
                }
            }
        }
    }

    // Best-effort: tell the gateway we are going away so it can release the
    // session rather than waiting for its own idle timeout.
    let _ = sink.close().await;
    debug!("writer task finished");
}

// ---------------------------------------------------------------------------
// Heartbeat
// ---------------------------------------------------------------------------

/// Sends keep-alive pings and declares the peer dead when nothing comes back.
///
/// The reference plugin pings every five minutes and never checks for a reply,
/// so a silently dead connection can hang a session indefinitely. Here liveness
/// is judged on *any* inbound frame — data, pong, or control — which means a
/// busy session is never mistaken for a dead one, and a truly dead one is
/// detected within `idle_timeout`.
async fn heartbeat_task(state: Arc<ChannelState>, interval: Duration, idle_timeout: Duration) {
    let mut ticker = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            () = state.core.closed() => break,
            _ = ticker.tick() => {
                let idle = state.idle_for();
                if idle > idle_timeout {
                    error!(
                        idle_secs = idle.as_secs(),
                        timeout_secs = idle_timeout.as_secs(),
                        "no traffic from the SSM agent within the idle timeout; \
                         treating the connection as dead"
                    );
                    state.core.close(CloseReason::PeerUnresponsive { idle });
                    break;
                }
                trace!(idle_ms = idle.as_millis(), "sending keep-alive ping");
                if !state.try_write(Message::Ping(Bytes::new())) {
                    // The queue being full means the writer is saturated with
                    // real work, which is itself proof of life. Skip this ping.
                    debug!("writer queue full; skipping keep-alive ping");
                }
            }
        }
    }
    debug!("heartbeat task finished");
}

// ---------------------------------------------------------------------------
// Retransmission
// ---------------------------------------------------------------------------

/// Resends the oldest unacknowledged message once its RTO expires.
async fn retransmit_task(state: Arc<ChannelState>) {
    let mut ticker = tokio::time::interval(RETRANSMIT_TICK);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            biased;
            () = state.core.closed() => break,
            _ = ticker.tick() => match state.stream.outgoing.poll_retransmit() {
                RetransmitAction::Idle => {}
                RetransmitAction::Resend { sequence, wire } => {
                    metrics::counter(names::RETRANSMISSIONS, 1);
                    // poll_retransmit already reset the timer, so this send must
                    // actually happen; race it against shutdown so a stalled
                    // socket cannot pin the task open.
                    tokio::select! {
                        biased;
                        () = state.core.closed() => break,
                        result = state.write(Message::Binary(wire)) => {
                            if result.is_err() {
                                debug!(sequence, "writer gone; stopping retransmission");
                                break;
                            }
                        }
                    }
                }
                RetransmitAction::GaveUp { sequence, attempts } => {
                    error!(
                        sequence,
                        attempts,
                        "the SSM agent never acknowledged a message; giving up on the session"
                    );
                    state.core.close(CloseReason::DeliveryFailed { sequence, attempts });
                    break;
                }
            },
        }
    }
    debug!("retransmit task finished");
}

// ---------------------------------------------------------------------------
// Command handling (outbound)
// ---------------------------------------------------------------------------

/// Turns caller-level commands into wire messages.
async fn command_task(mut rx: mpsc::Receiver<Command>, state: Arc<ChannelState>) {
    loop {
        let command = tokio::select! {
            biased;
            () = state.core.closed() => break,
            command = rx.recv() => match command {
                Some(c) => c,
                None => break,
            },
        };

        // Hold outbound data until the agent says it is listening. Anything sent
        // before `start_publication` (or the handshake completing) is discarded
        // by the gateway, which looks to the caller like lost keystrokes.
        let permitted = tokio::select! {
            biased;
            () = state.core.closed() => false,
            () = state.core.wait_sendable() => true,
        };
        if !permitted {
            break;
        }

        let result = match command {
            Command::Data(data) => send_stream_data(&state, data).await,
            Command::Control { payload_type, data } => {
                send_payload(&state, payload_type, data).await
            }
        };

        if let Err(e) = result {
            if state.core.is_closed() {
                debug!(error = %e, "send failed during shutdown");
            } else {
                error!(error = %e, "failed to send on the data channel");
                state
                    .core
                    .close(if matches!(e, Error::Crypto(_) | Error::Config(_)) {
                        CloseReason::Protocol(e.to_string())
                    } else {
                        CloseReason::Transport(e.to_string())
                    });
            }
            break;
        }
    }
    debug!("command task finished");
}

/// Split caller data into protocol-sized chunks and send each one.
async fn send_stream_data(state: &ChannelState, data: Bytes) -> Result<()> {
    if data.is_empty() {
        return Ok(());
    }
    let mut offset = 0;
    while offset < data.len() {
        let end = (offset + state.chunk_size).min(data.len());
        send_payload(state, PayloadType::Output, data.slice(offset..end)).await?;
        offset = end;
    }
    Ok(())
}

/// Encrypt if required, serialize, track for retransmission, and enqueue.
async fn send_payload(
    state: &ChannelState,
    payload_type: PayloadType,
    payload: Bytes,
) -> Result<()> {
    // Only stream output is encrypted; handshake and control payloads carry the
    // key agreement itself and must stay readable to the gateway.
    let payload = match (payload_type, state.core.crypto()) {
        (PayloadType::Output, Some(crypto)) => crypto.encrypt(&payload)?,
        _ => payload,
    };

    // One sender at a time, for the whole allocate/track/write sequence. See
    // `Continuity::sequence` for why splitting this up corrupts the stream.
    let mut sequence = state.stream.sequence.lock().await;

    // Built once: nothing about the message changes while we wait for room, and
    // re-serializing would re-hash the payload on every retry — precisely when
    // the channel is already struggling.
    let wire = ClientMessage::new(
        MessageType::InputStreamData,
        *sequence,
        payload_type,
        payload,
    )
    .serialize();

    // Protocol control traffic has its own count-bounded queue allowance.
    let wire = if payload_type == PayloadType::Output {
        state.stream.budget.track(wire)?
    } else {
        wire
    };
    // Wait for buffer room rather than dropping: an unacknowledged backlog means
    // the agent is behind, and discarding a message would stall its in-order
    // stream permanently.
    loop {
        // Enqueue for the acknowledgement wakeup *before* testing for room, so
        // the acknowledgement that makes room cannot land in the gap and leave
        // this task parked until some later one happens to arrive.
        let acked = state.core.ack_notified();

        if state.stream.outgoing.track(wire.clone(), *sequence) {
            *sequence += 1;
            break;
        }

        debug!("outgoing buffer full; waiting for acknowledgements");
        tokio::select! {
            biased;
            () = state.core.closed() => {
                return Err(Error::SessionClosed(
                    "session closed while waiting for acknowledgements".into(),
                ))
            }
            () = acked => {}
        }
    }

    metrics::counter(names::MESSAGES_SENT, 1);
    metrics::counter(names::BYTES_SENT, wire.len() as u64);

    // Still holding the lock: the writer queue is FIFO, so releasing it before
    // the enqueue would let a later message reach the socket ahead of an
    // earlier one and force the agent to reorder what it need not.
    state.write(Message::Binary(wire)).await
}

// ---------------------------------------------------------------------------
// Reader (inbound)
// ---------------------------------------------------------------------------

/// Per-reader state that evolves as the session progresses.
struct ReaderState {
    handshake: HandshakeHandler,
    /// Sequence and reorder state, shared with whatever channel replaces this
    /// one. Only the reader task touches `expected`, but it has to survive the
    /// task — see [`Continuity`].
    stream: Arc<Continuity>,
    handshake_started: Option<Instant>,
    challenge_answered: bool,
}

impl ReaderState {
    fn expected(&self) -> i64 {
        self.stream
            .expected
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn advance_expected(&self) -> i64 {
        self.stream
            .expected
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
            + 1
    }
}

/// Owns the WebSocket stream, decodes messages and routes them.
async fn reader_task(
    mut source: WsSource,
    state: Arc<ChannelState>,
    handshake: HandshakeHandler,
    mut probe: Option<Bytes>,
) {
    let mut reader = ReaderState {
        handshake,
        stream: Arc::clone(&state.stream),
        handshake_started: None,
        challenge_answered: false,
    };

    let reason = loop {
        let frame = tokio::select! {
            biased;
            () = state.core.closed() => return,
            frame = source.next() => frame,
        };

        // Any frame at all proves the peer is alive.
        state.mark_inbound();

        match frame {
            Some(Ok(Message::Binary(data))) => {
                metrics::counter(names::MESSAGES_RECEIVED, 1);
                metrics::counter(names::BYTES_RECEIVED, data.len() as u64);

                let message = match ClientMessage::deserialize(data) {
                    Ok(m) => m,
                    Err(e) => {
                        // A message we cannot parse is a message we cannot
                        // acknowledge, which stalls the agent's in-order stream.
                        // Failing loudly beats hanging.
                        break CloseReason::Protocol(e.to_string());
                    }
                };
                if matches!(
                    message.message_type,
                    MessageType::PausePublication | MessageType::StartPublication
                ) {
                    probe = None;
                }
                if let Err(e) = route(&state, &mut reader, message).await {
                    break CloseReason::Protocol(e.to_string());
                }
            }
            Some(Ok(Message::Text(text))) => {
                if matches!(text.trim(), "pause_publication" | "start_publication") {
                    probe = None;
                }
                if let Some(reason) = handle_text(&state, text.as_str()) {
                    break reason;
                }
            }
            Some(Ok(Message::Close(frame))) => {
                use tungstenite::protocol::frame::coding::CloseCode;
                if let Some(close) = &frame {
                    if close.code != CloseCode::Normal {
                        let code = u16::from(close.code);
                        let message = format!("WebSocket closed with code {code}");
                        break match close.code {
                            CloseCode::Away
                            | CloseCode::Restart
                            | CloseCode::Again
                            | CloseCode::Error => CloseReason::Transport(message),
                            _ => CloseReason::Protocol(message),
                        };
                    }
                }
                info!("gateway closed the WebSocket");
                break CloseReason::AgentClosed {
                    exit_code: state.core.exit_code(),
                    detail: frame.and_then(|f| {
                        let reason = f.reason.trim().to_owned();
                        (!reason.is_empty()).then_some(reason)
                    }),
                };
            }
            Some(Ok(Message::Pong(data))) if probe.as_ref() == Some(&data) => {
                probe = None;
                state.resume_publication();
            }
            // tungstenite answers pings itself; nothing to do beyond the
            // liveness update already recorded above.
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
            Some(Err(_)) => break CloseReason::Transport("WebSocket read failed".into()),
            None => break CloseReason::Transport("WebSocket stream ended".into()),
        }
    };

    state.core.close(reason);
    debug!("reader task finished");
}

/// Handle the plain-text control messages the gateway sends outside the binary
/// framing.
fn handle_text(state: &ChannelState, text: &str) -> Option<CloseReason> {
    match text.trim() {
        "start_publication" => {
            debug!("gateway is ready to receive (text start_publication)");
            state.resume_publication();
            None
        }
        "pause_publication" => {
            debug!("gateway asked us to pause sending (text pause_publication)");
            state.core.set_sendable(false);
            None
        }
        "channel_closed" => Some(CloseReason::AgentClosed {
            exit_code: state.core.exit_code(),
            detail: None,
        }),
        other => {
            debug!(length = other.len(), "ignoring unrecognised text frame");
            None
        }
    }
}

async fn route(
    state: &ChannelState,
    reader: &mut ReaderState,
    message: ClientMessage,
) -> Result<()> {
    match message.message_type {
        MessageType::OutputStreamData => route_stream_data(state, reader, message).await,
        MessageType::Acknowledge => {
            let content = ack::parse_ack(&message)?;
            metrics::counter(names::ACKS_RECEIVED, 1);
            if state.stream.outgoing.acknowledge(content.sequence_number) {
                state.core.notify_ack();
                let rtt = state.stream.outgoing.rtt();
                metrics::histogram(names::RTT_SECONDS, rtt.smoothed.as_secs_f64());
            }
            Ok(())
        }
        MessageType::StartPublication => {
            debug!("gateway is ready to receive");
            state.resume_publication();
            Ok(())
        }
        MessageType::PausePublication => {
            debug!("gateway asked us to pause sending");
            state.core.set_sendable(false);
            Ok(())
        }
        MessageType::ChannelClosed => {
            let detail = channel_closed_detail(&message.payload);
            info!("agent closed the channel");
            state.core.close(CloseReason::AgentClosed {
                exit_code: state.core.exit_code(),
                detail,
            });
            Ok(())
        }
        MessageType::InputStreamData => {
            // We are the client; the agent never sends us input.
            warn!("ignoring unexpected input_stream_data from the agent");
            Ok(())
        }
    }
}

/// Apply the agent's in-order delivery contract.
///
/// * `seq == expected` — process it, acknowledge, then drain anything the gap
///   was blocking.
/// * `seq > expected` — buffer and acknowledge, so the agent stops resending it.
/// * `seq < expected` — already processed. Do **not** acknowledge: a second
///   acknowledgement for a retired sequence number confuses the agent's own
///   buffer accounting.
async fn route_stream_data(
    state: &ChannelState,
    reader: &mut ReaderState,
    message: ClientMessage,
) -> Result<()> {
    use std::cmp::Ordering as Ord;

    match message.sequence_number.cmp(&reader.expected()) {
        Ord::Less => {
            trace!(
                sequence = message.sequence_number,
                expected = reader.expected(),
                "dropping an already-processed message without acknowledging"
            );
            Ok(())
        }
        Ord::Greater => {
            let sequence = message.sequence_number;
            if reader
                .stream
                .incoming
                .insert_charged(&message, &reader.stream.budget)?
            {
                acknowledge(state, &message, false);
                trace!(
                    sequence,
                    expected = reader.expected(),
                    buffered = reader.stream.incoming.len(),
                    "buffered an out-of-order message"
                );
            } else {
                // No room: staying silent makes the agent retransmit once we
                // have caught up, which is exactly what we want.
                warn!(
                    sequence,
                    "reorder buffer full; dropping without acknowledging"
                );
            }
            Ok(())
        }
        Ord::Equal => {
            acknowledge(state, &message, true);
            deliver(state, reader, message).await?;
            let mut next = reader.advance_expected();

            // Drain whatever the gap was holding back.
            while let Some(buffered) = reader.stream.incoming.take(next) {
                deliver(state, reader, buffered).await?;
                next = reader.advance_expected();
            }
            Ok(())
        }
    }
}

fn acknowledge(state: &ChannelState, message: &ClientMessage, sequential: bool) {
    match ack::build_ack(message, sequential) {
        Ok(reply) => {
            if !state.try_write(Message::Binary(reply.serialize())) {
                // The agent retransmits unacknowledged messages, so a dropped
                // acknowledgement costs latency rather than correctness.
                warn!(
                    sequence = message.sequence_number,
                    "writer queue full; dropped an acknowledgement"
                );
            }
        }
        Err(e) => error!(error = %e, "could not build an acknowledgement"),
    }
}

// The agent sends "EXIT_CODE: N" on a type 12 frame when separate streams
// are enabled. Never look for this marker in ordinary process output.
fn parse_exit_code(payload: &[u8]) -> Option<i32> {
    let text = std::str::from_utf8(payload).ok()?.trim();
    text.strip_prefix("EXIT_CODE: ")
        .unwrap_or(text)
        .parse()
        .ok()
}

/// Act on one in-order stream-data message.
async fn deliver(
    state: &ChannelState,
    reader: &mut ReaderState,
    message: ClientMessage,
) -> Result<()> {
    match message.payload_type {
        PayloadType::Output | PayloadType::StdErr | PayloadType::Undefined => {
            if !state.confirmed() {
                if state.intent.require_encryption
                    || state.intent.port
                    || state.intent.ssh
                    || reader.handshake.state() != handshake::HandshakeState::AwaitingRequest
                {
                    return Err(Error::protocol(
                        "unexpected output before required handshake completion",
                    ));
                }
                state.confirm();
            }
            if message.payload.is_empty() {
                return Ok(());
            }
            let payload = decrypt_if_needed(state, &message)?;
            // Avoid retaining the frame header or a larger WebSocket backing buffer.
            state
                .core
                .emit_output(message.payload_type, Bytes::copy_from_slice(&payload));
            Ok(())
        }

        PayloadType::HandshakeRequest => {
            let request: HandshakeRequest = serde_json::from_slice(&message.payload)
                .map_err(|_| Error::protocol("malformed HandshakeRequest"))?;
            state.intent.validate(&request)?;
            reader.handshake_started.get_or_insert_with(Instant::now);

            let Some(response) = reader.handshake.on_request(request).await? else {
                return Ok(()); // duplicate; response already sent
            };
            let failed = reader.handshake.state() == handshake::HandshakeState::Failed;
            let errors = response.errors.join("; ");

            // Send the response even when actions failed: the agent needs it to
            // report a useful reason to the operator before ending the session.
            let payload = handshake::response_payload(&response)?;
            send_payload(state, PayloadType::HandshakeResponse, payload).await?;
            debug!("handshake response sent");

            if failed {
                return Err(Error::Unsupported(errors));
            }
            state
                .core
                .set_agent_version(reader.handshake.agent_version());
            if let Some(crypto) = reader.handshake.crypto() {
                info!("session encryption negotiated (AES-256-GCM)");
                state.core.set_crypto(crypto);
            }
            Ok(())
        }

        PayloadType::HandshakeComplete => {
            let complete: HandshakeComplete = serde_json::from_slice(&message.payload)
                .map_err(|_| Error::protocol("malformed HandshakeComplete"))?;
            let banner = reader.handshake.on_complete(complete)?;
            if let Some(started) = reader.handshake_started.take() {
                metrics::histogram(names::HANDSHAKE_SECONDS, started.elapsed().as_secs_f64());
            }
            if (state.intent.require_encryption && state.core.crypto().is_none())
                || (state.core.crypto().is_some() && !reader.challenge_answered)
            {
                return Err(Error::Crypto("KMS challenge was not confirmed".into()));
            }
            state.core.set_session_banner(banner);
            state.confirm();
            Ok(())
        }

        PayloadType::EncChallengeRequest => {
            let request: EncryptionChallengeRequest = serde_json::from_slice(&message.payload)
                .map_err(|_| Error::protocol("malformed encryption challenge"))?;
            let response = reader.handshake.answer_challenge(&request)?;
            let payload = Bytes::from(serde_json::to_vec(&response)?);
            send_payload(state, PayloadType::EncChallengeResponse, payload).await?;
            reader.challenge_answered = true;
            debug!("answered the agent's encryption challenge");
            Ok(())
        }

        PayloadType::ExitCode => {
            if !state.confirmed()
                && (state.intent.require_encryption || state.core.crypto().is_some())
            {
                return Err(Error::protocol(
                    "exit before protected session confirmation",
                ));
            }
            let payload = decrypt_if_needed(state, &message)?;
            let code =
                parse_exit_code(&payload).ok_or_else(|| Error::protocol("invalid exit status"))?;
            info!(code, "remote process exited");
            state.core.set_exit_code(code)?;
            Ok(())
        }

        PayloadType::Flag => {
            match ControlFlag::from_payload(&message.payload) {
                Some(ControlFlag::TerminateSession) => {
                    info!("agent signalled session termination");
                    state.core.close(CloseReason::AgentClosed {
                        exit_code: state.core.exit_code(),
                        detail: None,
                    });
                }
                Some(flag) => debug!(?flag, "received a control flag"),
                None => debug!("received an unrecognised control flag"),
            }
            Ok(())
        }

        PayloadType::Error => Err(Error::protocol(
            "agent reported an error; check target session logs",
        )),

        other => {
            debug!(payload_type = ?other, "ignoring an unhandled payload type");
            Ok(())
        }
    }
}

/// Extract the human-readable reason from a `channel_closed` payload.
///
/// The agent sends a JSON body whose `Output` field carries the explanation
/// ("Connection refused", a plugin error, an operator termination). Older and
/// non-conforming agents send bare text instead, so fall back to that rather
/// than discarding the only diagnostic the operator will get.
fn channel_closed_detail(payload: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct ChannelClosed {
        #[serde(rename = "Output")]
        output: Option<String>,
    }

    let text = match serde_json::from_slice::<ChannelClosed>(payload) {
        Ok(parsed) => parsed.output.unwrap_or_default(),
        Err(_) => String::from_utf8_lossy(payload).into_owned(),
    };
    let trimmed = truncate(text.trim(), 500);
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn decrypt_if_needed(state: &ChannelState, message: &ClientMessage) -> Result<Bytes> {
    match state.core.crypto() {
        Some(crypto) if message.payload_type.is_encrypted_inbound() => {
            crypto.decrypt(&message.payload)
        }
        Some(_) => Err(Error::protocol(
            "unprotected data type on encrypted channel",
        )),
        None => Ok(message.payload.clone()),
    }
}

fn truncate(text: &str, max: usize) -> &str {
    match text.char_indices().nth(max) {
        Some((idx, _)) => &text[..idx],
        None => text,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "kms")]
    #[tokio::test]
    async fn resumed_protected_channel_stops_at_key_limit() {
        let config = crate::SessionConfig::new("mock");
        let stream = Continuity::fresh(&config);
        let original = SessionCore::new("id".into(), 8, stream.clone());
        original.set_crypto(Arc::new(crate::crypto::SessionCrypto::test_key(8)));
        original.crypto().unwrap().encrypt(b"first").unwrap();
        original.close(CloseReason::Transport("disconnect".into()));
        let core = Arc::new(SessionCore::new("id".into(), 8, stream.clone()));
        // The first successful use plus 99 concurrent operations on both
        // sides of the handoff must share the same eight-use ceiling.
        let successes = std::thread::scope(|scope| {
            let jobs: Vec<_> = (0..99)
                .map(|i| {
                    let key = if i % 2 == 0 {
                        original.crypto()
                    } else {
                        core.crypto()
                    }
                    .unwrap();
                    scope.spawn(move || key.encrypt(b"payload").is_ok())
                })
                .collect();
            jobs.into_iter()
                .map(|job| usize::from(job.join().unwrap()))
                .sum::<usize>()
        });
        assert_eq!(successes, 7);
        let (writer_tx, mut frames) = mpsc::channel(1);
        let state = Arc::new(ChannelState {
            intent: Intent::new(&config),
            core: core.clone(),
            writer_tx,
            stream,
            last_inbound: Mutexed::new(Instant::now()),
            chunk_size: 128,
        });
        state.confirm();
        let undefined = ClientMessage::new(
            MessageType::OutputStreamData,
            0,
            PayloadType::Undefined,
            Bytes::from_static(b"unprotected"),
        );
        assert!(decrypt_if_needed(&state, &undefined).is_err());
        let (tx, rx) = mpsc::channel(1);
        tx.send(Command::Data(Bytes::from_static(b"second")))
            .await
            .unwrap();
        drop(tx);
        command_task(rx, state).await;
        assert!(core
            .close_reason()
            .unwrap()
            .to_string()
            .contains("key exhausted"));
        assert!(frames.recv().await.is_none());
    }

    #[test]
    fn typed_exit_status_requires_a_complete_number() {
        assert_eq!(super::parse_exit_code(b"EXIT_CODE: 0"), Some(0));
        assert_eq!(super::parse_exit_code(b"EXIT_CODE: 23"), Some(23));
        assert_eq!(super::parse_exit_code(b"-1"), Some(-1));
        for invalid in [
            b"EXIT_CODE: ".as_slice(),
            b"EXIT_CODE: 0 error",
            b"4294967296",
            b"\xff",
        ] {
            assert_eq!(super::parse_exit_code(invalid), None);
        }
    }

    #[test]
    fn aws_endpoints_are_accepted() {
        for url in [
            "wss://ssmmessages.us-east-1.amazonaws.com/v1/data-channel/abc",
            "wss://ssmmessages.eu-central-1.amazonaws.com/v1/data-channel/abc?role=publish",
            "wss://ssmmessages-fips.us-gov-west-1.amazonaws.com/v1/data-channel/abc",
            "wss://ssmmessages.cn-north-1.amazonaws.com.cn/v1/data-channel/abc",
        ] {
            EndpointPolicy::AwsOnly
                .validate(url)
                .unwrap_or_else(|e| panic!("{url} should be accepted: {e}"));
        }
    }

    /// PrivateLink hostnames put the service name in a middle label. Rejecting
    /// them breaks every VPC-endpoint deployment without private DNS.
    #[test]
    fn vpc_endpoint_hostnames_are_accepted() {
        EndpointPolicy::AwsOnly
            .validate("wss://vpce-0abc1def.ssmmessages.eu-central-1.vpce.amazonaws.com/v1/x")
            .expect("VPC endpoint hostnames must work");
    }

    #[test]
    fn non_ssm_and_lookalike_hosts_are_rejected() {
        for url in [
            "wss://evil.com/v1/data-channel/abc",
            "wss://ssmmessages.attacker.com/steal",
            "wss://s3.us-east-1.amazonaws.com/bucket",
            "wss://amazonaws.com.evil.com/fake",
            // A prefix match would let this through; a whole-label match does not.
            "wss://evil-ssmmessages.us-east-1.amazonaws.com/v1/x",
        ] {
            assert!(
                EndpointPolicy::AwsOnly.validate(url).is_err(),
                "{url} must be rejected"
            );
        }
    }

    #[test]
    fn plaintext_websocket_is_rejected_under_the_default_policy() {
        let err = EndpointPolicy::AwsOnly
            .validate("ws://ssmmessages.us-east-1.amazonaws.com/v1/x")
            .unwrap_err();
        assert!(err.to_string().contains("wss://"), "{err}");
    }

    #[test]
    fn allow_any_accepts_local_mocks_but_still_requires_websocket_scheme() {
        assert!(EndpointPolicy::AllowAny
            .validate("ws://127.0.0.1:9001/x")
            .is_ok());
        assert!(EndpointPolicy::AllowAny
            .validate("wss://localhost/x")
            .is_ok());
        assert!(EndpointPolicy::AllowAny
            .validate("http://127.0.0.1/x")
            .is_err());
    }

    #[test]
    fn rejects_ambiguous_origins_without_echoing_credentials() {
        for url in [
            "wss://ssmmessages.us-east-1.s3.amazonaws.com/?X-Amz-Signature=SECRET",
            "wss://ssmmessages-other.us-east-1.amazonaws.com/?tokenValue=SECRET",
            "wss://SECRET@ssmmessages.us-east-1.amazonaws.com",
            "wss://ssmmessages.us-east-1.amazonaws.com:8080/#SECRET",
        ] {
            let err = EndpointPolicy::AwsOnly.validate(url).unwrap_err();
            assert!(!format!("{err:?}").contains("SECRET"));
        }
    }

    /// The token must never reach the URL: it would land in proxy logs and in
    /// any tracing that records the connection target.
    #[test]
    fn open_message_carries_the_token_not_the_url() {
        let open = OpenDataChannelInput {
            message_schema_version: MESSAGE_SCHEMA_VERSION,
            request_id: "req-1".into(),
            token_value: "SECRET-TOKEN",
            client_id: "session-1",
            client_version: handshake::CLIENT_PROTOCOL_VERSION,
        };
        let json = serde_json::to_string(&open).unwrap();
        assert!(json.contains("\"TokenValue\":\"SECRET-TOKEN\""), "{json}");
        assert!(json.contains("\"MessageSchemaVersion\":\"1.0\""), "{json}");
        assert!(json.contains("\"ClientId\":\"session-1\""), "{json}");
    }

    #[test]
    fn truncate_respects_char_boundaries() {
        assert_eq!(truncate("hello", 3), "hel");
        assert_eq!(truncate("hello", 99), "hello");
        // Multi-byte input must not panic or split a code point.
        assert_eq!(truncate("äöü", 2), "äö");
    }
}
