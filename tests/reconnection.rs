//! Reconnection, driven through a real `SessionManager`.
//!
//! The supervisor builds every session with `SessionManager::start_session`, so
//! these point a real manager at a fake SSM endpoint rather than injecting a
//! test-only session factory. That keeps the code under test the code that
//! actually runs — the `StartSession` round trip included — and it is what makes
//! "the new session has a different id" observable at all.

mod common;

use std::time::Duration;

use aws_ssm_bridge::{
    EndpointPolicy, ReconnectConfig, ReconnectEvent, ReconnectingSession, SessionConfig,
    SessionManager,
};
use common::ssm_api::{MockSsmApi, Resumable};
use common::{Behaviour, MockGateway};
use futures_util::StreamExt;

/// A manager whose `StartSession` reaches `api` instead of AWS.
fn manager_for(api: &MockSsmApi) -> SessionManager {
    let config = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("eu-central-1"))
        .credentials_provider(
            aws_credential_types::provider::SharedCredentialsProvider::new(
                aws_credential_types::Credentials::new("AKIDEXAMPLE", "secret", None, None, "test"),
            ),
        )
        .endpoint_url(api.endpoint_url())
        .build();
    SessionManager::from_conf(&config)
}

/// Retry fast: the backoff is what is being driven, not what is being measured.
fn reconnect_config() -> ReconnectConfig {
    ReconnectConfig {
        max_attempts: 5,
        allow_replacement: true,
        recovery_timeout: Duration::from_secs(5),
        initial_delay: Duration::from_millis(10),
        max_delay: Duration::from_millis(50),
        session: SessionConfig {
            endpoint_policy: EndpointPolicy::AllowAny,
            ready_timeout: Duration::from_secs(5),
            heartbeat_interval: Duration::from_millis(200),
            idle_timeout: Duration::from_millis(700),
            ..SessionConfig::new("i-0123456789abcdef0")
        },
    }
}

/// Wait for an event matching `want`, or fail rather than hang.
async fn wait_for_event(
    events: &mut tokio::sync::broadcast::Receiver<ReconnectEvent>,
    what: &str,
    want: impl Fn(&ReconnectEvent) -> bool,
) -> ReconnectEvent {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        assert!(!remaining.is_zero(), "timed out waiting for {what}");
        match tokio::time::timeout(remaining, events.recv()).await {
            Ok(Ok(event)) if want(&event) => return event,
            Ok(Ok(_)) => continue,
            Ok(Err(e)) => panic!("event stream ended while waiting for {what}: {e}"),
            Err(_) => panic!("timed out waiting for {what}"),
        }
    }
}

/// A session that **cannot be resumed** is replaced, and the handle survives it.
///
/// The supervisor tries `ResumeSession` first, so reaching the replacement path
/// at all means telling the service the session has timed out. Every part of the
/// promise is checked here — the durable output stream, the generation counter,
/// the *new* session id, the event — because each is separately easy to get
/// wrong.
#[tokio::test]
async fn a_dead_session_is_rebuilt_and_the_handle_survives() {
    // The first data channel completes its handshake and then goes silent, so
    // there is a whole idle timeout in which to subscribe before anything
    // happens. `DropConnection` would kill the channel before this test could
    // attach a receiver, and `events()` is a broadcast — it never replays.
    // The transport path is covered by the same-session resume test.
    let gateway = MockGateway::scripted(vec![Behaviour::GoSilent, Behaviour::Echo]).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::TimedOut).await;

    let session = ReconnectingSession::connect_with(
        "i-0123456789abcdef0",
        reconnect_config(),
        manager_for(&api),
    )
    .await
    .expect("the initial connect must succeed");

    // Subscribed while the first channel is still nominally alive: this stream
    // must span the gap, and these events must all be seen.
    let mut output = session.output();
    let mut events = session.events();

    let disconnected = wait_for_event(&mut events, "Disconnected", |e| {
        matches!(e, ReconnectEvent::Disconnected { .. })
    })
    .await;
    let ReconnectEvent::Disconnected { reason } = &disconnected else {
        unreachable!("filtered above")
    };
    assert!(
        reason.is_recoverable(),
        "a silent peer must be classed as recoverable: {reason}"
    );

    let reconnected = wait_for_event(&mut events, "Reconnected", |e| {
        matches!(e, ReconnectEvent::Reconnected { .. })
    })
    .await;
    let ReconnectEvent::Reconnected { session_id, .. } = &reconnected else {
        unreachable!("filtered above")
    };

    // The supervisor replaced the session rather than revived it.
    assert_eq!(
        session.generation(),
        2,
        "the session must have been replaced"
    );
    let current = session
        .current()
        .await
        .expect("a session must be connected");
    assert_eq!(
        &current.id(),
        session_id,
        "the event must name the new session"
    );
    assert_eq!(
        current.id(),
        "mock-session-2",
        "the replacement must be a different session, not the old one"
    );

    // The durable stream did not end, and carries the *new* session's output.
    session.send(&b"after-reconnect"[..]).await.expect("send");
    let chunk = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("the durable output stream must not stall")
        .expect("the durable output stream must not end at a reconnect");
    assert_eq!(&chunk[..], b"after-reconnect");

    let status = session.status();
    assert!(status.delivery_gap && status.output_seen);
    assert_ne!(status.original_id, status.session_id);
    // Two data channels, two StartSession calls.
    assert_eq!(gateway.observed().await.connections, 2);
    assert_eq!(api.calls().await.started.len(), 2);

    session.terminate().await.expect("terminate");
}

/// A close a reconnect could not fix is not retried.
///
/// The agent hanging up is a decision, not a fault. Retrying it would reopen a
/// session the other end just refused, so the supervisor gives up immediately —
/// **without spending an attempt** — and the durable stream ends.
#[tokio::test]
async fn a_non_recoverable_close_gives_up_without_an_attempt() {
    // Closes after a pause, so this test subscribes before the close rather than
    // racing it. With an immediate close the event is simply unobservable — see
    // the note on `Behaviour::CloseAfterPause`.
    let gateway = MockGateway::scripted(vec![Behaviour::CloseAfterPause]).await;
    let api = MockSsmApi::start(gateway.url()).await;

    let session = ReconnectingSession::connect_with(
        "i-0123456789abcdef0",
        reconnect_config(),
        manager_for(&api),
    )
    .await
    .expect("the initial connect must succeed");

    let mut output = session.output();
    let mut events = session.events();

    let gave_up = wait_for_event(&mut events, "GaveUp", |e| {
        matches!(e, ReconnectEvent::GaveUp { .. })
    })
    .await;
    let ReconnectEvent::GaveUp { attempts, reason } = &gave_up else {
        unreachable!("filtered above")
    };
    assert_eq!(
        *attempts, 0,
        "an unrecoverable close must not consume an attempt"
    );
    assert!(
        reason.contains("agent closed"),
        "the reason must say what happened: {reason}"
    );

    // No second session was ever started.
    assert_eq!(session.generation(), 1, "nothing may replace the session");
    assert_eq!(api.calls().await.started.len(), 1);

    // The durable stream ends once the supervisor stops, rather than hanging.
    let ended = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("the output stream must end rather than hang");
    assert!(
        ended.is_none(),
        "the stream must end when the supervisor does"
    );
}

/// A submitted command must never be resubmitted into another process.
#[tokio::test]
async fn expiry_is_terminal_by_default() {
    assert!(!ReconnectConfig::default().allow_replacement);
    let gateway = MockGateway::scripted(vec![Behaviour::EchoThenDrop, Behaviour::Echo]).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::TimedOut).await;
    let mut config = reconnect_config();
    config.allow_replacement = false;
    let session = ReconnectingSession::connect_with("i-test", config, manager_for(&api))
        .await
        .unwrap();
    let mut events = session.events();
    session.send(&b"once"[..]).await.unwrap();
    wait_for_event(&mut events, "stop", |e| {
        matches!(e, ReconnectEvent::GaveUp { .. })
    })
    .await;
    let status = session.status();
    assert_eq!(status.generation, 1);
    assert!(matches!(
        status.last_event,
        Some(ReconnectEvent::GaveUp { attempts: 1, .. })
    ));
    assert_eq!(api.calls().await.started.len(), 1);
    assert!(session.send(&b"after"[..]).await.is_err());
    session.terminate().await.unwrap();
}

/// Terminating releases the AWS-side session rather than leaving it to expire.
#[tokio::test]
async fn terminate_releases_the_session_through_the_api() {
    let gateway = MockGateway::scripted(vec![Behaviour::Echo]).await;
    let api = MockSsmApi::start(gateway.url()).await;

    let session = ReconnectingSession::connect_with(
        "i-0123456789abcdef0",
        reconnect_config(),
        manager_for(&api),
    )
    .await
    .expect("the initial connect must succeed");

    session.terminate().await.expect("terminate");

    let calls = api.calls().await;
    assert_eq!(
        calls.terminated,
        vec!["mock-session-1".to_owned()],
        "terminate must call ssm:TerminateSession for the live session"
    );
}

// ---------------------------------------------------------------------------
// Resuming, rather than replacing
// ---------------------------------------------------------------------------

/// A disconnected session is **resumed**, and the byte stream carries on.
///
/// This is the property the whole design turns on. The agent keeps counting
/// where it left off — neither side of the reference resets its sequence
/// counters on reconnect — so a resumed channel that restarted at zero would
/// have its input discarded as already-seen and its output parked in a reorder
/// buffer, in silence. The assertions below are chosen so that either failure
/// shows up: the echo after the resume can only arrive if the *inbound* counter
/// continued, and the recorded sequence numbers can only be contiguous if the
/// *outbound* one did.
#[tokio::test]
async fn a_disconnected_session_is_resumed_and_the_stream_continues() {
    verify_resume(Behaviour::ResumeEcho).await;
}

#[tokio::test]
async fn idle_resume_without_publication_accepts_input_after_probe() {
    verify_resume(Behaviour::IdleResume).await;
}

async fn verify_resume(behaviour: Behaviour) {
    let gateway = MockGateway::scripted(vec![Behaviour::EchoThenDrop, behaviour]).await;
    let api = MockSsmApi::start(gateway.url()).await;

    let session = ReconnectingSession::connect_with(
        "i-0123456789abcdef0",
        reconnect_config(),
        manager_for(&api),
    )
    .await
    .expect("the initial connect must succeed");

    let mut output = session.output();
    let mut events = session.events();

    let stale = session.current().await.unwrap();
    // Gets echoed, and then the gateway drops the channel.
    session.send(&b"before"[..]).await.expect("send");
    let first = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("the first echo must arrive")
        .expect("the stream must not end");
    assert_eq!(&first[..], b"before");

    let resumed = wait_for_event(&mut events, "Resumed", |e| {
        matches!(e, ReconnectEvent::Resumed { .. })
    })
    .await;
    let ReconnectEvent::Resumed { session_id, .. } = &resumed else {
        unreachable!("filtered above")
    };

    // The same session, not a replacement: that is the whole point.
    assert_eq!(
        session_id, "mock-session-1",
        "a resume keeps the session it had"
    );
    assert_eq!(
        api.calls().await.resumed,
        vec!["mock-session-1".to_owned()],
        "ResumeSession must have been called for the disconnected session"
    );
    assert_eq!(
        api.calls().await.started.len(),
        1,
        "a resume must not start a second session"
    );

    stale.terminate().await.unwrap();
    assert!(api.calls().await.terminated.is_empty());
    // Only deliverable if the inbound counter carried over: the gateway numbers
    // this echo from where the dead channel stopped, not from zero.
    session
        .send(&b"after"[..])
        .await
        .expect("send after resume");
    let second = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("the echo after a resume must arrive — a reset counter parks it forever")
        .expect("the durable stream must not end");
    assert_eq!(&second[..], b"after");

    let status = session.status();
    assert!(status.output_seen && !status.delivery_gap);
    assert_eq!(status.generation, 2);
    assert_eq!(status.session_id, status.original_id);
    // And the outbound counter carried over: contiguous from zero across both
    // channels, with no restart in the middle.
    let sequences = gateway.observed().await.sequences;
    let expected: Vec<i64> = (0..sequences.len() as i64).collect();
    assert_eq!(
        sequences, expected,
        "client sequence numbers must continue across the resume, not restart"
    );

    session.terminate().await.expect("terminate");
}

/// A session that has **timed out** cannot be resumed, so a new one is started.
///
/// The service reports this by answering `ResumeSession` with no token. The
/// reference plugin prints "Session … timed out." and exits; a library falls
/// back, and the caller sees a `Reconnected` with a *different* id rather than a
/// `Resumed` with the same one.
#[tokio::test]
async fn a_timed_out_session_falls_back_to_a_new_one() {
    let gateway = MockGateway::scripted(vec![Behaviour::EchoThenDrop, Behaviour::Echo]).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::TimedOut).await;

    let session = ReconnectingSession::connect_with(
        "i-0123456789abcdef0",
        reconnect_config(),
        manager_for(&api),
    )
    .await
    .expect("the initial connect must succeed");

    let mut events = session.events();
    session.send(&b"before"[..]).await.expect("send");

    let reconnected = wait_for_event(&mut events, "Reconnected", |e| {
        matches!(e, ReconnectEvent::Reconnected { .. })
    })
    .await;
    let ReconnectEvent::Reconnected { session_id, .. } = &reconnected else {
        unreachable!("filtered above")
    };
    assert_eq!(
        session_id, "mock-session-2",
        "a timed-out session must be replaced, not resumed"
    );

    let calls = api.calls().await;
    assert_eq!(
        calls.resumed,
        vec!["mock-session-1".to_owned()],
        "resume is tried first"
    );
    assert_eq!(calls.started.len(), 2, "and then a new session is started");

    session.terminate().await.expect("terminate");
}

#[tokio::test]
async fn forwarding_recovery_keeps_address_but_drops_old_sockets() {
    use aws_ssm_bridge::{
        documents::PortForwardingSession, port_forward::ForwardState, DocumentSpec,
        PortForwardConfig, PortForwarder, ShutdownSignal,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    let gateway = MockGateway::scripted(vec![
        Behaviour::SmuxDrop,
        Behaviour::SmuxDrop,
        Behaviour::SmuxEcho,
    ])
    .await;
    let api = MockSsmApi::start(gateway.url()).await;
    let manager = manager_for(&api);
    let mut config = reconnect_config();
    config.session.document = Some(DocumentSpec::new(&PortForwardingSession::new(5432)));
    let route = PortForwarder::bind(PortForwardConfig::default())
        .await
        .unwrap();
    let addr = route.local_addr();
    let mut state = route.subscribe();
    let shutdown = ShutdownSignal::new();
    let stop = shutdown.clone();
    let task =
        tokio::spawn(async move { route.forward_reconnecting(&manager, config, stop).await });
    tokio::time::timeout(Duration::from_secs(8), async {
        state
            .wait_for(|s| s.state == ForwardState::Accepting)
            .await
            .unwrap();
        let delayed = state.clone();
        let first = *delayed.borrow();
        assert_eq!((first.local_addr, first.generation), (addr, 1));
        let mut old = Vec::new();
        for _ in 0..8 {
            old.push(TcpStream::connect(addr).await.unwrap());
        }
        old[0].write_all(b"old").await.unwrap();
        let mut buf = [0; 3];
        for mut client in old {
            assert!(matches!(client.read(&mut buf).await, Ok(0) | Err(_)));
        }
        state
            .wait_for(|s| s.state == ForwardState::Accepting)
            .await
            .unwrap();
        let mut second = TcpStream::connect(addr).await.unwrap();
        second.write_all(b"second").await.unwrap();
        assert!(matches!(second.read(&mut buf).await, Ok(0) | Err(_)));
        state.wait_for(|s| s.generation == 3).await.unwrap();
        let latest = *delayed.borrow();
        assert_eq!(latest.generation, first.generation + 2);
        assert_eq!(
            (latest.local_addr, latest.state),
            (addr, ForwardState::Accepting)
        );
        let mut new = Vec::new();
        for i in 0..8u8 {
            let mut socket = TcpStream::connect(addr).await.unwrap();
            socket.write_all(&[b'n', i, b'\n']).await.unwrap();
            new.push(socket);
        }
        for (i, mut socket) in (0..8u8).zip(new) {
            socket.read_exact(&mut buf).await.unwrap();
            assert_eq!(buf, [b'n', i, b'\n']);
        }
        shutdown.shutdown();
        task.await.unwrap().unwrap();
        assert_eq!(state.borrow().state, ForwardState::Stopped);
        TcpListener::bind(addr).await.unwrap();
        let calls = api.calls().await;
        assert_eq!(calls.started.len(), 3);
        assert!(calls.resumed.is_empty());
        assert_eq!(calls.terminated, calls.started);
    })
    .await
    .expect("route failed to recover or shut down");
}

#[tokio::test]
async fn zero_recovery_budget_stops_during_backoff() {
    let gateway = MockGateway::scripted(vec![Behaviour::EchoThenDrop]).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let mut config = reconnect_config();
    config.recovery_timeout = Duration::ZERO;
    config.initial_delay = Duration::from_secs(5);
    config.max_delay = config.initial_delay;
    let session = ReconnectingSession::connect_with("i-test", config, manager_for(&api))
        .await
        .unwrap();
    let mut events = session.events();
    session.send(&b"once"[..]).await.unwrap();
    wait_for_event(&mut events, "stop", |e| {
        matches!(e, ReconnectEvent::GaveUp { .. })
    })
    .await;
    session.terminate().await.unwrap();
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert!(calls.resumed.is_empty());
}

#[tokio::test]
async fn denied_resume_never_spawns_a_new_process() {
    let gateway = MockGateway::scripted(vec![Behaviour::EchoThenDrop]).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::Denied).await;
    let session =
        ReconnectingSession::connect_with("i-test", reconnect_config(), manager_for(&api))
            .await
            .unwrap();
    let mut events = session.events();
    session.send(&b"once"[..]).await.unwrap();
    let stopped = wait_for_event(&mut events, "stop", |e| {
        matches!(e, ReconnectEvent::GaveUp { .. })
    })
    .await;
    assert!(matches!(
        stopped,
        ReconnectEvent::GaveUp { attempts: 1, .. }
    ));
    session.terminate().await.unwrap();
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.resumed, calls.started);
    assert_eq!(calls.terminated, calls.started);
}

#[tokio::test]
async fn recovery_rejects_queued_work_and_can_stop_before_ready() {
    use aws_ssm_bridge::{
        documents::PortForwardingSession, port_forward::ForwardState, DocumentSpec,
        PortForwardConfig, PortForwarder, ShutdownSignal,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    let gateway =
        MockGateway::scripted(vec![Behaviour::SmuxDrop, Behaviour::WaitForDisconnect]).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let manager = manager_for(&api);
    let mut config = reconnect_config();
    config.session.document = Some(DocumentSpec::new(&PortForwardingSession::new(5432)));
    config.session.idle_timeout = Duration::from_secs(10);
    let route = PortForwarder::bind(PortForwardConfig::default())
        .await
        .unwrap();
    let addr = route.local_addr();
    let mut state = route.subscribe();
    let shutdown = ShutdownSignal::new();
    let stop = shutdown.clone();
    let task =
        tokio::spawn(async move { route.forward_reconnecting(&manager, config, stop).await });
    tokio::time::timeout(Duration::from_secs(4), async {
        state
            .wait_for(|s| s.state == ForwardState::Accepting)
            .await
            .unwrap();
        let mut old = TcpStream::connect(addr).await.unwrap();
        old.write_all(b"old").await.unwrap();
        state
            .wait_for(|s| s.state == ForwardState::Recovering)
            .await
            .unwrap();
        while gateway.observed().await.connections < 2 {
            tokio::task::yield_now().await;
        }
        let mut refused = TcpStream::connect(addr).await.unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(1), refused.read_u8())
            .await
            .unwrap();
        assert!(closed.is_err());
        shutdown.shutdown();
        task.await.unwrap().unwrap();
        assert_eq!(state.borrow().state, ForwardState::Stopped);
        TcpListener::bind(addr).await.unwrap();
        let calls = api.calls().await;
        assert_eq!(calls.started.len(), 2);
        assert_eq!(calls.terminated, calls.started);
    })
    .await
    .expect("route failed to refuse a socket or release sessions");
}

#[tokio::test]
async fn refused_resume_destination_is_never_contacted() {
    let gateway = MockGateway::scripted(vec![Behaviour::EchoThenDrop]).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::RefusedUrl).await;
    let session =
        ReconnectingSession::connect_with("i-test", reconnect_config(), manager_for(&api))
            .await
            .unwrap();
    let mut events = session.events();
    session.send(&b"once"[..]).await.unwrap();
    let stopped = wait_for_event(&mut events, "stop", |e| {
        matches!(e, ReconnectEvent::GaveUp { .. })
    })
    .await;
    assert!(matches!(
        stopped,
        ReconnectEvent::GaveUp { attempts: 1, .. }
    ));
    assert!(!format!("{stopped:?}").contains("SECRET"));
    assert_eq!(gateway.observed().await.connections, 1);
    session.terminate().await.unwrap();
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.resumed, calls.started);
    assert_eq!(calls.terminated, calls.started);
}

#[tokio::test]
async fn denied_replacement_stops_forwarding() {
    use aws_ssm_bridge::{
        documents::PortForwardingSession, port_forward::ForwardState, DocumentSpec,
        PortForwardConfig, PortForwarder, ShutdownSignal,
    };
    use tokio::{
        io::AsyncWriteExt,
        net::{TcpListener, TcpStream},
    };
    let gateway =
        MockGateway::scripted(vec![Behaviour::SmuxDrop, Behaviour::WaitForDisconnect]).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::DenyReplacement).await;
    let manager = manager_for(&api);
    let mut config = reconnect_config();
    config.session.document = Some(DocumentSpec::new(&PortForwardingSession::new(5432)));
    config.session.idle_timeout = Duration::from_secs(10);
    let route = PortForwarder::bind(PortForwardConfig::default())
        .await
        .unwrap();
    let addr = route.local_addr();
    let mut state = route.subscribe();
    let shutdown = ShutdownSignal::new();
    let stop = shutdown.clone();
    let task =
        tokio::spawn(async move { route.forward_reconnecting(&manager, config, stop).await });
    tokio::time::timeout(Duration::from_secs(4), async {
        state
            .wait_for(|s| s.state == ForwardState::Accepting)
            .await
            .unwrap();
        let mut old = TcpStream::connect(addr).await.unwrap();
        old.write_all(b"old").await.unwrap();

        let error = task.await.unwrap().unwrap_err().to_string();
        assert!(
            error.contains("StartSession") && error.contains("check IAM"),
            "{error}"
        );
        assert!(!error.contains("CANARY"));
        assert_eq!(state.borrow().state, ForwardState::Stopped);
        TcpListener::bind(addr).await.unwrap();
        let calls = api.calls().await;
        assert_eq!(calls.started.len(), 1);
        assert_eq!(calls.terminated, calls.started);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn first_recovery_reader_gets_early_banner_exactly_once() {
    let gateway = MockGateway::start(Behaviour::LegacyNoHandshake).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let session =
        ReconnectingSession::connect_with("i-test", reconnect_config(), manager_for(&api))
            .await
            .unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !session.status().output_seen {
            tokio::task::yield_now().await;
        }
        let mut first = session.output();
        let mut second = session.output();
        assert_eq!(first.recv().await.unwrap(), &b"legacy-shell$ "[..]);
        session.send(&b"next"[..]).await.unwrap();
        assert_eq!(first.recv().await.unwrap(), &b"next"[..]);
        assert_eq!(second.recv().await.unwrap(), &b"next"[..]);
        session.terminate().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stalled_resume_never_publishes_a_ready_generation() {
    verify_unready(Behaviour::WaitForDisconnect).await;
}

#[tokio::test]
async fn paused_resume_does_not_unlock_on_pong() {
    verify_unready(Behaviour::PausedResume).await;
}

async fn verify_unready(behaviour: Behaviour) {
    let gateway = MockGateway::scripted(vec![Behaviour::EchoThenDrop, behaviour]).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let mut config = reconnect_config();
    config.recovery_timeout = Duration::from_millis(400);
    let session = ReconnectingSession::connect_with("i-test", config, manager_for(&api))
        .await
        .unwrap();
    let mut events = session.events();
    session.send(&b"once"[..]).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match events.recv().await.unwrap() {
                ReconnectEvent::Resumed { .. } | ReconnectEvent::Reconnected { .. } => {
                    panic!("unusable session announced")
                }
                ReconnectEvent::GaveUp { .. } => break,
                _ => {}
            }
        }
        session.terminate().await.unwrap();
        while api.calls().await.terminated.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(session.generation(), 1);
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.started, calls.terminated);
    assert_eq!(calls.started, calls.resumed);
}

#[tokio::test]
async fn stopping_during_first_route_setup_releases_before_rebind() {
    use aws_ssm_bridge::{
        documents::PortForwardingSession, DocumentSpec, ForwardState, PortForwardConfig,
        PortForwarder, ShutdownSignal,
    };
    let gateway = MockGateway::start(Behaviour::WaitForDisconnect).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let manager = manager_for(&api);
    let mut config = reconnect_config();
    config.session.document = Some(DocumentSpec::new(&PortForwardingSession::new(5432)));
    let route = PortForwarder::bind(PortForwardConfig::default())
        .await
        .unwrap();
    let addr = route.local_addr();
    let state = route.subscribe();
    let shutdown = ShutdownSignal::new();
    let stop = shutdown.clone();
    let task =
        tokio::spawn(async move { route.forward_reconnecting(&manager, config, stop).await });
    gateway
        .wait_for(Duration::from_secs(3), "initial open", |o| {
            o.open_message.is_some()
        })
        .await;
    assert_eq!(state.borrow().state, ForwardState::Starting);
    shutdown.shutdown();
    tokio::time::timeout(Duration::from_secs(3), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(state.borrow().state, ForwardState::Stopped);
    let _listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.terminated, calls.started);
}

#[tokio::test]
async fn stopped_listener_releases_late_start_once() {
    use aws_ssm_bridge::{
        documents::PortForwardingSession, DocumentSpec, ForwardState, PortForwarder, ShutdownSignal,
    };
    let api = MockSsmApi::with_resume("ws://127.0.0.1:1".into(), Resumable::LateStart).await;
    let manager = manager_for(&api);
    let mut config = reconnect_config();
    config.session.document = Some(DocumentSpec::new(&PortForwardingSession::new(5432)));
    let route = PortForwarder::bind(Default::default()).await.unwrap();
    let state = route.subscribe();
    let shutdown = ShutdownSignal::new();
    let stop = shutdown.clone();
    let task =
        tokio::spawn(async move { route.forward_reconnecting(&manager, config, stop).await });
    tokio::time::timeout(Duration::from_secs(4), async {
        while api.calls().await.started.is_empty() {
            tokio::task::yield_now().await;
        }
        shutdown.shutdown();
        task.await.unwrap().unwrap();
        let last = *state.borrow();
        assert_eq!((last.state, last.generation), (ForwardState::Stopped, 0));
        let _bound = tokio::net::TcpListener::bind(last.local_addr)
            .await
            .unwrap();
        while api.calls().await.terminated.is_empty() {
            tokio::task::yield_now().await;
        }
        let calls = api.calls().await;
        assert_eq!(calls.started, calls.terminated);
        assert_eq!(*state.borrow(), last);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn denied_retirement_is_terminal_and_visible() {
    use aws_ssm_bridge::{
        documents::PortForwardingSession, DocumentSpec, ForwardState, PortForwarder, ReleaseState,
        ShutdownSignal,
    };
    let gateway = MockGateway::start(Behaviour::SmuxEcho).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::DenyRelease).await;
    let manager = manager_for(&api);
    let mut config = reconnect_config();
    config.session.document = Some(DocumentSpec::new(&PortForwardingSession::new(5432)));
    let route = PortForwarder::bind(Default::default()).await.unwrap();
    let mut state = route.subscribe();
    let shutdown = ShutdownSignal::new();
    let stop = shutdown.clone();
    let task =
        tokio::spawn(async move { route.forward_reconnecting(&manager, config, stop).await });
    tokio::time::timeout(Duration::from_secs(4), async {
        state
            .wait_for(|s| s.state == ForwardState::Accepting)
            .await
            .unwrap();
        shutdown.shutdown();
        let err = task.await.unwrap().unwrap_err().failure();
        assert_eq!((err.operation, err.class), ("terminate", "permission"));
        shutdown.shutdown();
        let last = *state.borrow();
        assert_eq!(
            (last.state, last.release),
            (ForwardState::Stopped, ReleaseState::Failed)
        );
        let _bound = tokio::net::TcpListener::bind(last.local_addr)
            .await
            .unwrap();
        let calls = api.calls().await;
        assert_eq!(calls.started, calls.terminated);
    })
    .await
    .unwrap();
}
