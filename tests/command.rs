//! Commands that exit before the caller can wait must retain their output.
mod common;
use aws_ssm_bridge::{
    CommandOptions, CommandOutcome, EndpointPolicy, SessionConfig, SessionManager,
};
use common::{ssm_api::MockSsmApi, Behaviour, MockGateway};
use std::time::Duration;
fn sdk_config(api: &MockSsmApi) -> aws_config::SdkConfig {
    aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("eu-central-1"))
        .credentials_provider(
            aws_credential_types::provider::SharedCredentialsProvider::new(
                aws_credential_types::Credentials::new("AKIDEXAMPLE", "secret", None, None, "test"),
            ),
        )
        .endpoint_url(api.endpoint_url())
        .build()
}
fn manager_for(api: &MockSsmApi) -> SessionManager {
    SessionManager::from_conf(&sdk_config(api))
}

fn config() -> SessionConfig {
    SessionConfig {
        endpoint_policy: EndpointPolicy::AllowAny,
        ..SessionConfig::new("mock")
    }
}

#[tokio::test]
async fn immediate_commands_are_unambiguous() {
    use CommandOutcome::{Exited, TimedOut, Truncated, UnknownExit};
    for (bytes, code, hold, outcome, success) in [
        (&b""[..], Some(0), false, Exited, true),
        (b"\xff", Some(7), false, Exited, false),
        (b"abc", None, false, UnknownExit, false),
        (b"ab", Some(0), false, Exited, true),
        (b"abc", Some(0), false, Exited, true),
        (b"abcd", Some(0), false, Truncated, false),
        (b"abc", None, true, TimedOut, false),
    ] {
        let gateway = MockGateway::start(Behaviour::Command(bytes, code, hold)).await;
        let api = MockSsmApi::start(gateway.url()).await;
        let result = manager_for(&api)
            .run_command_with(
                config(),
                "test",
                CommandOptions {
                    timeout: Duration::from_secs(2),
                    max_bytes: 3,
                    ..CommandOptions::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(result.output.as_ref(), &bytes[..bytes.len().min(3)]);
        assert_eq!(result.outcome, outcome);
        assert_eq!(result.success(), success);
        if outcome == Exited {
            assert_eq!(result.exit_code, code);
        }
        assert_eq!(api.calls().await.terminated.len(), 1);
    }
}

#[tokio::test]
async fn only_typed_status_can_complete_a_command() {
    let gateway = MockGateway::start(Behaviour::Command(b"EXIT_CODE: 0", None, false)).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let manager = manager_for(&api);
    let mut options = CommandOptions {
        document_name: Some(" ".into()),
        ..Default::default()
    };
    assert!(matches!(
        manager
            .run_command_with(config(), "test", options.clone())
            .await,
        Err(aws_ssm_bridge::Error::Config(_))
    ));
    assert!(api.calls().await.terminated.is_empty());
    options.document_name = Some("Team-Command".into());
    let result = manager
        .run_command_with(config(), "test", options)
        .await
        .unwrap();
    assert_eq!(result.output.as_ref(), b"EXIT_CODE: 0");
    assert_eq!(result.outcome, CommandOutcome::UnknownExit);
    assert!(!result.success());
}

#[tokio::test]
async fn cancellation_attempts_release() {
    let gateway = MockGateway::start(Behaviour::Command(b"ready", None, true)).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let manager = manager_for(&api);
    let task = tokio::spawn(async move {
        manager
            .run_command_with(config(), "test", CommandOptions::default())
            .await
    });
    gateway
        .wait_for(Duration::from_secs(3), "command opened", |o| {
            o.open_message.is_some()
        })
        .await;
    task.abort();
    let _ = task.await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while api.calls().await.terminated.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn required_protection_rejects_plain_output() {
    let gateway = MockGateway::start(Behaviour::LegacyNoHandshake).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let manager = manager_for(&api);
    let mut cfg = config();
    cfg.require_encryption = true;
    assert!(manager.start_ready(cfg).await.is_err());
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), usize::from(cfg!(feature = "kms")));
    assert_eq!(calls.started, calls.terminated);
}

#[tokio::test]
async fn refused_destination_is_redacted_and_released() {
    let api = MockSsmApi::start("ws://127.0.0.1:1/?secret=CANARY".into()).await;
    let err = manager_for(&api)
        .start_ready(SessionConfig::new("mock"))
        .await
        .unwrap_err();
    assert!(!format!("{err:?} {err}").contains("CANARY"));
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.started, calls.terminated);
}

#[tokio::test]
async fn stalled_upgrade_uses_opening_deadline_and_releases_session() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = MockSsmApi::start(format!("ws://{}", listener.local_addr().unwrap())).await;
    let mut cfg = config();
    cfg.ready_timeout = Duration::from_millis(500);
    let result = tokio::time::timeout(Duration::from_secs(3), manager_for(&api).start_ready(cfg))
        .await
        .unwrap();
    assert!(matches!(result, Err(aws_ssm_bridge::Error::Timeout(_))));
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.started, calls.terminated);
}

/// Local release gate. Run explicitly to avoid adding 1,000 sessions to every build.
#[tokio::test]
#[ignore = "extended loopback command stress"]
async fn one_thousand_immediate_exits() {
    for (bytes, code) in [(&b""[..], 0), (b"hello\n", 7)] {
        let gateway = MockGateway::start(Behaviour::Command(bytes, Some(code), false)).await;
        let api = MockSsmApi::start(gateway.url()).await;
        let manager = manager_for(&api);
        for _ in 0..500 {
            let result = manager
                .run_command_with(config(), "test", CommandOptions::default())
                .await
                .unwrap();
            assert_eq!(result.output.as_ref(), bytes);
            assert_eq!(result.exit_code, Some(code));
            assert_eq!(result.success(), code == 0);
            assert!(result.cleanup_error.is_none());
        }
        assert_eq!(api.calls().await.terminated.len(), 500);
    }
}

#[tokio::test]
async fn cancelled_upgrade_closes_socket_and_releases_known_id() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api = MockSsmApi::start(format!("ws://{}", listener.local_addr().unwrap())).await;
    let manager = manager_for(&api);
    tokio::time::timeout(Duration::from_secs(3), async {
        let opening = tokio::spawn(async move { manager.start_ready(config()).await });
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buf = [0; 4096];
        let mut size = 0;
        while !buf[..size].ends_with(b"\r\n\r\n") {
            let count = socket.read(&mut buf[size..]).await.unwrap();
            assert!(count > 0);
            size += count;
        }
        let request = std::str::from_utf8(&buf[..size]).unwrap();
        let key = request.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("Sec-WebSocket-Key").then_some(value.trim())
        }).unwrap();
        let accept = tokio_tungstenite::tungstenite::handshake::derive_accept_key(key.as_bytes());
        opening.abort();
        assert!(opening.await.unwrap_err().is_cancelled());
        // A delayed successful upgrade cannot revive the cancelled client.
        let response = format!("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n");
        let _ = socket.write_all(response.as_bytes()).await;
        assert_eq!(socket.read(&mut buf).await.unwrap_or_default(), 0);
        while api.calls().await.terminated.is_empty() {
            tokio::task::yield_now().await;
        }
        let calls = api.calls().await;
        assert_eq!(calls.started, calls.terminated);
    })
    .await
    .unwrap();
}

#[cfg(feature = "kms")]
#[tokio::test]
async fn protected_session_requires_proof_and_preserves_broker_ownership() {
    let gateway = MockGateway::start(Behaviour::Protected).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let kms = aws_sdk_kms::Client::new(&sdk_config(&api));
    let mut cfg = config();
    cfg.require_encryption = true;
    let session = manager_for(&api).start_ready(cfg.clone()).await.unwrap();
    assert!(session.is_encrypted());
    let mut output = session.output();
    session.send(&b"protected"[..]).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), output.recv())
            .await
            .unwrap()
            .unwrap(),
        &b"protected"[..]
    );
    session.terminate().await.unwrap();

    cfg.target = "wrong-target".into();
    let attached =
        aws_ssm_bridge::Session::attach_with_kms("broker", gateway.url(), "token", cfg, kms)
            .await
            .unwrap();
    let error = attached.wait_ready().await.unwrap_err().to_string();
    assert!(
        error.contains("GenerateDataKey") && !error.contains("CANARY"),
        "{error}"
    );
    assert!(attached.output().recv().await.is_none());
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.started, calls.terminated);
}

#[tokio::test]
async fn zero_status_does_not_hide_missing_bytes_or_abnormal_close() {
    for mode in [Behaviour::CommandGap, Behaviour::CommandErrorClose] {
        let gateway = MockGateway::start(mode).await;
        let api = MockSsmApi::start(gateway.url()).await;
        let result = manager_for(&api)
            .run_command_with(config(), "test", CommandOptions::default())
            .await
            .unwrap();
        assert_eq!(result.output.as_ref(), b"prefix");
        assert_eq!(result.exit_code, Some(0));
        assert_eq!(result.outcome, CommandOutcome::Interrupted);
        assert!(!result.success());
        assert!(!format!("{:?}", result.failure.unwrap()).contains("CANARY"));
        assert_eq!(api.calls().await.terminated.len(), 1);
    }
}

#[tokio::test]
async fn retired_command_is_released_but_denial_is_visible() {
    use common::ssm_api::Resumable;
    for response in [Resumable::AlreadyEnded, Resumable::DenyRelease] {
        let gateway = MockGateway::start(Behaviour::Command(b"", Some(0), false)).await;
        let api = MockSsmApi::with_resume(gateway.url(), response).await;
        let manager = manager_for(&api);
        let result = manager
            .run_command_with(config(), "true", CommandOptions::default())
            .await
            .unwrap();
        assert_eq!(result.success(), response == Resumable::AlreadyEnded);
        if response == Resumable::DenyRelease {
            assert!(
                matches!(result.cleanup_error, Some(aws_ssm_bridge::Failure {code: Some(code), ..}) if code == "AccessDeniedException")
            );
        }
    }
    let gateway = MockGateway::start(Behaviour::WaitForDisconnect).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::AlreadyEnded).await;
    let session = manager_for(&api).start_session(config()).await.unwrap();
    assert!(session.terminate().await.is_err());
}

#[tokio::test]
async fn service_failure_fields_are_redacted() {
    use common::ssm_api::Resumable;
    for (code, class) in [
        ("AccessDeniedException", "permission"),
        ("TargetNotConnected", "unavailable"),
        ("ThrottlingException", "transient"),
        ("FutureCode", "service"),
        ("bad CANARY", "transport"),
        ("", "transport"),
    ] {
        let api = MockSsmApi::with_resume("unused".into(), Resumable::StartError(code)).await;
        let error = manager_for(&api)
            .run_command("mock", "test")
            .await
            .unwrap_err();
        assert_eq!(api.calls().await.attempts, 1);
        let report = error.failure();
        assert_eq!((report.operation, report.class), ("start", class));
        assert_eq!(
            report.code.as_deref(),
            (class != "transport").then_some(code)
        );
        assert!(!format!("{error:?}").contains("CANARY"));
    }
}

#[tokio::test]
async fn stream_preserves_channel_order_and_single_release() {
    let gateway = MockGateway::start(Behaviour::MixedCommand).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let manager = manager_for(&api);
    let mut reader = manager
        .stream_command_with(config(), "test", Default::default())
        .await
        .unwrap();
    let mut bytes = Vec::new();
    for (channel, data) in [
        ("stdout", &b"EXIT_CODE: 7\0\xc3"[..]),
        ("stderr", b"err"),
        ("stdout", b"\xa9"),
    ] {
        let frame = reader.next().await.unwrap();
        assert_eq!((frame.channel, frame.data.as_ref()), (channel, data));
        bytes.extend_from_slice(data);
    }
    assert!(reader.next().await.is_none());
    for _ in 0..2 {
        let result = reader.finish().await;
        assert!(result.success(), "{result:?}");
        assert_eq!(result.delivered_bytes, bytes.len() as u64);
        assert!(result.output.is_empty());
    }
    assert_eq!(api.calls().await.terminated.len(), 1);
    let captured = manager
        .run_command_with(config(), "test", Default::default())
        .await
        .unwrap();
    assert_eq!(captured.output, bytes);
}

#[tokio::test]
async fn stream_stops_on_loss_early_finish_and_idle_deadline() {
    use common::ssm_api::Resumable;
    for (limit, idle) in [(1, false), (1024, false), (1024, true)] {
        let gateway = MockGateway::start(Behaviour::Command(b"abc", Some(0), true)).await;
        let api = MockSsmApi::with_resume(gateway.url(), Resumable::DenyRelease).await;
        let mut cfg = config();
        cfg.output_bytes = limit;
        let mut reader = manager_for(&api)
            .stream_command_with(
                cfg,
                "test",
                CommandOptions {
                    timeout: Duration::from_secs(1),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(reader.next().await.is_some(), limit > 1);
        if idle {
            tokio::time::sleep(Duration::from_millis(1100)).await;
        }
        let result = reader.finish().await;
        assert_eq!(
            result.outcome,
            if idle {
                CommandOutcome::TimedOut
            } else {
                CommandOutcome::Interrupted
            }
        );
        assert_eq!(result.failure.unwrap().cleanup.unwrap().class, "permission");
        assert!(!reader.finish().await.success());
        assert_eq!(api.calls().await.terminated.len(), 1);
    }
}

#[tokio::test]
async fn transient_release_after_timeout_never_replays() {
    use common::ssm_api::Resumable;
    let gateway = MockGateway::start(Behaviour::Command(b"partial", None, true)).await;
    let api = MockSsmApi::with_resume(gateway.url(), Resumable::ThrottleRelease).await;
    // Isolate the bridge decision from SDK retries of TerminateSession.
    let sdk = sdk_config(&api)
        .to_builder()
        .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
        .build();
    let result = SessionManager::from_conf(&sdk)
        .run_command_with(
            config(),
            "test",
            CommandOptions {
                timeout: Duration::from_secs(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(result.output.as_ref(), b"partial");
    assert_eq!(result.outcome, CommandOutcome::TimedOut);
    assert!(!result.success());
    let cause = result.failure.unwrap();
    assert_eq!((cause.operation, cause.class), ("capture", "timeout"));
    let cleanup = cause.cleanup.unwrap();
    assert_eq!(
        (cleanup.operation, cleanup.class),
        ("terminate", "transient")
    );
    let calls = api.calls().await;
    assert_eq!(calls.attempts, 1);
    assert_eq!(calls.started, calls.terminated);
}

#[tokio::test]
#[ignore = "128 MiB loopback"]
async fn streaming_128_mib() {
    let gateway = MockGateway::start(Behaviour::LargeCommand).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let mut cfg = config();
    cfg.output_bytes = 1 << 20;
    cfg.buffer_bytes = 4 << 20;
    let mut reader = manager_for(&api)
        .stream_command_with(
            cfg,
            "test",
            CommandOptions {
                timeout: Duration::from_secs(120),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    for index in 0..32768u32 {
        let frame = reader.next().await.unwrap();
        assert_eq!(frame.data.len(), 4096);
        assert_eq!(&frame.data[..4], &index.to_le_bytes());
        assert!(frame.data[4..].iter().all(|&b| b == 0));
    }
    assert!(reader.next().await.is_none());
    let summary = reader.finish().await;
    assert!(summary.success());
    assert_eq!(summary.delivered_bytes, 128 << 20);
}
