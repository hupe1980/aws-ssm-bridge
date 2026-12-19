//! Pool admission and shutdown against a local SSM API and data channel.
mod common;

use aws_ssm_bridge::{
    EndpointPolicy, Error, PoolConfig, SessionConfig, SessionManager, SessionPool,
};
use common::{ssm_api::MockSsmApi, Behaviour, MockGateway};
use std::time::Duration;

fn pool(api: &MockSsmApi) -> SessionPool {
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("eu-central-1"))
        .credentials_provider(
            aws_credential_types::provider::SharedCredentialsProvider::new(
                aws_credential_types::Credentials::new("test", "test", None, None, "test"),
            ),
        )
        .endpoint_url(api.endpoint_url())
        .build();
    SessionPool::with_manager(
        PoolConfig {
            max_sessions: 2,
            allow_duplicate_targets: false,
            session_defaults: SessionConfig {
                endpoint_policy: EndpointPolicy::AllowAny,
                ..Default::default()
            },
            ..Default::default()
        },
        SessionManager::from_conf(&sdk),
    )
}

#[tokio::test]
async fn shutdown_releases_late_success_without_publishing_it() {
    let gateway = MockGateway::start(Behaviour::Echo).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let pool = pool(&api);
    let mut opening = Box::pin(pool.start("i-a"));
    // Stop polling immediately after dispatch. The pool must reject another
    // request for this target even before the first start returns.
    assert!(futures::poll!(&mut opening).is_pending());
    assert_eq!(pool.stats().in_flight, 1);
    assert!(matches!(pool.start("i-a").await, Err(Error::Config(_))));
    assert!(matches!(
        pool.shutdown().await,
        Err(Error::SessionClosed(_))
    ));
    let outcome = tokio::time::timeout(Duration::from_secs(5), opening)
        .await
        .unwrap();
    assert!(matches!(outcome, Err(Error::SessionClosed(_))));
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.started, calls.terminated);
    assert_eq!(pool.stats().started, 0);
    assert_eq!(pool.stats().pending, 0);
    assert_eq!(pool.stats().cleanup_failures, 0);
    pool.shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_starts_release_capacity_and_siblings_are_independent() {
    let gateway = MockGateway::start(Behaviour::Echo).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let pool = pool(&api);
    assert!(pool.start("").await.is_err());
    assert_eq!(pool.stats().pending, 0);
    let mut opening = Box::pin(pool.start("i-a"));
    assert!(futures::poll!(&mut opening).is_pending());
    let sibling = pool.start("i-b").await.unwrap();
    assert!(matches!(pool.start("i-c").await, Err(Error::Config(_))));
    let first = opening.await.unwrap();
    assert_eq!(pool.stats().live, 2);
    assert_eq!(pool.stats().pending, 0);
    assert_eq!(pool.stats().started, 2);
    pool.shutdown().await.unwrap();
    assert!(sibling.is_closed() && first.is_closed());
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 2);
    assert_eq!(calls.terminated.len(), 2);
    assert!(calls.started.iter().all(|id| calls.terminated.contains(id)));
}

#[tokio::test]
async fn inspection_does_not_forget_remote_ownership() {
    let gateway = MockGateway::start(Behaviour::CloseAfterHandshake).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let pool = pool(&api);
    let session = pool.start("i-a").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), session.closed())
        .await
        .unwrap();
    assert_eq!(pool.stats().live, 0);
    assert_eq!(pool.stats().ended, 1);
    assert!(pool.get(session.id()).is_none());
    assert!(pool.for_target("i-a").is_empty());
    assert!(pool.session_ids().is_empty());
    assert!(pool.sessions().is_empty());
    drop(session);
    pool.shutdown().await.unwrap();
    let calls = api.calls().await;
    assert_eq!(calls.started, calls.terminated);
}

#[tokio::test]
async fn denied_cleanup_blocks_the_triggering_start_and_counts_once() {
    let gateway = MockGateway::start(Behaviour::CloseAfterHandshake).await;
    let api = MockSsmApi::with_resume(gateway.url(), common::ssm_api::Resumable::DenyRelease).await;
    let pool = pool(&api);
    let first = pool.start("i-a").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), first.closed())
        .await
        .unwrap();
    assert_eq!(pool.stats().awaiting_release, 1);
    let (start, drain) = tokio::join!(pool.start("i-a"), pool.reap());
    let error = start.unwrap_err().to_string();
    assert!(error.contains("TerminateSession") && !error.contains("CANARY"));
    assert!(drain.is_err());
    assert_eq!(pool.stats().cleanup_failures, 1);
    assert_eq!(pool.stats().awaiting_release, 0);
    let calls = api.calls().await;
    assert_eq!(calls.started.len(), 1);
    assert_eq!(calls.started, calls.terminated);
}

#[tokio::test]
async fn next_start_releases_disconnected_target_before_reuse() {
    let gateway =
        MockGateway::scripted(vec![Behaviour::CloseAfterHandshake, Behaviour::Echo]).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let pool = pool(&api);
    let first = pool.start("i-a").await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), first.closed())
        .await
        .unwrap();
    let next = pool.start("i-a").await.unwrap();
    assert_ne!(first.id(), next.id());
    assert_eq!(api.calls().await.terminated, [first.id()]);
    let mut shutdown = Box::pin(pool.shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    drop(shutdown);
    assert_eq!(pool.stats().awaiting_release, 1);
    pool.shutdown().await.unwrap();
    assert_eq!(pool.stats().awaiting_release, 0);
    assert!(api
        .calls()
        .await
        .terminated
        .iter()
        .any(|id| id == next.id()));
}
