//! Offline loopback measurements. Each process runs one trial so recorder
//! counters and resource usage belong to one workload. See benches/README.md.

mod common;

use aws_ssm_bridge::{
    documents::PortForwardingSession,
    metrics::{self, names, MetricsRecorder},
    mux::StreamCloseReason,
    DocumentSpec, EndpointPolicy, Session, SessionConfig, SmuxConfig, SmuxSession,
};
use common::{Behaviour, MockGateway};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct Counts {
    evicted: AtomicU64,
    lost: AtomicU64,
    retries: AtomicU64,
}

struct Recorder(Arc<Counts>);

impl MetricsRecorder for Recorder {
    fn counter(&self, name: &str, value: u64) {
        let count = match name {
            names::STREAMS_EVICTED => &self.0.evicted,
            names::RETRANSMISSIONS => &self.0.retries,
            names::SMUX_DESYNCS | names::DELIVERY_FAILURES | names::SUBSCRIBERS_EVICTED => {
                &self.0.lost
            }
            _ => return,
        };
        count.fetch_add(value, Relaxed);
    }
}

async fn echo<S: AsyncReadExt + AsyncWriteExt + Unpin>(
    stream: &mut S,
    bytes: &[u8],
    reply: &mut [u8],
) {
    stream.write_all(bytes).await.unwrap();
    stream.read_exact(reply).await.unwrap();
    assert_eq!(reply, bytes, "echo bytes changed");
}

#[tokio::test]
#[should_panic(expected = "echo bytes changed")]
async fn corrupt_echo_invalidates_the_trial() {
    let (mut client, mut peer) = tokio::io::duplex(16);
    peer.write_all(b"wrong").await.unwrap();
    echo(&mut client, b"right", &mut [0; 5]).await;
}

async fn trial(streams: usize, samples: usize) {
    let counts = Arc::new(Counts::default());
    assert!(metrics::register(Box::new(Recorder(counts.clone()))).is_ok());
    let gateway = MockGateway::start(Behaviour::SmuxFlood).await;
    let config = SessionConfig {
        endpoint_policy: EndpointPolicy::AllowAny,
        document: Some(DocumentSpec::new(&PortForwardingSession::new(5432))),
        ..SessionConfig::new("mock-target")
    };
    let start = Instant::now();
    let session = Arc::new(
        Session::attach("mock-session", gateway.url(), "mock-token", config)
            .await
            .unwrap(),
    );
    session.wait_ready().await.unwrap();
    let ready = start.elapsed();
    let mux = SmuxSession::new(session.clone(), SmuxConfig::default());
    // The peer floods exactly the first stream. Leave it undrained during
    // healthy sibling traffic and check for the expected eviction at the end.
    let mut stalled = mux.open_stream().unwrap();
    let mut probe = mux.open_stream().unwrap();
    let first = Instant::now();
    echo(&mut probe, b"x", &mut [0]).await;
    let first_response = first.elapsed();
    // Include a standalone LF along with a full-size payload ending in LF.
    echo(&mut probe, b"\n", &mut [0]).await;
    let mut boundary = [0x55; 1025];
    boundary[1024] = b'\n';
    echo(&mut probe, &boundary, &mut [0; 1025]).await;
    for _ in 0..10 {
        echo(&mut probe, b"w", &mut [0]).await;
    }

    // One exchange per stream per round. Each round finishes only after all
    // replies validate, keeping every latency sample under the same load.
    let mut bulk = (0..streams)
        .map(|id| {
            let payload = (0..8192).map(|n| (n * 17 + id) as u8).collect::<Vec<_>>();
            (mux.open_stream().unwrap(), payload, vec![0; 8192])
        })
        .collect::<Vec<_>>();
    let mut latencies = Vec::with_capacity(samples);
    let measured = Instant::now();
    for round in 0..samples {
        let work = bulk.iter_mut().map(|(stream, payload, reply)| {
            payload[..8].copy_from_slice(&(round as u64).to_le_bytes());
            echo(stream, payload, reply)
        });
        let interactive = async {
            let at = Instant::now();
            echo(&mut probe, &[round as u8], &mut [0]).await;
            latencies.push(at.elapsed().as_nanos());
        };
        tokio::join!(futures::future::join_all(work), interactive);
    }
    let elapsed = measured.elapsed();
    latencies.sort_unstable();
    let percentile = |p: usize| latencies[(samples * p).div_ceil(100) - 1];
    let mut discarded = Vec::new();
    stalled.read_to_end(&mut discarded).await.unwrap();
    assert_eq!(
        stalled.close_reason(),
        Some(StreamCloseReason::SlowConsumer)
    );
    assert!(stalled.write_all(b"after eviction").await.is_err());
    assert_eq!(counts.evicted.load(Relaxed), 1);
    assert_eq!(counts.lost.load(Relaxed), 0);
    // Verify the exact tail, including duplicated bytes following the last echo.
    for (stream, _, _) in &mut bulk {
        stream.shutdown().await.unwrap();
        assert_eq!(stream.read(&mut [0]).await.unwrap(), 0);
        assert_eq!(stream.close_reason(), Some(StreamCloseReason::Clean));
    }
    probe.shutdown().await.unwrap();
    assert_eq!(probe.read(&mut [0]).await.unwrap(), 0);
    assert_eq!(probe.close_reason(), Some(StreamCloseReason::Clean));
    drop(mux);
    session.terminate().await.unwrap();
    assert!(session.is_closed());
    let stats = session.buffer_stats();
    assert_eq!(stats.retained, 0, "queued bytes after teardown");
    assert_eq!(stats.refused, 0, "unexpected pressure on healthy transfers");
    let report = serde_json::json!({
        "peak_queued_bytes": stats.peak, "refused": stats.refused,
        "version": env!("CARGO_PKG_VERSION"), "streams": streams + 2,
        "samples": samples, "bulk_bytes": 8192, "ready_ns": ready.as_nanos(),
        "first_echo_ns": first_response.as_nanos(), "p50_ns": percentile(50),
        "p95_ns": percentile(95), "p99_ns": percentile(99),
        "goodput_Bps": (samples * streams * 8192) as f64 / elapsed.as_secs_f64(),
        "planned_evictions": counts.evicted.load(Relaxed), "losses": counts.lost.load(Relaxed),
        "retries": counts.retries.load(Relaxed), "cleanup_failures": 0,
    });
    println!("PERF {report}");
}

#[tokio::test]
async fn mixed_traffic() {
    // Default CI run checks correctness only. The runner requests longer
    // trials explicitly, without timing gates on shared workers.
    let setting = |name, default| std::env::var(name).map_or(default, |v| v.parse().unwrap());
    let streams = setting("SSM_PERF_STREAMS", 1usize);
    let samples = setting("SSM_PERF_SAMPLES", 3usize);
    assert!((1..=32).contains(&streams) && (1..=100_000).contains(&samples));
    tokio::time::timeout(Duration::from_secs(120), trial(streams, samples))
        .await
        .expect("loopback trial stalled");
}

/// Measure one bounded capture per sample. For first-byte timing install the
/// same metric probe in both builds as described in benches/README.md.
#[tokio::test]
#[ignore = "paired command benchmark"]
async fn command_capture() {
    use aws_ssm_bridge::{CommandOptions, SessionManager};
    use common::ssm_api::MockSsmApi;
    use std::sync::Mutex;

    struct Probe(Arc<Mutex<Vec<Duration>>>);
    impl MetricsRecorder for Probe {
        fn histogram(&self, name: &str, value: f64) {
            if name == names::COMMAND_FIRST_BYTE_SECONDS {
                self.0.lock().unwrap().push(Duration::from_secs_f64(value));
            }
        }
    }
    const PAYLOAD: &[u8] = &[42; 4096];
    let gateway = MockGateway::start(Behaviour::Command(PAYLOAD, Some(0), false)).await;
    let api = MockSsmApi::start(gateway.url()).await;
    let sdk = aws_config::SdkConfig::builder()
        .behavior_version(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("eu-central-1"))
        .credentials_provider(
            aws_credential_types::provider::SharedCredentialsProvider::new(
                aws_credential_types::Credentials::new("AKIDEXAMPLE", "secret", None, None, "test"),
            ),
        )
        .endpoint_url(api.endpoint_url())
        .build();
    let manager = SessionManager::from_conf(&sdk);
    let sample = Arc::new(Mutex::new(Vec::new()));
    assert!(metrics::register(Box::new(Probe(sample.clone()))).is_ok());

    let mut elapsed = Duration::ZERO;
    for sample_index in 1..=1000 {
        let config = SessionConfig {
            endpoint_policy: EndpointPolicy::AllowAny,
            ..SessionConfig::new("mock")
        };
        let now = Instant::now();

        let result = manager
            .run_command_with(config, "probe", CommandOptions::default())
            .await
            .unwrap();
        elapsed += now.elapsed();
        assert!(
            result.success(),
            "capture failed at sample {sample_index}: {result:?}"
        );
        assert_eq!(result.output.as_ref(), PAYLOAD);
    }
    let calls = api.calls().await;
    let mut first = sample.lock().unwrap();
    assert_eq!(first.len(), 1000);
    assert_eq!(calls.started.len(), 1000);
    assert_eq!(calls.started, calls.terminated);
    first.sort_unstable();
    println!(
        "COMMAND {} {}",
        first[949].as_nanos(),
        4096000.0 / elapsed.as_secs_f64()
    );
}
