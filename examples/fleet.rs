//! Run one command across several instances concurrently, via a session pool.
//!
//! ```sh
//! cargo run --example fleet -- "uptime" i-0123456789abcdef0 i-0fedcba9876543210
//! ```

use std::time::Duration;

use aws_ssm_bridge::{pool::StartPacer, PoolConfig, SessionPool};
use futures_util::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "aws_ssm_bridge=warn".into()),
        )
        .init();

    let mut args = std::env::args().skip(1);
    let command = args
        .next()
        .ok_or("usage: fleet <command> <instance-id>...")?;
    let targets: Vec<String> = args.collect();
    if targets.is_empty() {
        return Err("at least one instance ID is required".into());
    }

    let concurrency = targets.len().min(25);
    let pool = SessionPool::new(PoolConfig {
        max_sessions: concurrency,
        start_pacer: Some(StartPacer::new("fleet", 3, concurrency)?),
        ..Default::default()
    })
    .await?;

    // Space dispatches while allowing previously started sessions to progress.
    let mut results = futures_util::stream::iter(targets.iter().map(|target| {
        let task = run_one(&pool, target, &command);
        async move { (target, task.await) }
    }))
    .buffer_unordered(concurrency);

    let mut failures = 0;
    while let Some((target, outcome)) = results.next().await {
        println!("=== {target} ===");
        match outcome {
            Ok(output) => println!("{}", output.trim_end()),
            Err(e) => {
                failures += 1;
                eprintln!("failed: {e}");
            }
        }
    }

    pool.shutdown().await?;
    if failures > 0 {
        return Err(format!("{failures} session(s) failed").into());
    }
    Ok(())
}

async fn run_one(
    pool: &SessionPool,
    target: &str,
    command: &str,
) -> Result<String, Box<dyn std::error::Error>> {
    let session = pool.start(target).await?;
    let result = tokio::time::timeout(Duration::from_secs(30), async {
        let mut output = session.output();
        session.wait_ready().await?;
        session.send(format!("{command}\r").into_bytes()).await?;
        session.send(&b"exit\r"[..]).await?;
        let mut collected = Vec::new();
        while let Some(chunk) = output.next().await {
            if collected.len() + chunk.len() > 1024 * 1024 {
                return Err("output exceeded 1 MiB".into());
            }
            collected.extend_from_slice(&chunk);
        }
        if output.lagged() {
            return Err("output consumer fell behind".into());
        }
        Ok(String::from_utf8_lossy(&collected).into_owned())
    })
    .await;
    pool.terminate(session.id()).await?;
    result?
}
