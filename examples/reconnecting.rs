//! A session that rebuilds itself when the connection drops.
//!
//! ```sh
//! cargo run --example reconnecting -- i-0123456789abcdef0
//! ```
//!
//! A network interruption triggers a same-session resume. Expiry stops this
//! client. Set allow_replacement only if starting a fresh process is safe.

use std::time::Duration;

use aws_ssm_bridge::{ReconnectConfig, ReconnectEvent, ReconnectingSession};
use futures_util::StreamExt;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "aws_ssm_bridge=info".into()),
        )
        .init();

    let target = std::env::args()
        .nth(1)
        .ok_or("usage: reconnecting <instance-id>")?;

    let session = ReconnectingSession::connect(
        &target,
        ReconnectConfig {
            max_attempts: 0, // use only the overall recovery timeout
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            ..Default::default()
        },
    )
    .await?;

    let mut output = session.output();
    let mut events = session.events();
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let deadline = tokio::time::sleep(Duration::from_secs(120));
    tokio::pin!(deadline);

    loop {
        tokio::select! {
            _ = &mut deadline => break,
            _ = tokio::signal::ctrl_c() => break,
            chunk = output.next() => match chunk {
                Some(bytes) => print!("{}", String::from_utf8_lossy(&bytes)),
                None => break,
            },
            event = events.recv() => match event {
                Ok(ReconnectEvent::Disconnected { .. }) => eprintln!("connection interrupted"),
                Ok(ReconnectEvent::Reconnecting { attempt, delay }) => eprintln!("attempt {attempt} in {delay:?}"),
                Ok(ReconnectEvent::Resumed { .. }) => eprintln!("resumed, waiting for output"),
                Ok(ReconnectEvent::Reconnected { .. }) => eprintln!("new process"),
                Ok(ReconnectEvent::GaveUp { .. }) => break,
                Ok(_) => {}
                Err(_) => eprintln!("now at generation {}", session.generation()),
            },
            _ = tick.tick() => {
                if session.is_ready().await {
                    if let Err(e) = session.send(&b"date\r"[..]).await {
                        eprintln!("send failed: {e}");
                        break;
                    }
                }
            }
        }
    }

    session.terminate().await?;
    if output.lagged() || session.status().delivery_gap {
        return Err("output interrupted".into());
    }
    if let Some(ReconnectEvent::GaveUp { reason, .. }) = session.status().last_event {
        return Err(reason.into());
    }
    Ok(())
}
