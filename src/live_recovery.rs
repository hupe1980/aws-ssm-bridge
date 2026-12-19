//! Explicit opt-in interoperability test for a disposable POSIX target.
//! No socket controls are compiled into the library.

use super::*;
use crate::{ReconnectConfig, ReconnectingSession};

async fn probe(
    session: &ReconnectingSession,
    output: &mut crate::OutputStream,
    marker: &str,
    round: u64,
) -> Result<()> {
    // Echoed input cannot satisfy this check. Later commands never contain
    // the marker, so starting a different shell cannot produce the reply.
    let setup = if round == 0 {
        format!("BRIDGE_TEST={marker}; ")
    } else {
        String::new()
    };
    session
        .send(format!("{setup}printf 'bridge_%s_%s\\n' \"$BRIDGE_TEST\" {round}\r").into_bytes())
        .await?;
    let expected = format!("bridge_{marker}_{round}");
    let mut buffer = Vec::new();
    while let Some(chunk) = output.recv().await {
        buffer.extend_from_slice(&chunk);
        if buffer
            .windows(expected.len())
            .any(|part| part == expected.as_bytes())
        {
            return Ok(());
        }
        let discard = buffer.len().saturating_sub(expected.len() - 1);
        buffer.drain(..discard);
    }
    Err(Error::protocol("output ended before remote confirmation"))
}

#[tokio::test]
#[ignore = "opens a real AWS session on SSM_RECOVERY_TARGET"]
async fn live_resume_three_times() -> Result<()> {
    let target = std::env::var("SSM_RECOVERY_TARGET")
        .map_err(|_| Error::Config("set SSM_RECOVERY_TARGET to a disposable POSIX node".into()))?;
    let budget = Duration::from_secs(30);
    let config = ReconnectConfig {
        recovery_timeout: budget,
        ..Default::default()
    };
    let session = ReconnectingSession::connect(target, config).await?;
    let mut output = session.output();
    let mut status = session.subscribe_status();
    let marker = uuid::Uuid::new_v4().simple().to_string();
    let run = async {
        for round in 0..=3 {
            let exchange = async {
                let current = session
                    .current()
                    .await
                    .ok_or_else(|| Error::protocol("session ended"))?;
                if round == 0 {
                    current.wait_ready().await?;
                } else {
                    // Only interrupt this client's local tasks. Do not terminate
                    // the remote process or change AWS endpoint configuration.
                    for task in lock(&current.tasks).iter() {
                        task.abort();
                    }
                    current
                        .core
                        .close(CloseReason::Transport("test disconnect".into()));
                    let observation = status
                        .wait_for(|s| {
                            s.generation > round
                                || matches!(
                                    s.last_event,
                                    Some(crate::ReconnectEvent::GaveUp { .. })
                                )
                        })
                        .await
                        .map_err(|_| Error::protocol("supervisor ended"))?
                        .clone();
                    if observation.generation != round + 1
                        || observation.delivery_gap
                        || observation.original_id != observation.session_id
                        || !session.is_ready().await
                    {
                        return Err(Error::protocol("continuity not established"));
                    }
                }
                probe(&session, &mut output, &marker, round).await
            };
            let started = tokio::time::Instant::now();
            tokio::time::timeout(budget, exchange)
                .await
                .map_err(|_| Error::Timeout(budget))??;
            eprintln!(
                "exchange={round} confirmed=true elapsed_ms={}",
                started.elapsed().as_millis()
            );
        }
        Ok(())
    }
    .await;
    let cleanup = session.terminate().await;
    match (run, cleanup) {
        (Err(primary), Err(cleanup)) => Err(Error::Cleanup {
            primary: Box::new(primary),
            cleanup: Box::new(cleanup),
        }),
        (result, release) => result.and(release),
    }
}
