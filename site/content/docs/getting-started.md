+++
title = "Getting started"
description = "Install aws-ssm-bridge, resolve AWS credentials, open your first Session Manager session, forward a port, and understand every CloseReason."
weight = 1
+++

## Prerequisites

| | |
|:---|:---|
| A target | An EC2 instance, `mi-` managed instance, or ECS Exec task with the SSM agent running and registered |
| Credentials | Resolved through the standard AWS chain: environment, `~/.aws/config`, SSO, or instance metadata |
| IAM | `ssm:StartSession` on the target; `ssm:TerminateSession` on your own sessions |

Use the same profile and region as your AWS CLI. Check access to the selected document as well as the target.

Optional permissions

| Feature | Also needs |
|:---|:---|
| Session recovery | `ssm:ResumeSession` on your sessions |
| KMS session encryption | `kms:GenerateDataKey` for you, `kms:Decrypt` for the target's instance profile |
| Port forwarding | `ssm:StartSession` on `AWS-StartPortForwardingSession*` documents |


## Install

Use Rust 1.94.1 or later. For asyncio, see the [Python guide](@/docs/python.md).

```sh
cargo add aws-ssm-bridge@0.7
cargo add tokio --features rt-multi-thread,macros
```

Replace the sample ID with a managed node in your configured region.

## Your first session

```rust
use aws_ssm_bridge::SessionManager;

#[tokio::main]
async fn main() -> aws_ssm_bridge::Result<std::process::ExitCode> {
    let manager = SessionManager::new().await?;
    let result = manager.run_command("i-0123456789abcdef0", "uname -a").await?;
    if result.success() {
        print!("{}", String::from_utf8_lossy(&result.output));
        Ok(std::process::ExitCode::SUCCESS)
    } else {
        eprintln!("command incomplete or unsuccessful: {result:?}");
        Ok(std::process::ExitCode::FAILURE)
    }
}
```

## Running a single command

The helper sets `separateOutputStream=true` on `AWS-StartNonInteractiveCommand`.
It combines stdout and stderr in arrival order and reads status separately.
On Linux, use `sh -c 'exit 7'` to test a specific shell exit code.
A bare `exit` is a shell built-in and may fail to start as a program.
To use your own `NonInteractiveCommands` document with a `command` parameter,
set `CommandOptions.document_name`. Enable separate output streams in the document
for agents that support exit status reporting.

Startup failures return an error. Once open, the result keeps up to **8 MiB** of combined output
in wire order. The **30 s** deadline covers startup and capture. Bounded
cleanup can take additional time. No command is automatically replayed.

| Rust outcome | Python outcome | What to do |
|---|---|---|
| `Exited` | `exited` | Check success. Empty output with status zero and successful cleanup is valid. |
| `UnknownExit` | `unknown_exit` | The agent supplied no usable status. Verify the effect independently. |
| `TimedOut` | `timed_out` | Treat output as partial. Check remote state before retrying. |
| `Truncated` | `truncated` | The prefix reached the byte cap and another byte arrived. Use streaming for larger responses. |
| `Interrupted` | `interrupted` | Inspect `failure` and check connectivity or reader overflow. |

Check `cleanup_error` separately. Local cancellation schedules best-effort
release once the AWS session ID is known. Cancellation cannot guarantee that
the remote command stopped. Treat command text and output as sensitive.

Use `run_command_with(config, command, options)` to tune `CommandOptions`.
For a persistent shell, use `manager.start_ready(SessionConfig::new(target)).await?`.
Read `session.output().recv()` in a loop and send `\r` for Enter. A shell can
stay open indefinitely. Set an application deadline, check `lagged()` and call
`session.terminate().await` even after a peer close to release the AWS session.

### Stream command output in Rust

```rust
let mut reader = manager.stream_command(target, "uname -a").await?;
while let Some(chunk) = reader.next().await {
    println!("{} ({} bytes)", chunk.channel, chunk.data.len());
}
let summary = reader.finish().await;
assert!(summary.success());
```

The reader preserves wire order. Chunks may split a line or UTF-8 character.
Use `stream_command_with` to set the session and reader queue limits in
`SessionConfig`. The capture prefix limit applies only to `run_command_with`.
The deadline includes time between reads. Calling `finish()` before EOF
interrupts the command. Repeated calls return the same summary.

For a setup error, inspect `error.failure()`. Its `operation`, `class`, optional
`code` and separate `cleanup` cause let you distinguish an IAM denial from a
transport failure. Reconcile uncertain remote state before retrying.

## Port forwarding

```rust
use std::sync::Arc;
use aws_ssm_bridge::{
    install_signal_handlers, PortForwardConfig, PortForwarder, SessionBuilder, ShutdownSignal,
};

let shutdown = ShutdownSignal::new();
install_signal_handlers(shutdown.clone());

let session = Arc::new(
    SessionBuilder::new("i-0123456789abcdef0")
        .port_forward(5432)
        .start()
        .await?,
);

let forwarder = PortForwarder::bind(PortForwardConfig {
    local_addr: "127.0.0.1:15432".parse().unwrap(),
    ..Default::default()
})
.await?;

println!("listening on {}", forwarder.local_addr());
forwarder.forward(session, shutdown).await?;   // runs until Ctrl-C or the session ends
```

To reach a third host *through* the instance — an RDS endpoint from a bastion —
use `PortForwardingToRemoteHost::new("db.internal", 5432)` instead of
`.port_forward(…)`.

`PortForwarder` accepts only port-forwarding sessions. Handing it a shell session
returns `Error::Config` immediately, because the agent does not speak smux there
and the tunnel would silently hang.


## Interactive shell

```rust
use aws_ssm_bridge::InteractiveShell;

let exit_code = InteractiveShell::new(Default::default())
    .run("i-0123456789abcdef0")
    .await?;
std::process::exit(exit_code.unwrap_or(0));
```

Needs a real terminal on stdin and stdout; it returns `Error::Config` on a pipe
rather than failing later inside raw-mode setup.


## Reacting to the session ending

```rust
tokio::select! {
    () = session.closed() => {
        eprintln!("session ended: {}", session.close_reason().unwrap());
    }
    result = do_work(&session) => result?,
}
```

`CloseReason` distinguishes what happened, and `is_recoverable()` says whether
a retry could plausibly help:

| Reason | Recoverable | Typical cause |
|:---|:---:|:---|
| `Terminated` | — | You called `terminate()` |
| `AgentClosed` | — | The remote process exited, or an operator ended the session |
| `PeerUnresponsive` | ✅ | Network died; nothing arrived within the idle timeout |
| `DeliveryFailed` | ✅ | The agent stopped acknowledging |
| `Transport` | ✅ | The WebSocket failed |
| `Protocol` | — | The peer violated the protocol, or needs something unsupported |

`AgentClosed` carries the two things worth acting on — the remote process's exit
status, and the agent's own explanation when it sent one:

```rust
if let Some(CloseReason::AgentClosed { exit_code, detail }) = session.close_reason() {
    // Remote detail may contain sensitive text. Keep it out of logs.
    eprintln!("agent closed, exit {exit_code:?}, detail available {}", detail.is_some());
}
```


## Surviving disconnects

```rust
use aws_ssm_bridge::{ReconnectConfig, ReconnectingSession};

let session = ReconnectingSession::connect("i-0123456789abcdef0", ReconnectConfig::default())
    .await?;

let mut output = session.output();   // this stream outlives each session
session.send(&b"tail -f /var/log/syslog\r"[..]).await?;
```

Recovery defaults to **resume only**. Grant `ssm:ResumeSession` on your own
sessions. A successful resume keeps the session ID. It cannot certify what a
remote program processed during an interruption. Check `status()` for identity,
generation, output progress, delivery gaps and cleanup failures.

Set `ReconnectConfig::allow_replacement` only when starting a fresh process is
safe. Expiry can then start a new generation. A denied resume remains terminal.
Use `PortForwarder::forward_reconnecting` for a stable listener with replacement
enabled. Existing sockets close on route loss. Clients must reconnect after
`subscribe()` reports an accepting snapshot. A listener starts at generation
zero. Each accepting route advances it once. Compare generations even if both
snapshots say accepting. A slow observer may miss the recovering state.
Check `release` after stop and await the forwarding task for the error details.

Use `subscribe_status()` for an initial snapshot and later changes. A generation
advances after readiness. A new WebSocket alone is insufficient. While the
channel recovers, the previous snapshot can remain visible. Inspect
`is_ready().await` before displaying a connected state. The first output reader
receives bounded early data. The wrapper uses its own queue with the configured
session and reader limits.

## Many instances at once

```rust
use aws_ssm_bridge::{PoolConfig, SessionPool, StartPacer};

let pace = StartPacer::new("account/eu-central-1", 3, 32)?;

let pool = SessionPool::new(PoolConfig { max_sessions: 25, start_pacer: Some(pace.clone()), ..Default::default() }).await?;
let session = pool.start("i-0123456789abcdef0").await?;   // -> Arc<Session>
// …
pool.shutdown().await?;    // terminates everything concurrently
```


Clone the same pacer across pools. Its scope is a label, so two independently
constructed pacers have separate allowances even with matching labels. Queue
capacity and `queue_timeout` bound admission. SDK retries and other processes
can still consume service quota. Inspect `pool.stats()` for waits and refusals.

### Reclaiming disconnected sessions

A disconnected session vanishes from live queries immediately. Reading the
counts never releases a session. Use `pool.stats().awaiting_release` to see
pending cleanup and `pool.reap().await?` to drain it without closing healthy
siblings. Async starts drain ended entries before admission. Synchronous
`insert` requires a free slot, so reap first. Always await shutdown.

If AWS denies termination, the draining operation returns an error. Inspect
`cleanup_failures` and verify the session in Systems Manager. The pool retires
the failed entry. A later successful shutdown does not undo that failure.
A cancelled drain leaves unfinished entries available for a later attempt.

## Logging

```rust
tracing_subscriber::fmt()
    .with_env_filter("aws_ssm_bridge=debug")
    .init();
```

`RUST_LOG=aws_ssm_bridge=debug` works too. In an interactive shell, log to
**stderr** — stdout belongs to the remote terminal, and interleaved log lines
corrupt the display.


The `ssm_command_first_byte_seconds` histogram measures time from capture
invocation to the first data chunk. Silent commands contribute no sample.

## Reading diagnostic counters

| Counter | Next check |
|---|---|
| `ssm_subscribers_evicted_total` | Check draining speed and the reader byte allowance. |
| `ssm_streams_evicted_total` | Check the local TCP consumer and available session bytes. |
| `ssm_delivery_failures_total` | Inspect connectivity and acknowledgements before starting a fresh process. |
| `ssm_smux_desyncs_total` | Close the damaged route and check framing and output loss. |

## Troubleshooting

| Symptom | Cause |
|:---|:---|
| `TargetNotConnected` | The SSM agent is not running, or the instance has no route to the SSM endpoints |
| `AccessDeniedException` | Missing `ssm:StartSession`, or a session-document condition in the policy |
| `wait_ready` times out | The agent connected but never became ready. When the session negotiates a handshake — port forwarding, or any encrypted session — this is usually KMS; check the logs for the `KMSEncryption` action. A plain shell negotiates none, so a timeout there means no output ever arrived |
| `not an AWS SSM messages endpoint` | The stream URL was not an AWS host. Set `endpoint_policy` to `AllowAny` only if you are deliberately testing against a mock |
| `PortForwarder needs a port-forwarding session` | The session was started without a forwarding document |
| Nothing arrives after sending | Check readiness, carriage return, `lagged()`, and the session close reason |
| `reason must not be empty` | An optional flag was plumbed through as `""`. Leave `reason` unset instead — the API rejects an empty one |
