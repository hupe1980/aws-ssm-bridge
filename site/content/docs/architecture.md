+++
title = "Architecture"
description = "How aws-ssm-bridge is layered: the data channel's five tasks, session lifetime, queue policies, concurrency choices and the testing approach."
weight = 2
+++

## Layers

```text
  ┌───────────────────────────────────────────────────────────┐
  │  InteractiveShell   PortForwarder   SessionPool           │  application
  │                     ReconnectingSession                   │
  ├───────────────────────────────────────────────────────────┤
  │  Session · SessionManager · SessionBuilder · documents    │  API
  ├───────────────────────────────────────────────────────────┤
  │  connection  ── the data channel and its five tasks       │  transport
  │  channels · ack · crypto · handshake                      │
  ├───────────────────────────────────────────────────────────┤
  │  binary_protocol  ── the 120-byte wire format             │  framing
  └───────────────────────────────────────────────────────────┘

  mux (smux v1) sits beside the API layer: it is a framing protocol
  that runs *inside* a session's byte stream, not underneath it.
```

Each module owns one concern and depends only downwards.

| Module | Responsibility |
|:---|:---|
| `binary_protocol` | Encode and decode messages; verify digests |
| `ack` | Sequencing, retransmission, RTT estimation, reordering |
| `crypto` | KMS data-key negotiation and AES-256-GCM |
| `handshake` | The three-message agent handshake |
| `channels` | Fan-out of output to subscribers |
| `connection` | WebSocket transport and message routing |
| `session` | Lifecycle, configuration, the AWS API |
| `mux` | smux v1 framing for port forwarding |


## The data channel

`connection::connect` splits the WebSocket and spawns five tasks:

```text
                   ┌──────────────┐
  Session::send ──►│ command task │──┐
                   └──────────────┘  │
                   ┌──────────────┐  ├──► writer task ──► WebSocket sink
  retransmit ─────►│  scheduler   │──┤
                   └──────────────┘  │
                   ┌──────────────┐  │
  heartbeat ──────►│    pinger    │──┘
                   └──────────────┘

  WebSocket stream ──► reader task ──┬──► output fan-out (consumers)
                                     ├──► acknowledgements (writer task)
                                     └──► handshake / control handling
```

Two rules make this tractable:

**Exactly one task owns the sink.** Everything else enqueues on a bounded
channel. That gives backpressure without a mutex on the hot path, and it means
the reader never waits on the writer — the deadlock that a single shared socket
invites.

**Exactly one task at a time numbers a message.** *Two* tasks produce
`input_stream_data`: the command task streaming caller data, and the reader task
answering the handshake and the encryption challenge. They share one sequence
counter, so allocating a number, recording the message for retransmission and
enqueuing it is a single critical section behind an async mutex. See
[one counter, one sender](@/docs/protocol.md#one-counter-one-sender) for what breaks
otherwise.

**Every task exits on close, and every failure path closes.** A dead peer, a
protocol violation, a socket error: all of them call `SessionCore::close` and
wake everyone. There is no state in which the session looks alive but nothing is
running.

### Queue policies

The right behaviour when a queue fills differs per producer, and each choice is
deliberate:

| Producer | Full-queue policy | Why |
|:---|:---|:---|
| Caller data | Wait | Backpressure is correct; dropping user input is not |
| Acknowledgements | Drop with a warning | The agent retransmits; blocking the reader would stall everything |
| Keep-alive pings | Skip | A saturated writer is itself proof of life |
| Retransmissions | Wait, racing shutdown | The timer was already reset, so the send must happen |


## Session lifetime

`SessionCore` is the single shared truth, held by the `Session` handle and by
every task driving its channel.

```text
              ┌──────────────────────────────┐
              │        SessionCore           │
              │                              │
   Session ──►│  sendable   (+ notify)       │◄── reader task
   handle     │  closed     (+ notify)       │◄── writer task
              │  close_reason                │◄── heartbeat
              │  output fan-out              │◄── retransmit
              │  crypto, agent version       │
              └──────────────────────────────┘
```

`close()` records the **first** reason and latches. Later closes — including the
`terminate()` that follows a transport failure — do not overwrite it, so the
original cause survives to be reported.

Everything that could park is released on close: waiters on readiness, on buffer
space, on the output stream. A caller can never be left waiting for a signal that
will never come.

### The `Notify` ordering rule

`tokio::sync::Notify::notify_waiters` only wakes futures that are *already*
registered. Every wait in this crate therefore registers before checking the
flag:

```rust
let notified = self.closed_notify.notified();   // register first
if self.is_closed() {                           // then check
    return;
}
notified.await;
```

The other order loses any close that lands between the check and the await, and
the task waits forever. This pattern appears in `SessionCore`, `ShutdownSignal`
and `mux`; it is the single most common way to get this wrong.


### Pool ownership

Live queries only filter the registry. A snapshot of ended entries is released
outside the registry lock. Concurrent callers share the session's completed
release result. Only the caller removing the same handle records its failure.
Cancellation before completion leaves ownership in the registry. An interrupted
request can have reached AWS, so a later drain may retry it.

## Output fan-out

The first reader has a reserved queue from opening. Later readers receive
new data only. A full queue evicts that reader and sets `lagged()`. Exhausting
the shared budget interrupts the session. `buffer_stats()` reports current
and peak bytes and refused reservations.

## Port forwarding

```text
  psql :15432 ──► TcpListener ──► smux stream 1 ─┐
  psql :15432 ──► TcpListener ──► smux stream 3 ─┼─► one session ──► agent ──► db:5432
  psql :15432 ──► TcpListener ──► smux stream 5 ─┘
```

Each accepted connection gets its own smux stream, so concurrent connections
neither block nor corrupt each other. `SmuxStream` implements `AsyncRead` and
`AsyncWrite`, so it plugs straight into `tokio::io::copy`.

### Half-close

Each direction is copied to EOF and then **half-closed**, rather than tearing the
whole connection down as soon as either direction ends.

This matters more than it sounds. Many protocols — HTTP without keep-alive, `nc`,
anything shell-piped — signal "request finished" by closing one direction and
then reading the reply. Collapsing both directions at once truncates that reply.


## Reconnection

```text
   ReconnectingSession
        │
        ├── output fan-out ──────────────► your stream (survives reconnects)
        │        ▲
        │        │ pump
        │   ┌────┴─────┐   closed()   ┌──────────┐    resume or opt-in
        └──►│ Session  │─────────────►│supervisor│──► a new Session
            └──────────┘              └──────────┘
```

The supervisor waits on `closed()`, checks `CloseReason::is_recoverable()`, and
retries with full-jitter exponential backoff. Your `OutputStream` is attached to
the wrapper's fan-out, not to any individual session, so it spans the gap.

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

Not every recoverable close is worth resuming: `CloseReason::is_resumable()`
excludes `DeliveryFailed`, where the agent has already spent its retransmission
budget refusing the very backlog a resume would re-send. And nothing is retried
after a clean `AgentClosed` — that would resurrect a session an operator
deliberately ended.


### Recovery signals

The first wrapper reader is reserved before the pump starts. Later readers get
new bytes only. The wrapper has a separate bounded fan-out. A replacement or
resume must reach send readiness inside the recovery budget before observers
see its generation. For an idle, previously negotiated session, a matching
WebSocket pong confirms the new transport if the gateway sends no publication
signal. A pause takes precedence. Verify shell continuity with a fresh reply
from the application.

`subscribe_status()` exposes the latest snapshot, while
`events()` is a broadcast for callers interested in transitions. First output
and usable application state are separate observations.

## Concurrency choices

**`std::sync::Mutex` for short critical sections, `tokio::sync::Mutex` only
where one is genuinely held across an await.** The buffers in `ack` and the
subscriber list in `channels` hold no awaits, so an async mutex would add
allocation and scheduling for nothing. The outbound sequence counter is the one
place that must span an await — the enqueue is part of the critical section —
and it uses the async mutex accordingly. The `await_holding_lock` clippy lint is
denied to keep the distinction honest.

**Poisoning is always recovered.** `lock().unwrap_or_else(|e| e.into_inner())`.
A panic in an unrelated task should not cascade into every other task through a
poisoned mutex.

**`OnceLock` for write-once state.** The negotiated cipher and agent version are
set exactly once during the handshake and read on every message.

**`Notify` waiters are enqueued before the flag they guard is checked.**
Constructing a `Notified` future does *not* enqueue it — the first poll does, or
`enable()` up front. Every "register, then check the latch, then await" site
therefore calls `enable()` first. Without it, a `close()` or `shutdown()` landing
between the check and the first poll is delivered to nobody and the task parks
forever: a rare hang with no error and nothing in the logs.


## Testing

The mock gateway exercises reordering, stale connections, handshake failure
and early output. Run `cargo test --locked` without AWS credentials. For
latency and memory measurements, see [Performance](@/docs/performance.md).
