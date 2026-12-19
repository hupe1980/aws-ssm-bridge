+++
title = "Architecture"
description = "How aws-ssm-bridge manages WebSockets, bounds output queues, releases sessions and restores connections."
weight = 2

[extra]
search_title = "SSM client architecture and session lifecycle"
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

| Module | Responsibility |
|:---|:---|
| `binary_protocol` | Encode and decode messages; verify digests |
| `ack` | Sequencing, retransmission, RTT estimation, reordering |
| `crypto` | KMS data-key negotiation and AES-256-GCM |
| `handshake` | The three-message agent handshake |
| `command` | Shared stream and capture lifecycle, deadline and remote release |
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

One task owns the WebSocket sink. Handshake responses and user input share
a [sequence counter](@/docs/protocol.md#one-counter-one-sender). Closing
the session wakes tasks waiting on readiness, buffer space or output.

### Queue policies

| Producer | Full-queue policy | Why |
|:---|:---|:---|
| Caller data | Wait | Preserve input order and bytes |
| Acknowledgements | Drop with a warning | Keep reading while the agent retries |
| Keep-alive pings | Skip | Inbound traffic still determines the idle deadline |
| Retransmissions | Wait, racing shutdown | The timer was already reset, so the send must happen |


## Session lifetime

`SessionCore` retains the first close reason. A later call to `terminate()`
preserves the original failure. To avoid a missed wakeup, session waiters
register before checking the closed flag.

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

Recovery resumes the original session by default. A clean agent close ends
recovery. Expired sessions can be replaced only with explicit opt-in.
See [recovery settings and tunnel generations](@/docs/getting-started.md#surviving-disconnects).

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

## Testing

The mock gateway exercises reordering, stale connections, handshake failure
and early output. Run `cargo test --locked` without AWS credentials. For
latency and memory measurements, see [Performance](@/docs/performance.md).
