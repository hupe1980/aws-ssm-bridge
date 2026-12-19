+++
title = "Python"
description = "The async Python API for AWS Session Manager: SessionManager, Session, output streaming, port forwarding, interactive shells, errors and type stubs."
weight = 5
+++

## Install

Install in a virtual environment with CPython 3.8 or later.

```sh
python -m pip install 'aws-ssm-bridge~=0.7.0'
```

Grant `ssm:StartSession` for the target and requested document, and
`ssm:TerminateSession` for your sessions. Replace the sample ID with a managed
node in your configured region.

Use GIL-enabled CPython for the `abi3` wheel. Free-threaded builds require a
different ABI. Recovery, fleet admission and buffer accounting are currently
Rust APIs. A Python session context waits for readiness on entry and attempts
termination on exit. Use `async with` to cover errors in the body.

## Quick start

```python
import asyncio
from aws_ssm_bridge import SessionManager


async def main() -> None:
    manager = await SessionManager.new()
    result = await manager.run_command("i-0123456789abcdef0", "uname -a")
    if result.success:
        print(result.output.decode(errors="replace"), end="")
    else:
        raise SystemExit(
            f"{result.outcome}, exit={result.exit_code}, cleanup={result.cleanup_error}"
        )


asyncio.run(main())
```

The helper sets `separateOutputStream=true` on `AWS-StartNonInteractiveCommand`.
It combines stdout and stderr in arrival order and reads status separately.
On Linux, use `sh -c 'exit 7'` to test a specific shell exit code.
A bare `exit` is a shell built-in and may fail to start as a program.
To use your own `NonInteractiveCommands` document with a `command` parameter,
set `document_name="Team-Command"`. Enable separate output streams in the document
for agents that support exit status reporting.

Startup failures raise an exception. Once open, the result keeps up to **8 MiB** of combined output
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

### Stream command output in Python

```python
async with await manager.stream_command(target, "uname -a") as reader:
    async for chunk in reader:
        print(chunk.channel, len(chunk.data))
    summary = await reader.finish()

if not summary.success:
    print(summary.outcome, summary.cleanup_error)
```

The reader delivers bytes in wire order. Channels are `stdout`, `stderr`
or `combined` for unclassified output. A chunk can split a line or character.
The summary reports `delivered_bytes` and keeps no copy of the output. Drain
to EOF before calling `finish()`. Early exit interrupts delivery. The deadline
also runs between reads. Check the summary even when the exit code is zero.

## `SessionManager`

Build one and reuse it — the SSM client owns a connection pool and a credential
cache, both worth sharing.

```python
manager = await SessionManager.new()                      # ambient region
manager = await SessionManager.new(region="us-east-1")    # pinned
```

| Method | Purpose |
|:---|:---|
| `run_command(target, command, *, timeout=30.0, max_bytes=8388608, require_encryption=False, document_name=None)` | One bounded command |
| `start_session(target, document_name=None, parameters=None, reason=None, ready_timeout=30.0, *, require_encryption=False)` | Shell, or any document |
| `start_port_forward(target, remote_port, reason=None, *, require_encryption=False)` | Forward a port on the instance |
| `start_remote_port_forward(target, host, remote_port, reason=None, *, require_encryption=False)` | Forward through the instance |
| `terminate_session(session_id)` | Terminate by ID, without a session object |

`target` may be an instance ID, an `mi-` managed instance, an `ecs:` task, or an
ARN.


## `Session`

```python
session = await manager.start_session("i-0123456789abcdef0")

await session.wait_ready()
await session.send(b"df -h\r")
await session.send_terminal_size(120, 40)
await session.terminate()
```

| Property | |
|:---|:---|
| `id` | The AWS session ID |
| `target` | What it connects to |
| `agent_version` | SSM agent version, after the handshake |
| `banner` | The agent's login banner, if any |
| `exit_code` | Remote process exit status, once it exits |
| `is_encrypted` | Whether KMS session encryption is active |
| `is_ready` / `is_closed` | Current state |
| `close_reason` | Why it ended, or `None` while open |

### Reading output

The first iterator includes bounded output from opening. Later readers see new
bytes only. An evicted reader raises `SsmClosedError`.

```python
stream = session.output()
await session.send(b"ls -la\r")

async for chunk in stream:
    print(chunk.decode(errors="replace"), end="")
```

A shell never closes its output, so that loop runs until the session ends. For
request/response, bound it:

```python
async def drain():
    async for chunk in stream:
        print(chunk.decode(errors="replace"), end="")

try:
    await asyncio.wait_for(drain(), timeout=3.0)
except asyncio.TimeoutError:
    pass
```

Or use `AWS-StartNonInteractiveCommand`, which ends its own session:

```python
session = await manager.start_session(
    "i-0123456789abcdef0",
    document_name="AWS-StartNonInteractiveCommand",
    parameters={"command": ["systemctl is-active nginx"]},
)
await session.wait_ready()
await session.wait_closed()
print("exit code:", session.exit_code)
```


## Port forwarding

Use a scoped listener when fresh TCP connections are safe after a disconnect.

```python
from aws_ssm_bridge import forward_port

async with forward_port(manager, target, 5432) as route:
    previous = route.snapshot
    print(previous.local_addr)
    current = await route.changed(previous)
    if current.generation != previous.generation:
        print("Discard old connections")
```

`changed` waits for a new snapshot or stop. Only open connections when
`state == "accepting"`. Scope exit stops the listener and awaits remote
release. Check `route.snapshot.release` for the final disposition. A failed
release raises. The listener never replays database requests.

### Forward over a session you own

```python
from aws_ssm_bridge import PortForwarder, SessionManager

manager = await SessionManager.new()
session = await manager.start_port_forward("i-0123456789abcdef0", 5432)

# Bind first: a port conflict then fails immediately, and port 0 resolves to a
# real port you can print.
forwarder = await PortForwarder.bind("127.0.0.1:15432")
print(f"psql -h 127.0.0.1 -p {forwarder.port}")

try:
    await forwarder.forward(session)      # runs until the session ends
finally:
    await session.terminate()
```

Reaching a third host through the instance:

```python
session = await manager.start_remote_port_forward(
    "i-0123456789abcdef0", "db.cluster-abc.eu-central-1.rds.amazonaws.com", 5432
)
```

Call `forwarder.stop()` from a signal handler or another task to release the
port. A `PortForwarder` is single-use; bind a new one to forward again.


## Interactive shell

```python
import asyncio, sys
from aws_ssm_bridge import InteractiveShell

exit_code = asyncio.run(InteractiveShell().run("i-0123456789abcdef0"))
sys.exit(exit_code or 0)
```

Raw terminal mode, verbatim byte passthrough, SIGWINCH resize, and restoration on
every exit path. Requires a real terminal on stdin and stdout; raises
`ValueError` on a pipe.


## Convenience helpers

```python
from aws_ssm_bridge import connect, run_command

async with await connect("i-0123456789abcdef0") as session:
    await session.send(b"exit\r")

result = await run_command("i-0123456789abcdef0", "uptime")
if result.success:
    text = result.output.decode("utf-8", errors="replace")
```

The helper includes manager creation in the deadline. Reuse a `SessionManager`
for multiple calls. Check `result.success` before decoding the output.

## Errors

```text
SsmError
 ├── SsmAwsError         an AWS API call failed
 ├── SsmProtocolError    the peer violated the protocol
 ├── SsmTransportError   the WebSocket failed
 ├── SsmClosedError      the session is no longer usable
 ├── SsmCryptoError      KMS session encryption failed
 └── SsmTimeoutError     an operation ran out of time
```

Invalid arguments raise `ValueError`; unsupported operations raise
`RuntimeError`.

```python
from aws_ssm_bridge import SsmError

try:
    result = await manager.run_command(target, "uptime")
except SsmError as exc:
    cause = exc.failure
    print(cause.operation, cause.category, cause.code)
    if cause.cleanup:
        print("Release failed", cause.cleanup.code)
```

A missing service code is `None`. Once the command opens, inspect
`result.failure` and `result.cleanup_error`. Classification never authorizes
automatic replay.

## Concurrency

Reuse one manager. Bound the number of simultaneous sessions and check each
result before consuming its bytes.

```python
slots = asyncio.Semaphore(8)

async def run_on(target):
    async with slots:
        return await manager.run_command(target, "uptime")

results = await asyncio.gather(*(run_on(t) for t in targets), return_exceptions=True)
```

## Signals and the event loop

Forwarding the local terminal size means handling `SIGWINCH`. Install the handler
with **`loop.add_signal_handler`**, not `signal.signal`:

```python
import asyncio, os, signal

async def track_terminal_size(session):
    loop = asyncio.get_running_loop()
    sizes = asyncio.Queue()
    loop.add_signal_handler(signal.SIGWINCH, lambda: sizes.put_nowait(os.get_terminal_size()))

    while True:
        size = await sizes.get()
        await session.send_terminal_size(size.columns, size.lines)
```

With `signal.signal`, the handler runs but the coroutine waiting on the queue
does not wake: `Queue.put_nowait` resumes its waiter through `loop.call_soon`,
which does not write to the loop's self-pipe. The loop stays blocked in
`select()` until something unrelated wakes it — in a session, the next chunk of
output. The symptom is a resize that applies only when the remote next prints.
`add_signal_handler` installs a wakeup file descriptor, so the signal itself
breaks the `select()`.

If you must keep `signal.signal`, wake the loop explicitly:

```python
signal.signal(
    signal.SIGWINCH,
    lambda *_: loop.call_soon_threadsafe(sizes.put_nowait, os.get_terminal_size()),
)
```

`add_signal_handler` is Unix-only, which is no loss — `SIGWINCH` is too.

**Resizes queue behind pending data.** `send` and `send_terminal_size` share one
ordered command channel, and a large `send` is split into `payload_chunk_size`
messages, so a resize issued during a bulk transfer is delivered after it.

## Logging

```python
from aws_ssm_bridge import configure_logging

configure_logging("debug")   # off, error, warn, info, debug, trace
```

Writes to stderr. `RUST_LOG` still applies and takes precedence. The global
subscriber installs once per process; later calls are ignored.


## Type checking

The package ships `py.typed` and full stubs, so mypy and pyright see real types:

```python
from aws_ssm_bridge import Session, SessionManager

async def open_shell(manager: SessionManager, target: str) -> Session:
    return await manager.start_session(target)
```


## Examples

| File | |
|:---|:---|
| [`shell.py`](https://github.com/hupe1980/aws-ssm-bridge/blob/main/python_examples/shell.py) | Run a command and print the output |
| [`interactive.py`](https://github.com/hupe1980/aws-ssm-bridge/blob/main/python_examples/interactive.py) | Full interactive shell |
| [`port_forward.py`](https://github.com/hupe1980/aws-ssm-bridge/blob/main/python_examples/port_forward.py) | TCP tunnel |
| [`fleet.py`](https://github.com/hupe1980/aws-ssm-bridge/blob/main/python_examples/fleet.py) | One command across many instances |
