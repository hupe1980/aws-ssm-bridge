# aws-ssm-bridge

Run commands, open shells and forward TCP ports through AWS Systems Manager
Session Manager from Rust or Python. The client runs inside Tokio or asyncio
without spawning the AWS CLI or installing `session-manager-plugin`.

[Getting started](https://hupe1980.github.io/aws-ssm-bridge/docs/getting-started/) · [Rust API](https://docs.rs/aws-ssm-bridge) · [Python API](https://hupe1980.github.io/aws-ssm-bridge/docs/python/) · [Security](https://hupe1980.github.io/aws-ssm-bridge/docs/security/)

## Install

```sh
# Rust 1.94.1+
cargo add aws-ssm-bridge@0.7
cargo add tokio --features rt-multi-thread,macros

# GIL-enabled CPython 3.8+
python -m pip install 'aws-ssm-bridge~=0.7.0'
```

Configure AWS credentials and a region. Use a managed node with SSM Agent
and grant `ssm:StartSession` on the node and document, plus `ssm:TerminateSession`
on your sessions. Replace the example ID with your own.

## Run a command

The examples request exit status with `separateOutputStream=true` on
`AWS-StartNonInteractiveCommand`. Check that the document
exists in your region. For a custom `NonInteractiveCommands` document with
a `command` parameter, set `CommandOptions.document_name` in Rust or pass
`document_name=` in Python.

### Rust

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

### Python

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

A successful result requires complete output, exit code zero and successful
cleanup. Without a status frame, the result is `UnknownExit` (`unknown_exit`
in Python). Check the remote state before retrying. Capture defaults to 8 MiB
and 30 seconds, plus bounded cleanup. Treat command text and output as sensitive.

## Sessions and tunnels

| Job | Entry point | Completion signal |
|---|---|---|
| Run one command | `SessionManager.run_command` in Python or `SessionManager::run_command` in Rust | Check success, status and cleanup before decoding bytes. |
| Process large output | `manager.stream_command` | Read labeled byte chunks in order, then check `finish()`. |
| Drive a shell | Rust `start_ready` or Python `async with await manager.start_session(...)` | Drain output and release the session when finished. |
| Keep a tunnel available | Rust `PortForwarder::forward_reconnecting` or Python `async with forward_port(...)` | Replace client sockets whenever the listener generation changes. |
| Control fleet load | Rust `SessionPool` and a shared `StartPacer` | Inspect live, pending and awaiting-release counts, then await shutdown. |

For setup errors, inspect Rust `error.failure()` or Python `exc.failure`.
Check `operation`, optional AWS `code` and any secondary `cleanup` cause.
A transient failure does not establish whether the remote command ran.

The first output reader receives buffered startup bytes. Check `lagged()`
after draining. Rust callers can await `closed()` and inspect `close_reason()`.
Call `terminate()` even after a transport failure to release the AWS session.

Recovery requires `ssm:ResumeSession`. Replacement starts a new process and
requires explicit opt-in. See [recovery and fleet management](https://hupe1980.github.io/aws-ssm-bridge/docs/getting-started/#surviving-disconnects).

## Rust features

Default features are `interactive` for terminal handling and `kms` for
session encryption. Set `require_encryption` to reject sessions without a
completed KMS handshake. Build Python wheels with maturin. For linked tests,
use `cargo test --features python` without `extension-module`.

## Examples

| Rust | |
|---|---|
| `cargo run --example shell -- i-… "uname -a"` | Send text to a shell and print the response |
| `cargo run --example interactive -- i-…` | Full interactive shell |
| `cargo run --example port_forward -- i-… 5432 127.0.0.1:15432` | TCP tunnel |
| `cargo run --example reconnecting -- i-…` | Survive a dropped connection |
| `cargo run --example fleet -- "uptime" i-… i-…` | One command, many instances |
| `cargo run --example metrics -- i-…` | Wire up the metrics hooks |

[Python examples](https://github.com/hupe1980/aws-ssm-bridge/tree/main/python_examples) · [Protocol](https://hupe1980.github.io/aws-ssm-bridge/docs/protocol/) · [Changelog](https://github.com/hupe1980/aws-ssm-bridge/blob/main/CHANGELOG.md)

## Development

Run `just check` for Rust checks and `just site` to preview the docs.
Use `just release-check` before tagging. The tag must match the Cargo version.
GitHub Actions uses trusted publishing for both registries. The crates.io
identity is bound to `release.yml` and the `crates-io` environment.

## Testing recovery

On a disposable POSIX managed node, the smoke test exercises signed sessions,
port forwarding and concurrent shells. The recovery test interrupts one
session three times and verifies the same shell state after each resume. It requires start, resume and terminate access.
Run it only with an authorized test profile. The default tests stay offline.

```sh
SSM_TARGET=i-… just live-smoke
SSM_RECOVERY_TARGET=i-… cargo test --locked --lib live_resume_three_times -- --ignored --nocapture
```

## License

Choose [MIT](https://github.com/hupe1980/aws-ssm-bridge/blob/main/LICENSE-MIT)
or [Apache-2.0](https://github.com/hupe1980/aws-ssm-bridge/blob/main/LICENSE-APACHE).
This independent project is unaffiliated with AWS.
