"""Async Python bindings for the AWS Systems Manager Session Manager protocol.

Open sessions, stream bytes and forward ports from Python, without the
`session-manager-plugin` binary or a subprocess.

    import asyncio
    from aws_ssm_bridge import SessionManager

    async def main():
        manager = await SessionManager.new()
        result = await manager.run_command("i-0123456789abcdef0", "uname -a")
        print(result.outcome, result.exit_code, result.output)

    asyncio.run(main())

Send ``\\r``, not ``\\n``, for Enter: a remote pty maps carriage return to
newline, but Windows shells behind winpty do not accept a bare line feed.

Credentials come from the standard AWS chain -- environment variables,
``~/.aws/config``, SSO, or instance metadata.
"""

# The wheel is abi3-py38, so `str | None` in a signature would raise at import
# time on Python 3.8 and 3.9. Deferring annotation evaluation keeps the modern
# spelling working everywhere.
from __future__ import annotations

from contextlib import asynccontextmanager

from ._internal import (
    CommandChunk,
    CommandStream,
    Failure,
    ForwardSnapshot,
    CommandResult,
    InteractiveShell,
    OutputStream,
    PortForwarder,
    Session,
    SessionManager,
    SsmAwsError,
    SsmClosedError,
    SsmCryptoError,
    SsmError,
    SsmProtocolError,
    SsmTimeoutError,
    SsmTransportError,
    __version__,
    configure_logging,
)

__all__ = [
    "CommandChunk",
    "CommandStream",
    "Failure",
    "ForwardSnapshot",
    "forward_port",
    "CommandResult",
    "SessionManager",
    "Session",
    "OutputStream",
    "PortForwarder",
    "InteractiveShell",
    "configure_logging",
    "connect",
    "run_command",
    "SsmError",
    "SsmAwsError",
    "SsmProtocolError",
    "SsmTransportError",
    "SsmClosedError",
    "SsmCryptoError",
    "SsmTimeoutError",
    "__version__",
]


async def connect(target: str, *, region: str | None = None, reason: str | None = None,
                  require_encryption: bool = False) -> Session:
    """Open a shell session in one call.

    Convenient for scripts. Starting several sessions? Build one
    :class:`SessionManager` and reuse it, so they share a connection pool and
    credential cache.

    The returned session is *not* waited on; call ``await session.wait_ready()``
    or use it as an async context manager before sending.
    """
    manager = await SessionManager.new(region=region)
    return await manager.start_session(target, reason=reason, require_encryption=require_encryption)


async def run_command(
    target: str,
    command: str,
    *,
    region: str | None = None,
    timeout: float = 30.0,
    max_bytes: int = 8_388_608,
    require_encryption: bool = False,
    document_name: str | None = None,
) -> CommandResult:
    """Capture a bounded prefix and a separate completion and cleanup outcome.

    The deadline includes manager creation. Startup failures raise. After opening,
    partial bytes remain available on timeout. Cancellation propagates and
    schedules best-effort remote cleanup. No commands are replayed.
    """
    import asyncio
    import math

    if not math.isfinite(timeout) or timeout <= 0 or max_bytes < 0:
        raise ValueError("timeout must be positive and finite and max_bytes non-negative")
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    try:
        manager = await asyncio.wait_for(SessionManager.new(region=region), timeout)
    except asyncio.TimeoutError as error:
        raise SsmTimeoutError("timeout creating the session manager") from error
    remaining = deadline - loop.time()
    if remaining <= 0:
        raise SsmTimeoutError("timeout creating the session manager")
    return await manager.run_command(
        target, command, timeout=remaining, max_bytes=max_bytes,
        require_encryption=require_encryption, document_name=document_name,
    )


@asynccontextmanager
async def forward_port(manager: SessionManager, target: str, remote_port: int, *,
                       local_addr: str = "127.0.0.1:0", require_encryption: bool = False):
    """Own a reconnecting listener. Replace application sockets on generation change."""
    import asyncio

    route = await PortForwarder.bind(local_addr)
    task = route.forward_reconnecting(manager, target, remote_port,
                                      require_encryption=require_encryption)
    try:
        current = route.snapshot
        while current.state not in ("accepting", "stopped"):
            current = await route.changed(current)
        if current.state == "stopped":
            await task
            raise SsmClosedError("listener stopped before readiness")
        yield route
    finally:
        route.stop()
        await asyncio.shield(task)
