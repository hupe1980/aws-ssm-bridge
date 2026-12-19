"""Exercise the installed Python wheel against an in-process fake SSM API."""

import asyncio
import inspect
import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import aws_ssm_bridge as bridge


class MockSSM(BaseHTTPRequestHandler):
    def do_POST(self):
        action = self.headers["X-Amz-Target"].split(".")[-1]
        self.server.calls.append(action)
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.requests.append(request)
        if action == "StartSession":
            self.send_response(200)
            result = dict(SessionId="mock", TokenValue="TOKEN_CANARY",
                          StreamUrl="ws://127.0.0.1:1/?secret=URL_CANARY")
        else:
            self.send_response(403)
            result = {"__type": "AccessDeniedException", "message": "PEER_CANARY"}
        self.send_header("Content-Type", "application/x-amz-json-1.1")
        self.end_headers()
        self.wfile.write(json.dumps(result).encode())


async def check():
    for name in bridge.__all__:
        assert hasattr(bridge, name), name
    for func in [bridge.SessionManager.run_command, bridge.run_command]:
        params = inspect.signature(func).parameters
        assert params["document_name"].default is None
        assert params["max_bytes"].default == 8388608
        assert params["timeout"].default == 30
        assert params["require_encryption"].default is False
    for name in ("output", "exit_code", "outcome", "success", "failure", "cleanup_error"):
        assert hasattr(bridge.CommandResult, name), name
    manager = await bridge.SessionManager.new(region="us-east-1")
    for index in range(REQUESTS):
        run = bridge.run_command if index == 1 else manager.run_command
        try:
            await run(f"i-mock-{index}", "COMMAND_CANARY",
                      document_name="Team-Command" if index else None)
        except bridge.SsmError as exc:
            assert "CANARY" not in repr(exc)
            assert "TerminateSession" in str(exc) and "AccessDenied" in str(exc), exc
            assert "check IAM" in str(exc) and "wss" in str(exc), exc
            assert "release also failed" in str(exc), exc
        else:
            raise AssertionError("an untrusted endpoint must be refused")


REQUESTS = 1000 if "--stress" in sys.argv else 3


if __name__ == "__main__":
    # Capture Rust tracing at the file-descriptor level, including background tasks.
    if "--child" not in sys.argv:
        run = subprocess.run([sys.executable, __file__, "--child", *sys.argv[1:]], capture_output=True,
                             env=dict(os.environ, RUST_LOG="aws_ssm_bridge=trace"), timeout=120)
        assert b"CANARY" not in run.stdout + run.stderr, "sensitive marker in diagnostics"
        assert run.returncode == 0, run.stderr
        assert b"starting SSM session" in run.stderr, "missing trace capture"
        sys.exit(0)

    bridge.configure_logging()
    with HTTPServer(("127.0.0.1", 0), MockSSM) as server:
        server.calls, server.requests = [], []
        os.environ.update(AWS_EC2_METADATA_DISABLED="true", AWS_REGION="us-east-1",
                          AWS_ACCESS_KEY_ID="EXAMPLE", AWS_SECRET_ACCESS_KEY="synthetic",
                          AWS_CONFIG_FILE=os.devnull, AWS_SHARED_CREDENTIALS_FILE=os.devnull,
                          AWS_IGNORE_CONFIGURED_ENDPOINT_URLS="false",
                          AWS_ENDPOINT_URL_SSM="http://127.0.0.1:%d" % server.server_port)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            asyncio.run(check())
            assert server.calls == ["StartSession", "TerminateSession"] * REQUESTS
            assert len({r["Target"] for r in server.requests[::2]}) == REQUESTS
            assert server.requests[0]["DocumentName"] == "AWS-StartNonInteractiveCommand"
            assert server.requests[0]["Parameters"]["separateOutputStream"] == ["true"]
            for request in server.requests[2::2]:
                assert request["DocumentName"] == "Team-Command"
                assert request["Parameters"] == {"command": ["COMMAND_CANARY"]}
            assert server.requests[1]["SessionId"] == "mock"
        finally:
            server.shutdown()
