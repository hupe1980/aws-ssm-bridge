+++
title = "Documentation"
description = "Choose a Rust or Python guide for AWS SSM sessions, command status, SSH-free tunnels, recovery and permissions."
sort_by = "weight"
template = "section.html"
page_template = "page.html"
+++

Choose the outcome you need.

| Task | Guide |
|---|---|
| Run a command and distinguish empty success from missing status | [Rust](@/docs/getting-started.md#your-first-session) · [Python](@/docs/python.md#quick-start) |
| Stream stdout and stderr | [Rust](@/docs/getting-started.md#stream-command-output-in-rust) · [Python](@/docs/python.md#stream-command-output-in-python) |
| Route TCP connections to a managed node | [Port forwarding](@/docs/getting-started.md#port-forwarding) |
| Recover a shell or listener after a disconnect | [Recovery](@/docs/getting-started.md#surviving-disconnects) |
| Pace starts and release ended sessions | [Session pools](@/docs/getting-started.md#many-instances-at-once) |
| Understand resource limits and encryption | [Security](@/docs/security.md) |
| Trace an interrupted capture | [Wire protocol](@/docs/protocol.md#terminal-integrity) · [Architecture](@/docs/architecture.md) |
| Investigate latency or memory | [Performance](@/docs/performance.md) |

## Do I need the AWS CLI plugin?

No. The Rust and Python clients open the data channel directly. For interactive
CLI use, install the [official plugin](https://github.com/aws/session-manager-plugin)
and run `aws ssm start-session`.

[Browse the Rust API](https://docs.rs/aws-ssm-bridge) or [read the Python reference](@/docs/python.md).
