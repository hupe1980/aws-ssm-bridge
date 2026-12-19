+++
title = "Documentation"
description = "Guides for aws-ssm-bridge: getting started, architecture, the Session Manager wire protocol, the security model, and the Python API."
sort_by = "weight"
template = "section.html"
page_template = "page.html"
+++

Choose the outcome you need.

| Task | Guide |
|---|---|
| Run a command and distinguish empty success from missing status | [Rust](@/docs/getting-started.md#your-first-session) · [Python](@/docs/python.md#quick-start) |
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
