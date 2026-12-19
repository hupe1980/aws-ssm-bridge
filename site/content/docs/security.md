+++
title = "Security"
description = "How aws-ssm-bridge handles AWS credentials, validates endpoints, checks message integrity, enforces KMS encryption and limits memory."
weight = 4

[extra]
search_title = "SSM permissions, endpoint checks and KMS"
+++

## Trust boundaries

- **Authentication** is SigV4 on `ssm:StartSession`, plus the short-lived token
  the API returns.
- **Authorisation** is IAM, including session-document conditions and the
  target's own instance profile.
- **Confidentiality in transit** is TLS to the Message Gateway.
- **Audit** is CloudTrail, plus optional S3/CloudWatch session logging.

## Credential handling

Treat the stream URL, token, command and remote output as sensitive.
The client sends the session token in the open message and uses zeroizing
buffers for token storage. Avoid recording WebSocket payloads or AWS SDK traces.

The bridge disables SDK retries for
[StartSession](https://docs.aws.amazon.com/systems-manager/latest/APIReference/API_StartSession.html).
If a response is lost, the command may already be running. Reconcile remote
state before issuing another command. Cancellation keeps a pending request
alive until its deadline so a late session ID can be released. A response
that never arrives leaves the remote outcome unknown.

Managed connections sign the upgrade with SigV4 over `ssmmessages`.
Presigned URLs and broker attachments skip ambient signing. See
[upgrade signing](@/docs/protocol.md#signing-the-upgrade).

## Endpoint validation

By default, the data channel accepts these AWS SSM Messages endpoint forms.

```text
wss://ssmmessages.<region>.amazonaws.com/…
wss://ssmmessages-fips.<region>.amazonaws.com/…
wss://ssmmessages.<region>.amazonaws.com.cn/…
wss://vpce-….ssmmessages.<region>.vpce.amazonaws.com/…     ← PrivateLink
```

The service name must occupy a full DNS label in an approved hostname.
The client rejects lookalike domains before sending the token.

Production URLs require WSS on port 443 without user information or fragments.
`EndpointPolicy::AllowAny` disables the origin check and ambient upgrade signing.
It still sends the supplied token. Use synthetic credentials and local peers only.

## Message integrity

The client verifies the SHA-256 digest of nonempty payloads before delivery.
The digest excludes the header. TLS provides transport authentication.
Empty payloads and publication controls are exempt from digest checks.

## Session encryption

When the account's Session Manager preferences require it, payloads are
encrypted end-to-end with AES-256-GCM under a KMS-derived data key, so the
Message Gateway carries only ciphertext. See
[the protocol page](@/docs/protocol.md#session-encryption) for the key agreement.

The important property is what happens when it *cannot* be done:

> [!IMPORTANT]
> A client that cannot negotiate encryption **fails the handshake**. It never
> silently downgrades to plaintext. An account that mandated encrypted sessions
> must not end up with an unencrypted one because a client was built without a
> feature flag.

Set `require_encryption` to reject a missing encryption action as well.
A protected channel must finish challenge verification and negotiation before
publishing user data. With the KMS feature, `Session::attach_with_kms` takes
an explicit client. The broker retains responsibility for AWS termination.
A resumed key retains its sending allowance of 2³² encryptions.

## Resource limits

A malfunctioning or hostile peer should not be able to exhaust the client.

| Limit | Value | Purpose |
|:---|:---|:---|
| Max message payload | 10 MiB | A declared length is checked *before* allocating |
| Reorder buffer | 10 000 messages | Bounded; a full buffer stops acknowledging so the agent backs off |
| Unacknowledged buffer | 10 000 messages | Bounded; a full buffer applies backpressure to the caller |
| Queued data | 64 MiB per session | Shared by pending writes, retries, reordering, forwarding queues and output. Control messages have independent count limits. |
| Reader bytes | 16 MiB | Slow subscribers are evicted. |
| Output subscriber queue | 8192 messages | A subscriber that overflows is evicted, not the session |
| Forwarded connections | 100, configurable | Excess connections are refused rather than queued |
| Idle deadline | 120 s | A silent connection is closed rather than held open |

These are queue budgets. Socket and TLS buffers, in-progress frames, allocation
overhead, returned bytes, command capture and the reconnect wrapper have separate
lifetimes. Do not treat the limits as a process memory ceiling.

Bounded queues apply backpressure. Dropping unacknowledged stream data can
trigger repeated retransmission.

## Memory safety

`unsafe_code = "forbid"` in `[lints.rust]`, so any `unsafe` block fails the build
rather than merely warning. There is none anywhere, including in the Python
bindings.

The parsers that touch network bytes are fuzzed:

```sh
cargo fuzz run fuzz_binary_protocol   # the 120-byte header parser
cargo fuzz run fuzz_handshake         # agent handshake JSON
cargo fuzz run fuzz_acknowledge       # acknowledgement payloads
cargo fuzz run fuzz_smux              # multiplexed stream frames
```

## Security boundaries

Session encryption cannot protect against a compromised target or local
process. The gateway can observe traffic timing and sizes. A responsive
WebSocket does not prove that the remote application is making progress.

## Deployment checks

- Limit `ssm:StartSession` to the required targets and documents.
- Use CloudTrail for API activity. [Session logging](https://docs.aws.amazon.com/systems-manager/latest/userguide/session-manager-logging.html) excludes SSH and port forwarding.
- For KMS encryption, grant `kms:GenerateDataKey` to callers and `kms:Decrypt` to the managed node.
- Bind forwarding listeners to loopback unless other hosts need access.

## Reporting a vulnerability

Open a [security advisory](https://github.com/hupe1980/aws-ssm-bridge/security/advisories/new)
rather than a public issue.
