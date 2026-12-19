+++
title = "Performance"
description = "Measure local goodput, probe latency, memory and reader isolation before changing session limits."
weight = 6

[extra]
search_title = "Measure SSM latency, throughput and memory"
+++

## Command latency

Measure time to first output and end-to-end goodput against a local gateway.

```sh
cargo test --release --locked --test performance command_capture -- --ignored --nocapture
```

The `COMMAND` line reports p95 time to first data in nanoseconds and payload
bytes per second over 1,000 complete 4 KiB captures. To test bounded streaming
separately, run `cargo test --test command streaming_128_mib -- --ignored`.
Space repeated batches to allow local TCP ports to become available again.

## Forwarding under load

Fetch locked dependencies once. Run the same release workload before and
after a change, on the same host with the same toolchain and power settings.

```sh
cargo fetch --locked
just perf --check-controls
just perf --streams 8 --samples 1000 > /tmp/bridge-before.json
# Build the candidate in the same checkout.
just perf --streams 8 --samples 1000 --baseline /tmp/bridge-before.json > /tmp/bridge-after.json
```

Each of five processes exercises a local WebSocket peer. One stalled reader
must be evicted while healthy streams keep delivering exact bytes. Each round
pairs a one-byte latency probe with one 8 KiB transfer per bulk stream. The
runner counts useful bytes once per round trip. CPU and resident memory include
the peer. AWS, TLS and the local TCP listener are outside this measurement.

## Read the verdict

Check startup and first response separately from steady-state p50, p95 and
p99. Inspect goodput, CPU, peak queued bytes and resident memory together.
Missing timing data, corrupt replies, cleanup failures or unexpected loss
invalidate the comparison. Unavailable platform resource counters stay null.

A change beyond 10% needs agreement in direction from at least four of five
pairs. High variation yields an inconclusive verdict. Repeat on an idle
machine and reverse the build order. Keep the original result for comparison.

If queues grow, inspect [reader loss and delivery counters](@/docs/getting-started.md#reading-diagnostic-counters)
before increasing any [resource limit](@/docs/security.md#resource-limits).
