# Measuring session performance

Run `cargo fetch --locked` once with network access. From the repository root,
use Python 3.8+ and the same Rust toolchain, machine, power mode and system
load for both builds. Save reports outside the working tree.

```sh
just perf > /tmp/bridge-before.json
# After changing the implementation
just perf --baseline /tmp/bridge-before.json > /tmp/bridge-after.json
```

Without Just, run `python3 scripts/performance.py` with the same arguments.
The runner builds with `cargo test --release --no-run --locked --offline`
and runs five fresh processes by default. It requires no credentials. Compare
only builds containing the same harness. The JSON includes executable and
lockfile hashes, toolchain, system, settings, per-process results and, when
requested, a comparison.

## Workload

A local WebSocket mock acknowledges real protocol messages and echoes smux v1
data. Its first stream receives 300 small frames while stalled. The run requires
exactly one eviction and continuous healthy sibling progress. The first
one-byte response measures startup under that flood. Ten warmup echoes and
a binary boundary check precede the timed rounds. Each round exchanges one
byte and an 8 KiB transfer per bulk stream concurrently. Every reply must
match, including the final stream tail. A stalled run, wrong byte, unexpected
loss or cleanup failure stops the command before a speed comparison.

- `--streams 8` exercises eight bulk streams alongside the probe and stalled
  stream. Sweep 1, 8 and 32. The reported stream count includes all three roles.
- `--samples 1000` gives a deeper p99 sample than the default 100. Use
  `--trials 10` to repeat the run. Each trial has a 120-second watchdog.
- Readiness starts at local attach. First echo latency and p50/p95/p99 are
  nanoseconds. Goodput is verified bulk bytes per second, counted once per
  round trip. It includes local validation cost. CPU seconds and peak resident
  bytes cover the entire trial process, including the mock and warmup.
  `peak_queued_bytes` tracks the session budget separately. Every trial
  requires all queue charges to be released at teardown. A null
  value means the platform cannot supply that counter.
- The mock has no artificial network delay and shares the test runtime. The
  reported results exclude AWS, TLS, a separate local forwarding listener
  and live shell behavior. Run `cargo bench --locked --bench throughput` for
  isolated framing and acknowledgement measurements.

## Interpreting a comparison

The comparator checks startup, first echo, p50, p95, p99, goodput, CPU,
peak resident memory and peak queued bytes. It rejects missing timings,
nonfinite values, invalid percentile order, failed cleanup, pressure refusals
and unexpected losses before checking whether settings match. Exactly 10%
change is inside the stability band.

Pair trials by position. A median change exceeding 10% needs at least 80% of
pairs agreeing in direction. If either build’s sample standard deviation
exceeds 10% of its mean, that metric is inconclusive. Higher goodput is better. Lower latency, CPU and
memory are better. Small consistent changes are stable. Repeat inconclusive
or noisy comparisons and alternate build order before drawing conclusions.
Use the same arguments for both runs. The runner rejects incompatible
settings or fewer than five matched pairs as inconclusive.

`just perf --check-controls` exercises the comparison logic with unchanged,
20% slower and noisy synthetic latency data. It evaluates classification only.
The regular test suite runs a short correctness workload without timing gates.

## Command capture

Run `cargo test --release --locked --test performance command_capture -- --ignored --nocapture`.
Each process checks 1,000 loopback captures of 4 KiB, explicit status and one
release per session. The two values after `COMMAND` are p95 first byte in
nanoseconds and total payload bytes per second including setup and cleanup.
Each batch opens 1,000 sessions. Space repeated batches to limit TCP port churn.
Use identical fixtures and the `ssm_command_first_byte_seconds` histogram in
both builds. Alternate build order over five pairs on an idle host. Reject
runs with a missing sample or incorrect bytes. Treat variation above 10% as
inconclusive.
