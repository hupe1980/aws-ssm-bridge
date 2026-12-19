"""Measure the offline smux echo workload. See benches/README.md."""

import argparse
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import sys
from pathlib import Path


def build():
    output = subprocess.check_output([
        "cargo", "test", "--test", "performance", "--release", "--no-run",
        "--locked", "--offline", "--message-format=json",
    ], text=True)
    for line in output.splitlines():
        artifact = json.loads(line)
        if artifact.get("target", {}).get("name") == "performance" and artifact.get("executable"):
            return Path(artifact["executable"])
    raise RuntimeError("cargo did not return the performance test executable")


def trial(executable, samples, streams):
    env = dict(os.environ, SSM_PERF_SAMPLES=str(samples), SSM_PERF_STREAMS=str(streams))
    with subprocess.Popen([executable, "--exact", "mixed_traffic", "--nocapture"],
                          stdout=subprocess.PIPE, text=True, env=env) as process:
        output = process.stdout.read()
        cpu, rss = None, None
        if hasattr(os, "wait4"):
            _, status, usage = os.wait4(process.pid, 0)
            process.returncode = status
            cpu = usage.ru_utime + usage.ru_stime
            if sys.platform in ("darwin", "linux"):
                rss = usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024)
        if process.wait():
            raise SystemExit("trial failed, comparison invalid\n" + output)
    row = json.loads(next(line[5:] for line in output.splitlines() if line.startswith("PERF ")))
    return dict(row, cpu_seconds=cpu, peak_rss_bytes=rss)


TIMINGS = ("ready_ns", "first_echo_ns", "p50_ns", "p95_ns", "p99_ns", "goodput_Bps")
RESOURCES = ("peak_rss_bytes", "cpu_seconds", "peak_queued_bytes")


def validate_trial(row):
    for key in TIMINGS + RESOURCES:
        value = row.get(key)
        if value is None and key in RESOURCES:
            continue
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ValueError(f"invalid trial metric {key}")
    if not row["p50_ns"] <= row["p95_ns"] <= row["p99_ns"]:
        raise ValueError("invalid trial, percentiles out of order")
    for key, expected in (("losses", 0), ("cleanup_failures", 0),
                          ("refused", 0), ("planned_evictions", 1)):
        if type(row.get(key)) is not int or row[key] != expected:
            raise ValueError(f"invalid trial counter {key}")


def within_threshold(change):
    return abs(change) <= 0.1 or math.isclose(abs(change), 0.1, rel_tol=1e-12)


def compare(baseline, candidate):
    """Use matched pairs. Require consistent direction and magnitude."""
    for row in baseline["trials"] + candidate["trials"]:
        validate_trial(row)
    rows = candidate["trials"]
    if (baseline["settings"] != candidate["settings"]
            or len(rows) != len(baseline["trials"]) or len(rows) < 5):
        return {"verdict": "inconclusive", "reason": "unmatched conditions or trial counts"}
    changes = {}
    for key in TIMINGS + RESOURCES:
        pairs = [(old.get(key), new.get(key)) for old, new in zip(baseline["trials"], rows)]
        if any(not a or not b for a, b in pairs):
            changes[key] = {"verdict": "unavailable"}
            continue
        # Subtract first to avoid converting an exact 110/100 boundary
        # into 0.10000000000000009.
        deltas = [(b - a) / a for a, b in pairs]
        median = statistics.median(deltas)
        direction = -1 if key == "goodput_Bps" else 1
        # Consistent direction can be misleading on a busy machine. Reject
        # comparisons when either build's variation exceeds our effect threshold.
        noisy = any(statistics.stdev(values) > 0.1 * statistics.mean(values)
                    for values in zip(*pairs))
        required = math.ceil(0.8 * len(rows))
        if noisy:
            verdict = "inconclusive"
        elif not within_threshold(median) and sum(d * median > 0 for d in deltas) >= required:
            verdict = "regression" if direction * median > 0 else "improvement"
        elif sum(within_threshold(d) for d in deltas) >= required:
            verdict = "stable"
        else:
            verdict = "inconclusive"
        changes[key] = {"median_change_pct": round(100 * median, 2), "verdict": verdict}
    return changes


def controls():
    """Inject latency into the recorded metric, never the transport."""
    for seed in range(10):
        rows = [dict(ready_ns=5, first_echo_ns=6, p50_ns=25, p99_ns=300, refused=0, p95_ns=100 + (i + seed) % 7, goodput_Bps=100,
                     cpu_seconds=None, peak_rss_bytes=None, losses=0,
                     planned_evictions=1, cleanup_failures=0) for i in range(5)]
        baseline = {"settings": {}, "trials": rows}

        def verdict(factors):
            changed = [dict(row, p95_ns=row["p95_ns"] * k)
                       for k, row in zip(factors, rows)]
            return compare(baseline, {"settings": {}, "trials": changed})["p95_ns"]["verdict"]

        assert verdict([1.1] * 5) == "stable"
        assert verdict([0.9] * 5) == "stable"
        assert verdict([1.101] * 5) == "regression"
        assert verdict([0.899] * 5) == "improvement"
        for key, value in (("losses", 1), ("p95_ns", float("nan")), ("goodput_Bps", -1),
                           ("p99_ns", float("inf")), ("refused", 1), ("p50_ns", None)):
            broken = [dict(rows[0], **{key: value})] + rows[1:]
            try:
                compare({"settings": {"other": True}, "trials": broken}, baseline)
            except ValueError:
                pass
            else:
                raise AssertionError(f"accepted invalid {key}")
        assert verdict([1.2] * 5) == "regression"
        assert verdict([1] * 5) == "stable"
        assert verdict([1.2, 0.8, 1, 0.8, 1.2]) == "inconclusive"
        assert verdict([1.2, 1.2, 1.2, 2, 1.2]) == "inconclusive"
    print("10 synthetic controls each passed for +20% latency, unchanged and noisy pairs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trials", type=int, default=5)
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--streams", type=int, default=1, help="concurrent bulk streams")
    parser.add_argument("--baseline", type=Path, help="compare against a saved JSON report")
    parser.add_argument("--check-controls", action="store_true",
                        help="check the comparison logic with deterministic synthetic trials")
    args = parser.parse_args()
    if args.check_controls:
        controls()
        return
    if args.trials < 5 or not 1 <= args.streams <= 32 or not 1 <= args.samples <= 100_000:
        parser.error("use at least 5 trials, 1–32 streams, and 1–100000 samples")
    executable = build()
    report = {
        "settings": {
            "workload": "smux-echo-v1", "network": "loopback, no added delay",
            "os": platform.platform(), "arch": platform.machine(),
            "cpu": platform.processor(), "cores": os.cpu_count(),
            "rustc": subprocess.check_output(["rustc", "-V"], text=True).strip(),
            "samples": args.samples, "bulk_streams": args.streams,
        },
        "lock_sha256": hashlib.sha256(Path("Cargo.lock").read_bytes()).hexdigest(),
        "binary_sha256": hashlib.sha256(executable.read_bytes()).hexdigest(),
        "trials": [trial(executable, args.samples, args.streams) for _ in range(args.trials)],
    }
    for row in report["trials"]:
        validate_trial(row)
    if args.baseline:
        report["comparison"] = compare(json.loads(args.baseline.read_text()), report)
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
