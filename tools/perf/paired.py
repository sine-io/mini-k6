#!/usr/bin/env python3
"""Collect Linux benchmark samples and calculate the gates in docs/performance.md."""
import argparse
import hashlib
import json
import math
import os
import platform
import random
import statistics
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

NATIVE_JS = Path(__file__).with_name("native.js").resolve()
PAIRS = 12
CRITICAL = 1.796  # one-sided 95% t bound, 11 degrees of freedom


def save(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def stats(origin):
    with urlopen(origin + "/stats", timeout=5) as reply:
        return json.load(reply)


def plan(args):
    order = ["AB", "BA"] * (PAIRS // 2)
    random.Random(args.seed).shuffle(order)
    if not 1 <= args.vus <= args.iterations or args.iterations < 2:
        raise ValueError("require at least two iterations and 1 <= VUs <= iterations")
    bins = {}
    for key, path in (("A", args.native), ("B", args.mini)):
        bins[key] = {"path": str(path.resolve(strict=True)),
                     "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    version = subprocess.check_output([bins["A"]["path"], "version"], text=True).strip()
    if not version.startswith("k6 v2.4.0 "):
        raise ValueError("reference binary must be k6 v2.4.0")
    bins["A"]["version"] = version
    bins["A"]["script_sha256"] = hashlib.sha256(NATIVE_JS.read_bytes()).hexdigest()
    args.dir.mkdir()
    save(args.dir / "plan.json", dict(order=order, seed=args.seed, binaries=bins,
         fixture=args.fixture.rstrip("/"), vus=args.vus, iterations=args.iterations,
         scenario=args.scenario, host=platform.node(), kernel=platform.release(),
         gomaxprocs=os.environ.get("GOMAXPROCS"), python=platform.python_version()))
    for i, engines in enumerate(order, 1):
        print(f"{i:02d} {engines[0]} {engines[1]}")


def collect(args, p):
    before = stats(p["fixture"])
    if before["completed_requests"] or before["run"] != args.run_id:
        raise ValueError("fixture must be fresh and its --run must match --run-id")
    if platform.system() != "Linux" or platform.node() != p["host"] or os.getenv("GOMAXPROCS") != p["gomaxprocs"]:
        raise ValueError("use the same Linux generator and GOMAXPROCS as the plan")
    exe = p["binaries"][args.engine]
    if hashlib.sha256(Path(exe["path"]).read_bytes()).hexdigest() != exe["sha256"]:
        raise ValueError("binary SHA256 differs from the frozen plan")
    if args.engine == "A" and hashlib.sha256(NATIVE_JS.read_bytes()).hexdigest() != exe["script_sha256"]:
        raise ValueError("native reference workload differs from the frozen plan")
    out = args.dir / f"{args.pair:02d}-{args.engine}"
    out.mkdir()
    url = p["fixture"] + "/bench"
    env = dict(os.environ, LC_ALL="C", VUS=str(p["vus"]), ITERS=str(p["iterations"]), TARGET_URL=url)
    if args.engine == "A":
        cmd = [exe["path"], "run", "--quiet", "--no-usage-report", "--summary-export",
               "native-summary.json", str(NATIVE_JS)]
    else:
        cmd = [exe["path"], "run", "--url", url, "--vus", env["VUS"], "--iterations", env["ITERS"]]
    cmd = [str(args.gnu_time.resolve(strict=True)), "-o", "resources.tsv",
           "-f", "%U\t%S\t%M", "--", *cmd]
    save(out / "command.json", cmd)
    start = time.time_ns()
    with (out / "stdout.log").open("w") as stdout, (out / "stderr.log").open("w") as stderr:
        proc = subprocess.run(cmd, cwd=out, env=env, stdout=stdout, stderr=stderr, timeout=660)
    after = stats(p["fixture"])
    save(out / "target.json", after)
    proc.check_returncode()
    if args.engine == "A":
        m = json.loads((out / "native-summary.json").read_text())["metrics"]
        req, iters = m["http_reqs"]["count"], m["iterations"]["count"]
        failed, p95 = m["http_req_failed"]["passes"], m["http_req_duration"]["p(95)"]
    else:
        m = json.loads((out / "stdout.log").read_text())
        if m["status"] != "completed":
            raise ValueError("candidate did not complete")
        req, iters = m["http_reqs"], m["iterations"]
        failed, p95 = m["failed_requests"], m["http_req_duration_p95_ms"]
    if (after["run"] != args.run_id or req != iters or req != p["iterations"]
            or req != after["completed_requests"] or failed != after["responses_503"]
            or failed != args.failures or after["invalid_requests"] or after["write_errors"]):
        raise ValueError("failed fixture/engine count or failure reconciliation; raw files retained")
    user_s, sys_s, rss_kib = (out / "resources.tsv").read_text().split()
    seconds = after["completion_window_ns"] / 1e9
    row = dict(started_ns=start, run=args.run_id, seconds=seconds, failures=failed, requests=req,
               throughput=(req-1)/seconds, p95_ms=p95,
               cpu_s_per_1000=(float(user_s) + float(sys_s))*1000/req, rss_kib=int(rss_kib))
    save(out / "sample.json", row)
    print(json.dumps(row))


def compare(args, p):
    pairs = []
    seen = set()
    last_start = 0
    for i, order in enumerate(p["order"], 1):
        a, b = (json.loads((args.dir / f"{i:02d}-{e}" / "sample.json").read_text()) for e in "AB")
        if min(a["started_ns"], b["started_ns"]) <= last_start or (a["started_ns"] < b["started_ns"]) != (order == "AB"):
            raise ValueError(f"pair {i} did not follow the frozen order")
        last_start = max(a["started_ns"], b["started_ns"])
        for r in (a, b):
            if r["seconds"] < 30 or r["failures"] or r["requests"] != p["iterations"] or r["run"] in seen:
                raise ValueError(f"pair {i} has insufficient duration, unmatched counts, failures or reused fixture")
            seen.add(r["run"])
        pairs.append((a, b))
    if len(pairs) != PAIRS or p["order"].count("AB") != PAIRS//2 or p["order"].count("BA") != PAIRS//2:
        raise ValueError("require 12 balanced pairs")
    gates = {"p95_ms": 1.05} if p["scenario"] == "normal" else {
        "throughput": 0.95, "cpu_s_per_1000": 1.10, "rss_kib": 1.10}
    result = {}
    for key, margin in gates.items():
        if any(not math.isfinite(row[key]) or row[key] <= 0 for pair in pairs for row in pair):
            raise ValueError(f"{key} requires positive finite measurements for every engine")
        ratios = [math.log(b[key] / a[key]) for a, b in pairs]
        mean = statistics.mean(ratios)
        error = CRITICAL * statistics.stdev(ratios) / math.sqrt(PAIRS)
        low, high = math.exp(mean-error), math.exp(mean+error)
        if key == "throughput":
            passed, regressed = low >= margin, high < margin
        else:
            passed, regressed = high <= margin, low > margin
        status = "passed" if passed else "regressed" if regressed else "inconclusive"
        if key == "p95_ms" and any(abs(b["throughput"]/a["throughput"]-1) > .05 for a, b in pairs):
            status = "inconclusive"
        result[key] = dict(ratio=math.exp(mean), lower=low, upper=high, margin=margin, gate=status)
    print(json.dumps(result, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    setup = sub.add_parser("plan")
    setup.add_argument("dir", type=Path)
    setup.add_argument("--native", type=Path, required=True)
    setup.add_argument("--mini", type=Path, required=True)
    setup.add_argument("--fixture", required=True, help="origin of an operator-started fleet-acceptance")
    setup.add_argument("--vus", type=int, required=True)
    setup.add_argument("--iterations", type=int, required=True)
    setup.add_argument("--scenario", choices=["normal", "capacity"], required=True)
    setup.add_argument("--seed", type=int, required=True)
    run = sub.add_parser("collect")
    run.add_argument("dir", type=Path)
    run.add_argument("pair", type=int, choices=range(1, PAIRS+1))
    run.add_argument("engine", choices=["A", "B"])
    run.add_argument("--gnu-time", type=Path, default=Path("/usr/bin/time"))
    run.add_argument("--run-id", required=True, help="unique label for this fresh fixture")
    run.add_argument("--failures", type=int, default=0, help="expected 503 count for correctness smoke")
    sub.add_parser("compare").add_argument("dir", type=Path)
    args = parser.parse_args()
    if args.action == "plan":
        plan(args)
    else:
        p = json.loads((args.dir / "plan.json").read_text())
        (collect if args.action == "collect" else compare)(args, p)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, ZeroDivisionError, subprocess.SubprocessError) as exc:
        sys.exit(str(exc))
