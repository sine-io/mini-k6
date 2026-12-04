#!/usr/bin/env bash
# Run from the repository root after building sun, flowers and fleet-acceptance.
set -euo pipefail
umask 077
if [[ $# != 2 ]]; then
  echo "usage: $0 BINARY_DIRECTORY NEW_RESULTS_DIRECTORY" >&2
  exit 2
fi
bin=$(cd "$1" && pwd)
results=$2
mkdir "$results"  # Preserve earlier evidence.
source "$(dirname "$0")/local-checkout.sh"
start_checkout_fleet -delay 50ms -fail-at 100

"$bin/sun" run --sun "$sun_url" --nodes a,b --vus 4 --executor constant-vus --duration 30s \
  --scenario checkout --scenario-version v1 --max-iterations 10000 \
  --threshold 'http_req_duration=p(95)<=250' --threshold 'http_req_failed=rate<0.01' \
  >"$results/submitted.json"
collect_checkout_report
jq -e --slurpfile target "$results/target.json" --arg label "$label" '
  $target[0] as $s | .totals as $t |
  .status == "completed" and .complete and
  (.plan | .executor == "constant-vus" and .duration == "30s" and .vus == 4 and
    .scenario == "checkout" and .scenario_version == "v1" and .max_iterations == 10000) and
  ([.nodes[].node] | sort == ["a","b"]) and
  all(.nodes[]; .status == "completed" and .complete and .allocated_vus == 2 and
    .http_reqs == .iterations and .iterations > 0) and
  ([.nodes[].iterations] | add == $t.iterations) and
  $s.run == $label and $s.peak_concurrent_requests == 4 and
  $s.completion_window_ns >= 29000000000 and
  $s.invalid_requests == 0 and $s.write_errors == 0 and
  $s.responses_503 == 1 and $s.completed_requests == $t.http_reqs and
  ($t | .http_reqs == .iterations and .rate_samples == .http_reqs and
    .failed_requests == 1 and .http_req_failed == (1/.http_reqs) and
    (.http_req_duration_p95_ms >= 0 and .http_req_duration_p95_ms <= 250)) and
  (.thresholds | length == 2 and all(.[]; .status == "passed"))
' "$results/report.json" >/dev/null || { echo "acceptance failed, compare $results/{report,target}.json" >&2; exit 1; }
jq '{id, status, totals, thresholds, nodes: [.nodes[] | {node, allocated_vus, iterations}]}' "$results/report.json"
echo "Passed. Report, target counts and logs: $results"
