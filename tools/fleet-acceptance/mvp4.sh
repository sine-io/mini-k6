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
state=$(mktemp -d)
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  rm -rf "$state"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

sun_addr=127.0.0.1:${SUN_PORT:-19080}
fixture_addr=127.0.0.1:${FIXTURE_PORT:-17070}
sun_url=http://$sun_addr
fixture_url=http://$fixture_addr
token() { od -An -N24 -tx1 /dev/urandom | tr -d ' \n'; }
admin=$(token)
worker_a=$(token)
worker_b=$(token)
label=mvp4-$(token)
jq -n --arg admin "$admin" --arg a "$worker_a" --arg b "$worker_b" \
  '{admin:$admin,workers:{a:$a,b:$b}}' >"$state/auth.json"
jq -n --arg url "$fixture_url/checkout" \
  '{scenarios:{checkout:{url:$url,version:"v1",method:"POST",
  headers:{"Content-Type":"application/json","X-Test":"yes"},body:{sku:1}}}}' >"$state/scenarios.json"

"$bin/fleet-acceptance" -listen "$fixture_addr" -run "$label" -checkout -delay 50ms -fail-at 100 \
  >"$results/fixture.log" 2>&1 &
pids+=("$!")
"$bin/sun" serve --listen "$sun_addr" --credentials "$state/auth.json" --db "$state/history.db" \
  >"$results/sun.log" 2>&1 &
pids+=("$!")
for node in a b; do
  credential="worker_$node"
  MINIK6_TOKEN="${!credential}" "$bin/flowers" --sun "$sun_url" --node "$node" \
    --scenarios "$state/scenarios.json" --max-vus 2 --max-duration 35s --max-iterations 5000 \
    >"$results/$node.log" 2>&1 &
  pids+=("$!")
done
export MINIK6_TOKEN="$admin"
for ((i=0; i<100; i++)); do
  for pid in "${pids[@]}"; do kill -0 "$pid" || { echo "service exited, see $results" >&2; exit 1; }; done
  if curl -fsS --max-time 2 "$fixture_url/stats" 2>/dev/null |
       jq -e --arg label "$label" '.run == $label and .completed_requests == 0' >/dev/null &&
     curl -fsS --max-time 2 -H "Authorization: Bearer $admin" "$sun_url/v1/nodes" 2>/dev/null |
       jq -e 'length == 2 and all(.[]; .status == "online")' >/dev/null; then
    break
  fi
  sleep 0.1
done
((i < 100)) || { echo "fixture or nodes unavailable, see $results" >&2; exit 1; }

"$bin/sun" run --sun "$sun_url" --nodes a,b --vus 4 --executor constant-vus --duration 30s \
  --scenario checkout --scenario-version v1 --max-iterations 10000 \
  --threshold 'http_req_duration=p(95)<=250' --threshold 'http_req_failed=rate<0.01' \
  >"$results/submitted.json"
id=$(jq -er '.id' "$results/submitted.json")
for ((i=0; i<90; i++)); do
  "$bin/sun" status --sun "$sun_url" --id "$id" >"$results/report.json"
  case $(jq -r .status "$results/report.json") in
    completed|canceled|failed|incomplete|interrupted) break ;;
  esac
  sleep 1
done
curl -fsS --max-time 5 "$fixture_url/stats" >"$results/target.json"
curl -fsS --max-time 15 -H "Authorization: Bearer $admin" \
  "$sun_url/v1/runs/$id/report.html" >"$results/report.html"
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
