#!/usr/bin/env bash
# Run the same arrival-rate plan against a fast and a slow local HTTP fixture.
set -euo pipefail
umask 077
if [[ $# != 2 ]]; then
  echo "usage: $0 BINARY_DIRECTORY NEW_RESULTS_DIRECTORY" >&2
  exit 2
fi
bin=$(cd "$1" && pwd)
root=$2
mkdir "$root"
source "$(dirname "$0")/local-checkout.sh"

run_case() (
  name=$1
  delay=$2
  results="$root/$name"
  mkdir "$results"
  start_checkout_fleet -delay "$delay" -start-buckets 35
  "$bin/sun" run --sun "$sun_url" --nodes a,b --executor constant-arrival-rate \
    --rate 20 --time-unit 1s --duration 30s --pre-allocated-vus 2 --max-vus 2 \
    --scenario checkout --scenario-version v1 --max-iterations 1000 \
    --threshold 'dropped_iterations=count==0' --threshold 'http_req_failed=rate==0' \
    >"$results/submitted.json"
  collect_checkout_report

  jq -e --arg name "$name" --arg label "$label" --slurpfile target "$results/target.json" '
    $target[0] as $s | .totals as $t |
    .status == "completed" and .complete and
    (.plan | .executor == "constant-arrival-rate" and .rate == 20 and .time_unit == "1s" and
      .duration == "30s" and .pre_allocated_vus == 2 and .max_vus == 2 and .scenario == "checkout") and
    ([.nodes[].node] | sort == ["a","b"]) and
    all(.nodes[]; .complete and .status == "completed" and .iterations == .http_reqs and .iterations > 0) and
    ([.nodes[].iterations] | add == $t.iterations) and
    ([.nodes[].dropped_iterations] | add == $t.dropped_iterations) and
    $s.run == $label and $s.invalid_requests == 0 and $s.write_errors == 0 and $s.responses_503 == 0 and
    $s.completed_requests == $t.http_reqs and ($s.request_starts_by_second | add == $t.http_reqs) and
    $t.iterations == $t.http_reqs and $t.http_reqs == $t.rate_samples and $t.http_req_failed == 0 and
    (($t.iterations + $t.dropped_iterations) | . >= 598 and . <= 602) and
    (.thresholds | length == 2) and
    any(.thresholds[]; .metric == "http_req_failed" and .status == "passed") and
    if $name == "normal" then
      $t.dropped_iterations == 0 and
      any(.thresholds[]; .metric == "dropped_iterations" and .status == "passed") and
      all(5,10,15,20; . as $i | ($s.request_starts_by_second[$i:$i+5] | add) as $n | $n >= 95 and $n <= 105)
    else
      $t.dropped_iterations > 0 and $s.peak_concurrent_requests <= 2 and
      any(.thresholds[]; .metric == "dropped_iterations" and .status == "failed")
    end' "$results/report.json" >/dev/null || {
    echo "$name failed; compare $results/{report,target}.json" >&2; exit 1;
  }
  python3 - "$results" <<'PY'
import base64
import gzip
import json
import sys
from pathlib import Path

results = Path(sys.argv[1])
report = json.loads((results / "report.json").read_text())
page = (results / "report.html").read_text()
marker = '<script id="data" type="application/json; charset=utf-8; gzip; base64">'
stream = page.split(marker, 1)[1].split('</script>', 1)[0]
events = [json.loads(line) for line in gzip.decompress(base64.b64decode(stream)).splitlines()]
data = {event['event']: event['data'] for event in events}
idx = sorted(data['metric']).index('dropped_iterations')
if data['cumulative'][idx][0] != report['totals']['dropped_iterations']:
    sys.exit('offline dropped count disagrees with JSON report')
failed = 'count==0' in data.get('threshold', {}).get('dropped_iterations', [])
if failed != (report['totals']['dropped_iterations'] > 0):
    sys.exit('offline dropped threshold disagrees with JSON report')
PY
  jq --arg name "$name" '{case:$name,id,totals,thresholds}' "$results/report.json"
)

run_case normal 20ms
run_case slow 300ms
echo "Passed. Compare $root/{normal,slow}/{report.json,target.json,report.html}."
