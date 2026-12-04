# Local checkout fixture and two workers shared by the MVP acceptance scripts.
# Caller sets bin and results. Run each experiment in a new results directory.
start_checkout_fleet() {
  local i pid node credential worker_a worker_b
  state=$(mktemp -d)
  pids=()
  cleanup() {
    local pid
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
  label=checkout-$(token)
  jq -n --arg admin "$admin" --arg a "$worker_a" --arg b "$worker_b" \
    '{admin:$admin,workers:{a:$a,b:$b}}' >"$state/auth.json"
  jq -n --arg url "$fixture_url/checkout" \
    '{scenarios:{checkout:{url:$url,version:"v1",method:"POST",
      headers:{"Content-Type":"application/json","X-Test":"yes"},body:{sku:1}}}}' >"$state/scenarios.json"

  "$bin/fleet-acceptance" -listen "$fixture_addr" -run "$label" -checkout "$@" \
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
}

collect_checkout_report() {
  local id i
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
}
