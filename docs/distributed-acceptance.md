# 双节点功能验收与原生 k6 对照

对应 [Issue #5](https://github.com/sine-io/mini-k6/issues/5)。两台真实压力机 A、B 各运行一个 `flowers`，独立目标机 T 运行仓库内的 HTTP 测试服务。控制端 C 运行 `sun`。功能验证允许 C 与 T 同机；正式测量应监控两者资源争用。以下地址由测试环境提供。保存每台机器的主机标识、CPU 型号和配额、内存限制、Go 版本、Git 提交和二进制 SHA256。

## 1. 启动单次实验

在仓库根目录执行下列构建和回归命令。将每种二进制放到其对应机器。跨主机控制连接使用 HTTPS，证书覆盖 `SUN_URL` 中的主机名。为 C 准备服务端证书、私钥和仅服务账户可读的凭据文件，向 A、B 分别配置本机 token，管理端单独配置 admin token。企业 CA 可通过 `SSL_CERT_FILE` 指定。

```sh
CGO_ENABLED=0 go build -trimpath -o sun ./cmd/sun
CGO_ENABLED=0 go build -trimpath -o flowers ./cmd/flowers
CGO_ENABLED=0 go build -trimpath -o mini-k6 ./cmd/mini-k6
CGO_ENABLED=0 go build -trimpath -o fixture ./tools/fleet-acceptance
./tools/check-upstream.sh "$K6_SRC"
go test -race ./...
sha256sum sun flowers mini-k6 fixture
```

C 的凭据文件使用以下结构。实际部署时给管理员和两个节点分别生成令牌。

```json
{"admin":"ADMIN_TOKEN","workers":{"a":"WORKER_A_TOKEN","b":"WORKER_B_TOKEN"}}
```

在 C 的终端启动中心端。只做本机联调时，可以使用 `127.0.0.1:9080`、省略两个 TLS 参数，并把 `SUN_URL` 设为 `http://127.0.0.1:9080`。

```sh
./sun serve --listen "$SUN_LISTEN" --credentials "$AUTH_FILE" \
  --tls-cert "$TLS_CERT" --tls-key "$TLS_KEY" --lease 10s
```

T 的终端中运行下列命令。为 `TARGET_LISTEN` 选择测试网地址，例如 `10.0.0.30:7070`，`TARGET_URL` 是两台压力机均可访问的 `http://10.0.0.30:7070/bench`。第 100 个到达的请求返回 503，其他请求返回 200，响应体均为空。每一轮重启 fixture 并设置唯一的 `-run`，从零开始计数。`/stats` 自身的查询不进入计数。

```sh
./fixture -listen "$TARGET_LISTEN" -run two-hosts-001 -fail-at 100
```

在 A、B 各自的终端设置相同的 `SUN_URL`、`TARGET_URL`，例如 `SUN_URL=https://sun.test.example:8443`。`NODE_ID` 在 A 为 `a`，在 B 为 `b`。`MINIK6_TOKEN` 从本机受保护的凭据注入。各自运行：

```sh
./flowers --sun "$SUN_URL" --node "$NODE_ID" --target "$TARGET_URL" \
  --max-vus 4 --max-iterations 10000
```

## 2. 提交、核对与异常场景

管理终端使用 admin 的 `MINIK6_TOKEN`。提交前查询 `/stats`，确认标签正确、请求数为 0。提交后记录运行 ID，用同一个 ID 查询直至终态并保存结果；轮询间隔可取 1 秒。

```sh
curl -fsS "${TARGET_URL%/bench}/stats"
./sun run --sun "$SUN_URL" --nodes a,b --vus 4 --iterations 100 > submitted.json
RUN_ID=$(jq -er '.id' submitted.json)
for attempt in $(seq 1 60); do
  ./sun status --sun "$SUN_URL" --id "$RUN_ID" > report.json || break
  case $(jq -r '.status' report.json) in
    completed|failed|canceled|incomplete) break ;;
  esac
  sleep 1
done
curl -fsS "${TARGET_URL%/bench}/stats" > target.json
jq -e '.run == "two-hosts-001" and .completed_requests == 100 and
       .responses_503 == 1 and .write_errors == 0' target.json
jq -e '.status == "completed" and .complete == true and
       ([.nodes[].node] | sort == ["a", "b"]) and
       all(.nodes[]; .status == "completed" and .complete and .expected_iterations == 50) and
       (.totals | .iterations == 100 and .http_reqs == 100 and
        .rate_samples == 100 and .failed_requests == 1 and .http_req_failed == 0.01 and
        (.http_req_duration_p95_ms | type == "number" and . >= 0))' report.json
```

通过条件如下。

- T 的 `completed_requests=100`、`responses_503=1`、`write_errors=0`。A、B 使用独立出口时，`requests_by_peer` 应显示各 50 次。共用 NAT 时，结合两台主机的节点 ID 和分片记录验证。
- 两个分片都完成且样本收齐。全局报告显示 100 次完成迭代、100 个请求、1 个失败、失败率 0.01，以及有限的 HTTP p95。p95 来自两边原始客户端耗时；服务端的计数可交叉核对总量。百分位算法另用包含不同耗时分布、乱序和重复批次的聚合回归覆盖。
- 为异常用例重启 T，使用 `-run lost-b-001 -delay 100ms`。提交 4 VU、400 次迭代。两个节点开始执行后，在 B 上对本轮的专用测试进程执行 `kill -KILL "$FLOWERS_PID"`，保持 B 离线，等待租约超时。保存终态报告。预期 `.status == "incomplete"`、`.complete == false`，且 `.nodes[]` 中 B 的 `complete` 为 false，并记录失联原因。另起一轮并恢复 B，执行 `./sun cancel --sun "$SUN_URL" --id "$RUN_ID"`，确认终态和已完成的采样；取消后对比两次目标计数，待在途请求收尾后计数应稳定。

## 3. 原生 k6、单机 mini-k6 与结果上报开销

先在 A 运行下列功能对照。独立重启 T，保持相同的 100 次预算和一次 503，切换引擎前将 fixture 标签分别设为 `native-count` 和 `mini-count`。A 上安装官方 k6 v2.4.0 并核对发行包校验和。原生程序使用以下最小脚本；mini-k6 内置 Go GET 场景。

```sh
cat > native-bench.js <<'JS'
import http from 'k6/http';
export default function () { http.get(__ENV.TARGET_URL); }
JS
export TARGET_URL
k6 version
k6 run --quiet --no-usage-report --vus 4 --iterations 100 native-bench.js
# T 为第二轮重启 fixture 后执行
./mini-k6 run --url "$TARGET_URL" --vus 4 --iterations 100
```

正式性能实验沿用[单机验收方案](performance.md)的两组场景、12 对轮换顺序和置信区间。T 使用 `-fail-at 0`，常规负载额外设置 `-delay 20ms`。每轮保持同一 VU 数、总迭代数和网络路径，保存对应运行标签与 `/stats`。通过目标机完成窗口计算实际吞吐：`(completed_requests−1) × 10⁹ / completion_window_ns`，至少需要两次完成响应和正的窗口。测容量前验证 T 及网络仍有余量。

**另测结果上报的总开销。** 使用同一台 A 做配对实验，依次测直接调用 `mini-k6 run`、由 `sun run --nodes a` 调用相同 VU 和迭代数。T 在每轮开始前重启并换标签。将 VU 和迭代数调到每轮至少 30 秒，按需调整 A 的本地任务限额；全程使用相同机器资源。该对照包含分片装配、序列化、网络上报和协调开销。对照表记录两侧 req/s、p95、CPU 秒/千请求和峰值 RSS，以及 B/A 的百分比变化。正式报告中标注所用拓扑，并单列 C 的 CPU 与内存，避免把上报成本移到 C 后误判为节省。

- 对短生命周期 CLI 直接用 GNU time 记录进程 CPU 与最大 RSS，命令见单机验收。对常驻服务，在每轮前启动新的 `flowers`，待登记完成后，用 `tools/fleet-acceptance/proc-sample.sh "$FLOWERS_PID"` 记录执行前、后的两份 Linux `/proc` 快照。两次的 `pid` 和 `start_ticks` 必须一致。相减 `cpu_s` 得到此轮进程 CPU 秒，除以完成请求数再乘 1000。取结束时的 `peak_rss_KiB`。用同样的方法记录 `sun`。控制端轮询频率应一致。
- 归档每对运行的原始结果、CPU/RSS、校验和、目标服务计数、服务端等待时间和资源利用率，以及故障轮的分片状态。压力机、控制端、目标服务在同一台机器的结果单独标记为本地验证。

## 本地验收记录

在一台 Linux/amd64 机器上分别运行 `sun`、两个独立的 `flowers` 进程和 fixture。正常轮次的控制连接使用 HTTPS，节点校验证书。目标服务按连接对端统计，因此该拓扑仅能用分片报告和目标总数核对配额。

| 场景 | 结果 |
| --- | --- |
| 4 VU / 100 次，第 100 个请求返回 503 | 分片各 50 次，目标记录 100 次请求与 1 次 503。报告为 `completed`，批次收齐，失败率 1% |
| 3 VU / 10 次，1 VU / 10 次 | 分片预算分别为 7+3、10+0。两轮各完成 10 次，空分片也上报结束 |
| 主动取消，4 VU / 400 次，目标固定延迟 100 ms | `canceled`，两个分片的尾部批次收齐，保留 14 次完成迭代 |
| 强制停止 B，4 VU / 400 次，租约 1 秒 | `incomplete`，B 标记租约超时，A 收到取消。目标记录完成 32 次，中心端收到 26 次。两边的差额留在未完成上报的分片 |

官方 k6 v2.4.0 与单机 mini-k6 对同一 fixture 分别执行 4 VU、100 次迭代。两者均报告 100 次完成迭代、100 个请求与 1% 失败率，服务端各记录 1 次 503。

本机性能预跑在 Linux/amd64、AMD EPYC 9V74、CPU 配额 4 核、内存上限 16 GiB 和 `GOMAXPROCS=4` 的环境执行。mini-k6 用 Go 1.26.0 构建。原生版采用默认系统标签、10 次重定向上限与相同的 User-Agent，响应体为空。下表为每种模式各 3 轮的中位数，吞吐使用 fixture 的首末完成时间，CPU 与 RSS 由 Linux 进程退出时的资源计数采集。

| 工作负载 | 引擎 | req/s | p95 (ms) | CPU 秒/千请求 | 峰值 RSS (KiB) |
| --- | --- | ---: | ---: | ---: | ---: |
| 4 VU / 400 次，目标延迟 20 ms | 原生 k6 | 192.75 | 21.29 | 0.449 | 42,188 |
| 4 VU / 400 次，目标延迟 20 ms | mini-k6 | 192.83 | 21.40 | 0.247 | 17,152 |
| 8 VU / 12,000 次，即时响应 | 原生 k6 | 32,064 | 0.53 | 0.082 | 58,992 |
| 8 VU / 12,000 次，即时响应 | mini-k6 | 54,390 | 0.34 | 0.041 | 17,152 |

单节点上报预跑使用 4 VU、4,000 次迭代和目标固定延迟 2 ms。单机 CLI 为 1,624 req/s、p95 2.66 ms、每千请求 0.104 CPU 秒。通过 `sun` 执行时为 1,600 req/s、p95 2.75 ms，`flowers` 和 `sun` 每千请求分别记录 0.103 和 0.010 CPU 秒。每种模式各测一次。

正式非劣性判定仍为证据不足。上述运行较短，压力进程与目标服务共享机器资源。正式验收使用两台独立压力机和独立目标机，并按 12 对轮换方案复测。[性能验收门槛](performance.md#3-采样和判定)
