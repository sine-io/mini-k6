# MVP 5 · 固定到达率与丢弃迭代

使用 `constant-arrival-rate` 可以让两台压力机合计每秒计划启动 20 次迭代，持续 30 秒。每次迭代执行一个本机配置的 HTTP 请求。响应变慢时，先前的迭代可能仍占用 VU。到达下一个启动时间而没有空闲 VU，原版 k6 执行器会记录一次 `dropped_iterations`，并继续处理后续启动时间。[k6 v2.4.0 原版执行器](https://github.com/grafana/k6/blob/v2.4.0/lib/executor/constant_arrival_rate.go)

## 运行命名场景

在两个 `flowers` 节点上配置同一版本的 `checkout` 场景，并确保两个节点均有足够的本地 VU 和迭代预算。管理端向 `MINIK6_TOKEN` 注入管理员令牌后执行以下命令。[场景文件和节点启动示例](mvp-4.md)

```sh
./sun run --sun "$SUN_URL" --nodes a,b --executor constant-arrival-rate \
  --rate 20 --time-unit 1s --duration 30s \
  --pre-allocated-vus 2 --max-vus 2 --max-iterations 1000 \
  --scenario checkout --scenario-version v1 \
  --threshold 'dropped_iterations=count==0' --threshold 'http_req_failed=rate==0' \
  > submitted.json
./sun status --sun "$SUN_URL" --id "$(jq -er .id submitted.json)"
```

`rate / time-unit` 表示全场计划启动频率，单位是迭代。k6 的执行分片决定每台机器负责哪些启动时间。上例预建 2 个 VU，两个等分时每台各 1 个。可把 `--max-vus` 设得比预建数高，让执行器在容量不足时尝试增加 VU。分片 VU 上限仍受每台 `flowers` 的本地预算限制。`--max-iterations` 限制可发起的请求总数。旧版节点缺少对应执行器能力时，`sun` 会在提交阶段指出不兼容的节点。

在 Web 控制台选择在线节点、相同版本的场景和固定到达率模型，录入相同的速率、时间单位、时长与 VU 配置。运行详情与离线 HTML 可以区分两类结果。

| 观察项 | 含义 |
| --- | --- |
| `iterations` 和 `http_reqs` | 已完成的迭代和已发出并采样的请求。每次迭代一个请求时，可同目标端独立计数核对 |
| `dropped_iterations` | 到了启动时间却没有可用 VU 的次数。该次数在分批上报时去重并累加 |
| `http_req_failed` | 已执行请求的 HTTP 失败率。即使所有响应都是 200，丢弃迭代的阈值仍可触发 |
| `count==0` | 完整运行且没有丢弃时通过。有丢弃时该阈值失败，报告仍保留成功收尾的执行状态 `completed` |

## 单机运行

```sh
./mini-k6 run --url http://127.0.0.1:8080/health --executor constant-arrival-rate \
  --rate 20 --time-unit 1s --duration 30s --pre-allocated-vus 2 --max-vus 2 \
  --max-iterations 1000
```

## 重跑两组功能验收

需要 Go 1.26、Bash、curl、jq 与 Python 3。以下脚本使用回环地址、临时凭据、一个 `sun` 和两个独立的 `flowers` 进程，每轮重新启动目标服务和压力进程。

```sh
bin=$(mktemp -d)
CGO_ENABLED=0 go build -trimpath -o "$bin/" ./cmd/sun ./cmd/flowers ./tools/fleet-acceptance
./tools/fleet-acceptance/mvp5.sh "$bin" ./mvp5-results
```

两轮使用同一个 20 次/秒、30 秒、全场 2 VU 的计划。每次 POST 校验路径、固定 JSON 与两个请求头，校验成功后返回 200。目标服务从第一个有效请求开始，以每秒一个桶独立记录请求开始次数。

| 目标服务 | 验收标准 |
| --- | --- |
| 正常轮，延迟 20 ms | 丢弃计数为 0，约 600 次请求。取第 5 至第 25 秒的四段连续 5 秒窗口，每段收到 95 至 105 次请求，两条阈值均通过 |
| 慢响应轮，延迟 300 ms | 请求在途时占用 VU。当所有 VU 忙碌时产生丢弃，HTTP 失败率仍为 0。丢弃阈值失败，HTTP 阈值通过 |

每轮都会核对两节点的已完成迭代数和丢弃数之和，以及服务端计数与 `sun` 的 HTTP 请求数。对时长边界保留 2 个启动时隙的容差，已完成迭代加丢弃数须在 598 至 602 之间。结果写到输出目录的 `normal/` 和 `slow/`，分别包含 `report.json`、`target.json`、离线 `report.html` 和各进程日志。脚本同时解码离线报告，核对累计丢弃数和阈值。

正式性能对照使用独立压力机与独立目标服务，按固定工作负载执行多轮配对试验。吞吐、p95、CPU 和 RSS 的判定标准见项目验收方案。[性能验收方案](performance.md) · [双机验收跟踪](https://github.com/sine-io/mini-k6/issues/5)

## 已执行的功能验收

2026 年 12 月 3 日，在一台机器上分别启动一个 `sun`、两个 `flowers` 进程和一个独立计数的 HTTP 服务。两轮均以全场 20 次迭代/秒、30 秒、2 个 VU 提交同一 JSON POST。

| 目标响应延迟 | 两节点各自完成 | 服务端请求数 | 全场丢弃 | HTTP 失败数 | 丢弃阈值 |
| --- | --- | ---: | ---: | ---: | --- |
| 20 ms | 301 + 300 | 601 | 0 | 0 | 通过 |
| 300 ms | 76 + 76 | 152 | 449 | 0 | 失败 |

正常轮的四个连续 5 秒窗口分别收到 99、101、100 和 100 次请求，合计 20 秒收到 400 次。两轮均收齐节点批次，JSON 与离线 HTML 的累计丢弃数和阈值结果一致。两轮各观测到 601 个调度时隙，计时器在时长边界可能再调度一次。

另用官方 k6 v2.4.0 与单机 mini-k6 分别执行 2 秒的同配置 GET。两者在 20 ms 延迟时均完成 41 次、丢弃 0 次，在 300 ms 延迟时均完成 12 次、丢弃 28 次，实际请求数均与目标服务相符。这组短测核对执行语义。真实压力机上的吞吐、p95、CPU 和内存对照仍由 [Issue #5](https://github.com/sine-io/mini-k6/issues/5) 跟踪。
