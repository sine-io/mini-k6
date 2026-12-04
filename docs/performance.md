# 单机 HTTP 引擎的性能验收

**功能对照已通过，双机性能对照待测。** 基线 A 是原生 Grafana k6 v2.4.0，候选 B 是指定提交的纯 Go mini-k6。目标是在相同工作量下验证吞吐、延迟与压力机资源开销。下面的容忍幅度是建议值，首次正式对比前应固定。通过时，结论只适用于记录的工作负载、机器和容忍幅度。若要求零容忍，可在实验前把允许的比值边界均设为 1.00，微小差异往往需要更多独立重复才能区分。[原生版本](https://github.com/grafana/k6/releases/tag/v2.4.0)

## v0.1.0 功能对照记录

在 Linux/amd64 的本地 HTTP/1.1 服务上，使用官方 k6 v2.4.0 和 mini-k6 分别执行 4 VU、100 次共享迭代。每轮使用全新的服务端计数器，第 100 次请求返回 503。两端均正常退出。

| 引擎 | 服务端请求数 | 完成迭代 | 引擎请求数 | 失败数 | 失败率 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 原生 k6 v2.4.0 | 100 | 100 | 100 | 1 | 1% |
| mini-k6 v0.1.0 | 100 | 100 | 100 | 1 | 1% |

mini-k6 还通过了本地 HTTPS 证书校验，以及在第二次请求阻塞时发送 SIGINT 的验证。后者返回退出码 130，摘要保留第一次完成的迭代。可用 `go test ./engine ./cmd/mini-k6` 复跑计数、重定向和取消的回归用例。吞吐、p95 和资源开销的非劣性结论仍需按下列方案在独立压力机和目标机上测量。

## 1. 固定一份工作负载

使用独占压力机，A、B 轮流运行。另一台自有机器提供固定响应的 HTTP/1.1 接口。两机保持同一网络路径。双方均采用 `shared-iterations`，相同 VU 数、总迭代数，每次迭代只发一个 GET，使用持久连接。固定响应体大小、超时、压缩、重定向、标签和结果输出方式。两边都关闭实时输出，使用同一计量窗口，并保存结束摘要。保证响应体读取与丢弃策略一致。记录 CPU 型号和限额、内存限额、操作系统、Go 版本、`GOMAXPROCS`、两个二进制的版本与校验和。[shared-iterations](https://grafana.com/docs/k6/latest/using-k6/scenarios/executors/shared-iterations/)

**先验证正确性。** 让测试服务在 100 个请求中返回 99 次 200、1 次 503。两端都应记录 100 个请求、100 次完成迭代、1% 失败率，服务端计数也应为 100。再把服务切换到全部返回 200，开始性能测试。

原生 k6 使用以下对照脚本，保存在基准机的 `native.js`。该脚本仅供原生程序运行。

```js
import http from 'k6/http';

export const options = {
  scenarios: {
    bench: {
      executor: 'shared-iterations',
      vus: Number(__ENV.VUS),
      iterations: Number(__ENV.ITERS),
      maxDuration: '10m',
    },
  },
};

export default function () {
  http.get(__ENV.TARGET_URL);
}
```

以下示例针对 Linux 的 GNU time。把待对照的 `k6` 和 `mini-k6` 二进制置于 PATH 中，并记录实际使用的命令。示例中的 20,000 次仅用于预跑，正式次数按下文持续时间选择。每轮应独立保存日志。

```sh
export TARGET_URL='http://bench-target.internal/bench' VUS=4 ITERS=20000
/usr/bin/time -f 'user_s=%U sys_s=%S rss_KiB=%M' -o native.time k6 run --quiet native.js > native.log
/usr/bin/time -f 'user_s=%U sys_s=%S rss_KiB=%M' -o mini.time mini-k6 run --url "$TARGET_URL" --vus "$VUS" --iterations "$ITERS" > mini.log
```

## 2. 两组场景，各回答一个问题

| 场景 | 设置与观察 | 主要判据 |
| --- | --- | --- |
| 常规负载 | 服务端为每次请求加入固定延迟（如 20 ms），用少量 VU，留足客户端和服务端余量。核对 A、B 实际吞吐相差在 5% 以内，使延迟可比。若超出，单列吞吐差异；延迟项记为证据不足。 | 客户端 `http_req_duration` 的 p95，单位 ms。该指标包含发送、等待和接收。[k6 指标口径](https://grafana.com/docs/k6/latest/using-k6/metrics/reference/#http-specific-built-in-metrics) |
| 压力机容量 | 服务端直接返回小响应。在自有测试环境预跑几个 VU 档，选取压力机成为瓶颈而服务端与网络仍有余量的一档。正式对比固定同一档 VU 和总迭代数。 | 完成吞吐量、每千请求 CPU 秒和压力进程峰值 RSS。 |

预跑时同时采集服务端 CPU、处理耗时、网络利用率与错误数。服务端饱和、两边负载语义不一致、超时截止前迭代未完成或计数对不上时，该轮不能支持性能结论。正式跑之前，用原生 k6 自比（A/A）检查环境噪声。如波动已覆盖拟判断的差异，先稳定环境。正式轮中只有候选在相同条件下重复出现超时、未完成或新增请求错误时，将其记为候选缺陷并阻止发布。保留异常轮记录，避免通过剔除慢轮得到通过结论。

## 3. 采样和判定

每组场景对两个引擎各预热一次。为每组选择足够的总迭代数，让每次正式运行持续至少 30 秒。固定后，各做 **12 对**独立运行，6 对按 A→B、6 对按 B→A，预先打乱顺序。每次结束等机器恢复到相近的空闲状态。为每次运行留存服务端计数与首末完成请求的单调时钟时间、压力机摘要和资源记录。

| 指标 | 每次运行的取值 | 建议通过条件（B/A） |
| --- | --- | --- |
| 完成吞吐量 | 服务端 `(N−1) / (末次完成时间−首次完成时间)`，单位 req/s，N 为本轮请求数 | 比值下界 ≥ 0.95 |
| 常规负载 p95 | 每轮独立计算客户端 HTTP p95，单位 ms | 比值上界 ≤ 1.05 |
| CPU 开销 | 压力进程 `(user_s + sys_s) × 1000 / N`，单位 CPU 秒/千请求 | 比值上界 ≤ 1.10 |
| 峰值内存 | 压力进程最大 RSS，单位 KiB，同一平台取值 | 比值上界 ≤ 1.10 |

**区间算法。** 对每个场景的每个主要指标，按配对计算 `x = ln(B/A)`。12 个 x 的算术平均值为 m，样本标准差为 s。下界和上界分别取 `exp(m − 1.796 × s / √12)`、`exp(m + 1.796 × s / √12)`，分别对应配对对数比的单侧 95% t 界。独立单位是一次成对运行，避免将同一进程里的数万个请求当成独立重复。

- 正确性、环境条件和所有主要指标均满足约定门槛，记为**通过**。
- 有效实验中，某指标的整个区间落到容忍范围之外，记为**回退**。例如吞吐量上界仍小于 0.95。
- 区间跨过门槛、A/A 波动过大，或环境不满足场景条件，记为**证据不足**。记录具体原因，修正环境或预先确定新一批重复次数后复测。

归档时每对一行记录场景、执行顺序、版本、VU、迭代数、服务端计数、req/s、p95、CPU 秒和 RSS。汇总表附上各指标的 B/A 比值、区间和三态结论，以便后续提交复用同一基线。

## 4. 采集与计算工具

在 Linux 压力机上可用 Python 3 标准库和 GNU time 执行 `tools/perf/paired.py`。A 使用官方 k6 v2.4.0 及 [原生对照脚本](../tools/perf/native.js)，B 使用本次构建的单机 mini-k6。两者都只在结束时输出摘要。以下示例中的迭代数须用预跑确定，使目标服务观察到的首末请求完成间隔至少为 30 秒。

```sh
export GOMAXPROCS=4
python3 tools/perf/paired.py plan results-normal \
  --native /opt/bench/k6 --mini /opt/bench/mini-k6 \
  --fixture http://bench-target.internal:7070 \
  --vus 4 --iterations 8000 --scenario normal --seed 42
```

`plan.json` 保存预排的 12 对顺序、机器名、内核、`GOMAXPROCS`、工作量、两个二进制 SHA256 和原生版本。另行归档候选 Git 提交、Go 版本、两台机器的 CPU 型号和资源限额、目标服务构建标识、响应延迟、服务端与网络资源读数，以及 A/A 噪声记录。

根据打印的顺序，在**目标机**上为每一个样本启动一份新 fixture，使用唯一的标签。示例为第一对中的候选 B，选用可从压力机到达的测试网监听地址。

```sh
./fleet-acceptance -listen "$TARGET_LISTEN" -delay 20ms -run normal-01-B
```

然后在**压力机**执行该轮采集。可通过 `--gnu-time` 指定 GNU time 的完整路径。每轮的原始摘要、进程资源、目标服务计数和完成窗口都写入独立目录；已经存在的样本目录会保留。正确性预跑可另建目录、设 100 次迭代、目标 fixture 加 `-fail-at 100`，采集参数加 `--failures 1`。

```sh
python3 tools/perf/paired.py collect results-normal 1 B --run-id normal-01-B
```

结束本轮 fixture，按计划顺序在新 fixture 上收齐 24 次采样，再计算该场景的数值门槛。容量场景另建目录并传入 `--scenario capacity`，选择瞬时返回的小响应和预跑确定的 VU 档位。

```sh
python3 tools/perf/paired.py compare results-normal > normal-gates.json
python3 tools/perf/paired.py compare results-capacity > capacity-gates.json
```

工具会拒绝缺失样本、请求数不符、复用标签、顺序不符及过短的正式轮次。常规负载任意一对的吞吐差超过 5%，该组 p95 的数值结论记为 `inconclusive`。正式报告结合数值门槛与 A/A、独占机器和目标服务余量记录，按第三节判定。两台 `flowers` 的端到端功能验证及中心端上报开销另见[双节点验收](distributed-acceptance.md)。
