# MVP 4 · 定时负载与命名 HTTP 场景

要让两台压力机合计保持 4 个 VU、持续 30 秒，并在每次迭代提交同一个 JSON，可在两台 `flowers` 上安装同一份场景文件，然后由 `sun` 选中场景并启动。节点执行原版 k6 的 `constant-vus`，每次迭代使用纯 Go Runner。请求详情由压力机管理员配置。

## 在节点安装场景

以下为本机验收用的 `scenarios.json`。跨主机运行时把 URL 换为两台压力机均可访问的测试服务地址。

```json
{
  "scenarios": {
    "checkout": {
      "version": "v1",
      "url": "http://127.0.0.1:17070/checkout",
      "method": "POST",
      "headers": {"Content-Type": "application/json", "X-Test": "yes"},
      "body": {"sku": 1}
    }
  }
}
```

在每台机器上向 `MINIK6_TOKEN` 注入该节点的令牌，分别设 `NODE_ID=a` 和 `NODE_ID=b`，启动常驻代理。跨机器连接 `sun` 的证书和凭据示例见[双节点验收](distributed-acceptance.md)。

```sh
./flowers --sun "$SUN_URL" --node "$NODE_ID" --scenarios ./scenarios.json \
  --max-vus 2 --max-duration 35s --max-iterations 5000
```

场景支持 GET、POST、自定义请求头和固定 JSON 请求体。节点将场景名、版本与配置指纹登记到 `sun`，URL、请求头值与请求体保留在节点。更新场景时同步更新各节点的文件和版本并重启代理。`sun` 在提交时校验所选节点的执行器和场景信息；同名同版本的请求配置也须具有相同指纹。原有 `--target URL` 仍可执行默认 GET。升级已有部署时先更新 `sun`；旧版 `flowers` 可以继续执行默认 GET 的 `shared-iterations`，参与命名场景或定时任务的节点需要升级。

## 提交并读取报告

在管理终端向 `MINIK6_TOKEN` 注入管理员令牌，然后执行以下命令。

```sh
./sun run --sun "$SUN_URL" --nodes a,b --vus 4 \
  --executor constant-vus --duration 30s --scenario checkout --scenario-version v1 \
  --max-iterations 10000 \
  --threshold 'http_req_duration=p(95)<=250' --threshold 'http_req_failed=rate<0.01' \
  > submitted.json
./sun status --sun "$SUN_URL" --id "$(jq -er .id submitted.json)"
```

也可在 Web 控制台的「新建运行」选中两台节点、共同支持的场景和执行器，填入 VU 数与时长。运行详情列出各节点的分配 VU 和实际迭代数，历史保存在 SQLite，可导出离线 HTML。报告 JSON 的 `scenario_fingerprint` 可用于核对两次运行使用的请求配置。

| 执行器 | 提交参数 | 如何读报告 |
| --- | --- | --- |
| `shared-iterations`（默认） | `--vus 4 --iterations 100` | 正常完成时，所有节点的实际迭代数合计应为 100 |
| `constant-vus` | `--vus 4 --duration 30s`，可指定 `--max-iterations` | 两个等分节点各承担 2 个 VU，新迭代在时长到达时停止启动，随后收尾。总迭代数取实际完成值，响应越慢，完成的迭代通常越少 |

`sun` 接受 1 秒到 10 分钟的定时任务。定时任务的 `--max-iterations` 是全场迭代上限。省略时，`sun` 根据每个节点实际分到的 VU 数和该节点的预算计算全场上限，结果写入计划的 `max_iterations`。节点另外执行本机的 VU、运行时长和请求预算限制。预算耗尽而定时负载仍需继续时，报告会标明任务失败，并保留已上报的样本。每次迭代发起一个请求，分布式执行关闭重定向。全场失败率和 p95 继续使用合并后的 k6 指标样本判定。

## 重跑 30 秒端到端验收

需要 Go 1.26、Bash、curl 和 jq。在仓库根目录执行以下命令，最后一个参数是用于保存结果的新目录。

```sh
bin=$(mktemp -d)
CGO_ENABLED=0 go build -trimpath -o "$bin/" ./cmd/sun ./cmd/flowers ./tools/fleet-acceptance
./tools/fleet-acceptance/mvp4.sh "$bin" ./mvp4-results
```

脚本在本机启动一个 `sun`、两个独立的 `flowers` 和一个目标服务。默认使用回环端口 19080 与 17070，可通过 `SUN_PORT`、`FIXTURE_PORT` 覆盖。它检查以下结果，并保留 `report.json`、`target.json`、离线 `report.html` 和各进程日志。

- 目标服务检查每个请求的 POST 方法、固定 JSON 和两个请求头，处理延迟 50 ms，第 100 个请求固定返回 503。
- 两个分片均分配 2 个 VU，各自有完成迭代；目标实际观测到最多 4 个同时处理的请求，首末响应间隔至少 29 秒。
- 全场完成迭代数、请求数、失败率样本数与服务端成功写出响应的次数完全相等，两侧均记录一次 503。正文或请求头校验失败、响应写出失败均为零。
- 全场 p95 不超过 250 ms、失败率低于 1%，两条阈值均通过。此处的门槛用于检查功能。对原生 k6 的性能判定另用独立机器、相同工作负载和多轮配对试验。[性能验收方案](performance.md) · [双机验收进度](https://github.com/sine-io/mini-k6/issues/5)

## 本次验收记录

2026 年 12 月 3 日，同一台机器上的两个独立 `flowers` 进程执行了上面的 30 秒任务。运行 ID 为 `B7SOIPPSJWFGJOBZWQ255EUJF3`。

| 核对项 | 实测结果 |
| --- | --- |
| 节点分配及完成量 | A、B 各 2 VU，各完成 1,180 次迭代 |
| 服务端独立计数 | 收到 2,360 次符合约定的 POST，峰值并发 4，请求校验失败与响应写出失败均为 0 |
| 控制端报告 | 2,360 次请求、2,360 次完整迭代，两台节点的样本均收齐 |
| 全场阈值 | p95 为 51.33 ms，预设的 1 次 HTTP 503 对应 0.0424% 失败率，两项均通过 |
