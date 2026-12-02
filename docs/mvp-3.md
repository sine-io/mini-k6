# MVP 3 · 任务历史、全局阈值与报告

在 `sun` 页面查看节点、提交或取消任务、查询历史，或导出一份能离线打开的 HTML 报告。`flowers` 继续执行编译在二进制中的 Go 场景。场景的目标 URL 和负载上限由每台压力机的本地配置决定。

## 启动

在仓库根目录构建。以下命令使用已有双节点环境及其 HTTPS 证书、管理员和节点凭据。首次部署可按[双节点验收步骤](distributed-acceptance.md)配置。

```sh
CGO_ENABLED=0 go build -trimpath -o sun ./cmd/sun
CGO_ENABLED=0 go build -trimpath -o flowers ./cmd/flowers

# 在控制端 C 上运行，DB_FILE 指向可写持久卷中的文件
./sun serve --listen "$SUN_LISTEN" --credentials "$AUTH_FILE" \
  --tls-cert "$TLS_CERT" --tls-key "$TLS_KEY" --db "$DB_FILE"

# 在节点 A、B 上分别运行。NODE_ID 和 MINIK6_TOKEN 使用本机值
./flowers --sun "$SUN_URL" --node "$NODE_ID" --target "$TARGET_URL" \
  --max-vus 4 --max-iterations 10000
```

省略 `--db` 时，`sun` 在当前目录使用 `mini-k6.db`。使用容器时把数据库目录挂载到持久卷。重启时使用同一目录和凭据。浏览器打开 `SUN_URL` 根页面，在页面中输入 admin token。当前标签页的会话存储在刷新后保留凭据，关闭标签页结束这次会话。命令行用环境变量 `MINIK6_TOKEN` 传入管理员凭据，同一 HTTPS 地址提供浏览器与 API 入口。

在控制台选择「新建运行」，勾选在线节点，填写总 VU、总迭代数和可选阈值。提交后，详情展示各节点的执行结果与逐条阈值判断。选择历史记录可以再次预览或下载报告。

## 提交任务并读阈值

```sh
./sun run --sun "$SUN_URL" --nodes a,b --vus 4 --iterations 100 \
  --threshold 'http_req_failed=rate<0.02' \
  --threshold 'http_req_duration=p(95)<=250'
```

`--threshold` 可以重复。第一个等号前是指标名，后面整段是 k6 表达式，因此 `<=` 和 `>=` 可直接使用。请用单引号避免 shell 将 `<`、`>` 当成重定向。等价的 HTTP 请求如下，返回的 `id` 可用于查询任务或导出报告。

```sh
curl -fsS "$SUN_URL/v1/runs" \
  -H "Authorization: Bearer $MINIK6_TOKEN" -H 'Content-Type: application/json' \
  --data '{"nodes":["a","b"],"vus":4,"iterations":100,"thresholds":{"http_req_failed":["rate<0.02"],"http_req_duration":["p(95)<=250"]}}' \
  > submitted.json
RUN_ID=$(jq -er '.id' submitted.json)
./sun status --sun "$SUN_URL" --id "$RUN_ID"
```

两个受支持的全局指标是 `http_req_failed` 和 `http_req_duration`。前者按有效失败率样本中的失败数除以样本数计算，`0.02` 表示 2%。后者使用合并后的请求耗时样本，单位为毫秒。只在正常完成、数据完整且对应样本存在时判定每条规则。运行状态、数据完整性和每条规则的判断分别展示。比如 100 次请求中有一次 503，运行可以是 `completed`，规则 `rate<0.02` 为 `passed`，规则 `rate<0.01` 为 `failed`。不满足判定条件的规则显示 `not_evaluated`。

## 历史、恢复与离线报告

| 管理接口 | 用途 |
| --- | --- |
| `GET /v1/nodes` | 查看各压力节点的登记状态 |
| `GET /v1/runs?limit=50&offset=0` | 返回报告数组，最新任务在前。下一页使用 `offset=50` |
| `GET /v1/runs/{id}` | 查看任务进度、分片状态、汇总与阈值 |
| `POST /v1/runs/{id}/cancel` | 请求取消正在执行的任务 |
| `GET /v1/runs/{id}/report.html` | 导出自包含 HTML 报告 |

`sun` 将接收的样本批次持久化后才向节点确认。重复发送同一批次会按运行、节点和批次序号去重。控制端重启后可以按原运行 ID 查看已完成任务。重启时仍在运行的任务标记为中断，保留已持久化的部分结果。要重跑，请提交新任务。

时间线各点按 `sun` **收到批次的时刻**归档。网络延迟、节点缓冲和补传都可能改变点在时间轴上的位置。仅有一个接收窗口时报告展示全场摘要；跨多个窗口时展示请求样本、p95 和失败率时间线。汇总表使用已接收样本的总数和原始耗时分布。在浏览器或命令行下载 HTML 文件后，可直接在离线浏览器中打开。

```sh
curl -fsS -H "Authorization: Bearer $MINIK6_TOKEN" \
  "$SUN_URL/v1/runs/$RUN_ID/report.html" -o "$RUN_ID.html"
```

## 复用与验收范围

| 组件 | 使用方式 |
| --- | --- |
| Grafana k6 v2.4.0 | 全局阈值沿用固定版本的 `metrics.Thresholds` 解析、验证和判定，失败率和耗时分布分别使用 Rate、Trend 聚合。[上游阈值实现](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/metrics/thresholds.go) |
| Grafana xk6-dashboard-assets | 通过 Go 模块嵌入官方独立 HTML 报告前端。导出函数适配 k6 `internal/dashboard/report.go`，将事件写入同一 HTML 的 gzip/base64 数据区。mini-k6 适配分布式样本并提供按中心接收时间排列的图表数据。[上游导出实现](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/internal/dashboard/report.go) · [上游报告资源](https://github.com/grafana/xk6-dashboard-assets/tree/v0.1.2) |
| SQLite | `sun` 通过 Go SQLite 驱动保存历史与批次，独立控制端二进制继续使用 `CGO_ENABLED=0` 构建。[驱动](https://pkg.go.dev/modernc.org/sqlite) |

v0.2.0 的独立主机验收仍按[双节点验收](distributed-acceptance.md)执行。两台真实压力机、独立目标服务及原生 k6 配对性能测量需要对应的环境记录。本地 Chromium 多进程测试已通过管理员登录、两节点提交、100 次请求中 1 次失败、逐条阈值一过一败、取消、退出、手机布局，以及 HTML 预览和断网加载。一次跨多个接收窗口的实验确认预览与离线报告显示相同的时间线和指标。[性能验收口径](performance.md)

本机验收使用两个独立的 `flowers` 进程。100 个请求中服务端返回一次 503，任务正常完成，严格失败率阈值 `rate<0.01` 判为失败。另一次运行在 `sun` 被强制停止前已确认 236 个请求，重新打开同一数据库后读回 236 个请求，运行状态为 `interrupted`，阈值显示 `not_evaluated`。Chromium 验证了桌面和移动端布局、提交、取消、报告预览和下载，并在断网状态加载导出文件的内容、显示汇总和时间线。
