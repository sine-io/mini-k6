# mini-k6

mini-k6 是从 Grafana k6 v2.4.0 抽出的纯 Go HTTP 压测引擎。引擎支持共享迭代、固定并发运行指定时长，以及按指定速率启动迭代。每次迭代执行一个 GET 或 POST。可运行单机 CLI，在 Go 程序中调用 `engine.Run(ctx, opts)`，或由 `sun` 把一次运行分给多个 `flowers` 节点。

[Linux/amd64 二进制与校验和](https://github.com/sine-io/mini-k6/releases/tag/v0.1.1) · [上游代码与许可证](NOTICE.md)

已发布的 v0.1.1 提供单机引擎。当前 `main` 支持固定到达率和丢弃迭代统计、命名 HTTP 场景、双节点定时执行、Web 控制台、SQLite 历史、全局阈值和离线 HTML 报告。真实双机和原生 k6 性能验收仍在跟踪。[运行双节点 20 次/秒的 JSON POST](docs/mvp-5.md) · [固定并发与命名场景](docs/mvp-4.md) · [MVP 3 使用说明](docs/mvp-3.md) · [双机验收进度](https://github.com/sine-io/mini-k6/issues/5)

## 构建与运行

使用 Go 1.26 或更高版本。在仓库根目录执行以下命令，将 URL 换成你的本地测试服务。

```sh
CGO_ENABLED=0 go build -trimpath -o mini-k6 ./cmd/mini-k6
./mini-k6 run --url http://127.0.0.1:8080/health --vus 4 --iterations 100
go test ./...
```

`--vus` 和 `--iterations` 均默认为 1，总迭代数应大于等于 VU 数。单机也可指定定时模型，例如 `./mini-k6 run --url http://127.0.0.1:8080/health --vus 4 --executor constant-vus --duration 30s --max-iterations 10000`。此处的迭代上限需覆盖预期请求数。每个 VU 复用自己的连接池。单请求默认超时 60 秒，调度器使用 shared-iterations 的默认 10 分钟运行上限和 30 秒优雅停止期。

## 读取结果

程序在标准输出写入一行 JSON，诊断信息写入标准错误。单机示例每次迭代发起一次 GET。单机共享迭代模式会跟随重定向，可能产生额外 HTTP 请求。定时模式和分布式任务均在首次响应处停止跟随重定向。

| JSON 字段 | 含义 |
| --- | --- |
| `status` | `completed`、`canceled` 或 `failed` |
| `iterations` | 完整完成的迭代数 |
| `http_reqs`、`failed_requests` | 采样的请求总数与失败数。默认 HTTP 200–399 为预期响应，传输失败也计入失败数 |
| `http_req_failed` | 失败数除以请求数。例如 `0.01` 表示 1% |
| `http_req_duration_p95_ms` | 请求发送、等待、接收总耗时的 p95，单位为毫秒 |

无请求样本时，失败率和 p95 均为 `null`。HTTP 失败会计入摘要，完成全部迭代后正常退出。Ctrl+C 会取消进行中的请求，收齐已经产生的样本，输出部分摘要。退出码分别为 0（完成）、1（运行失败）、2（参数错误）和 130（中断）。

## 双节点执行

分布式入口可独立构建。每台压力机常驻一个 `flowers`，目标 URL 和本机负载上限在节点启动时配置。两台节点完成初始化后，`sun` 放行并合并样本。管理员用 `sun run` 提交任务，以返回的 ID 调用 `sun status` 或 `sun cancel`。

```sh
CGO_ENABLED=0 go build -trimpath -o sun ./cmd/sun
CGO_ENABLED=0 go build -trimpath -o flowers ./cmd/flowers
```

报告的 `status` 表示执行结果，`complete` 表示声明的样本批次是否已收齐。两台节点均收尾成功时，主动取消的任务也可返回 `complete: true`。配置、启动、计数核对和异常演练的完整命令见[双节点验收](docs/distributed-acceptance.md)。

## Web 控制台与历史报告

在本机启动控制端后访问 `http://127.0.0.1:9080/`，输入凭据文件中的管理员令牌。控制台可以选择在线节点、提交和取消任务、预览或下载报告。重启时指定同一个数据库文件，可以继续查询历史。

```sh
./sun serve --listen 127.0.0.1:9080 --credentials ./auth.json --db ./mini-k6.db
```

任务完成与阈值达标分别记录。设定 `rate<0.01` 后，100 个请求中出现 1 次失败，运行状态可以是 `completed`，该规则的结果为 `failed`。凭据格式、跨主机 TLS 配置和命令行阈值示例见 [MVP 3 使用说明](docs/mvp-3.md)。

## 架构与验收

| 项目文档 | 内容 |
| --- | --- |
| [压测平台架构](docs/platform-architecture.md) | 中心端 sun、压力节点 flowers、双节点数据流及完整平台蓝图 |
| [压测引擎架构](docs/engine-architecture.md) | Go VU 生命周期、原版执行分片、HTTP 与迭代采样、取消与收尾 |
| [固定到达率与丢弃迭代](docs/mvp-5.md) | 两节点的全场启动速率、VU 容量、丢弃计数和阈值验收 |
| [定时负载与命名 HTTP 场景](docs/mvp-4.md) | 节点配置、命令行与 Web 提交、30 秒 POST 的独立计数验收 |
| [双节点功能验收](docs/distributed-acceptance.md) | 部署命令、服务端独立计数、失联演练和结果上报开销 |
| [MVP 性能验收](docs/performance.md) | 对照原生 k6 的工作负载、测量方法、判定门槛和复测条件 |
