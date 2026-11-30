# mini-k6

mini-k6 是从 Grafana k6 v2.4.0 抽出的纯 Go 单机 HTTP 压测引擎。首版内置 GET 场景，所有虚拟用户（VU）共同完成指定的总迭代数。可独立运行 CLI，也可以在 Go 程序中调用 `engine.Run(ctx, opts)`。

[Linux/amd64 二进制与校验和](https://github.com/sine-io/mini-k6/releases/tag/v0.1.1) · [上游代码与许可证](NOTICE.md)

**MVP 1（v0.1.1）** 交付单机引擎及经过核验的 k6 源码复用修订。下一里程碑交付双节点分布式执行。[MVP 1 里程碑](https://github.com/sine-io/mini-k6/milestone/1) · [MVP 2 计划](docs/mvp-2.md)

## 构建与运行

使用 Go 1.26 或更高版本。在仓库根目录执行以下命令，将 URL 换成你的本地测试服务。

```sh
CGO_ENABLED=0 go build -trimpath -o mini-k6 ./cmd/mini-k6
./mini-k6 run --url http://127.0.0.1:8080/health --vus 4 --iterations 100
go test ./...
```

`--vus` 和 `--iterations` 均默认为 1，总迭代数应大于等于 VU 数。每个 VU 复用自己的连接池。单请求默认超时 60 秒，调度器使用 shared-iterations 的默认 10 分钟运行上限和 30 秒优雅停止期。

## 读取结果

程序在标准输出写入一行 JSON，诊断信息写入标准错误。一次迭代发起一次 GET，重定向可产生额外 HTTP 请求。

| JSON 字段 | 含义 |
| --- | --- |
| `status` | `completed`、`canceled` 或 `failed` |
| `iterations` | 完整完成的迭代数 |
| `http_reqs`、`failed_requests` | 采样的请求总数与失败数。默认 HTTP 200–399 为预期响应，传输失败也计入失败数 |
| `http_req_failed` | 失败数除以请求数。例如 `0.01` 表示 1% |
| `http_req_duration_p95_ms` | 请求发送、等待、接收总耗时的 p95，单位为毫秒 |

无请求样本时，失败率和 p95 均为 `null`。HTTP 失败会计入摘要，完成全部迭代后正常退出。Ctrl+C 会取消进行中的请求，收齐已经产生的样本，输出部分摘要。退出码分别为 0（完成）、1（运行失败）、2（参数错误）和 130（中断）。

## 架构与验收

| 项目文档 | 内容 |
| --- | --- |
| [压测平台架构](docs/platform-architecture.md) | 后续的中心端 sun、压力节点 flowers、负载分片、全局报告和异常终态 |
| [压测引擎架构](docs/engine-architecture.md) | 首版单机组件、Go VU 生命周期、HTTP 与迭代采样、取消与收尾 |
| [MVP 性能验收](docs/performance.md) | 对照原生 k6 的工作负载、测量方法、判定门槛和复测条件 |
