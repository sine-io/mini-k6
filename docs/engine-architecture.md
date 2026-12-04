# mini-k6 压测引擎架构

mini-k6 提供独立运行的 Go 二进制。节点本地配置提供 HTTP 请求，计划指定负载模型，可采用总迭代数、固定虚拟用户数（VU）与时长，或全场迭代到达率。场景逻辑用 Go 编写，负载调度、HTTP 分阶段计时和指标计算复用 k6 v2.4.0。单机 CLI 与分布式节点共用这条执行路径。

## 一次运行的数据流

![单机纯 Go 引擎从 CLI、VU 调度、HTTP 执行到本机结果的架构图](figures/engine-architecture.png)

<details>
<summary>查看 Mermaid 图源</summary>

```mermaid
flowchart TD
    C["CLI 或 flowers · 计划与本机 HTTP 场景"] --> E["单机引擎入口<br/>校验参数并创建本次运行的状态"]
    E --> S["k6 调度器和执行器<br/>共享迭代、固定 VU、固定到达率"]
    S --> G["Go Runner 与每个 VU<br/>执行本机 GET 或 POST"]
    G --> H["HTTP 适配层<br/>调用 httpext.MakeRequest"]
    H <-->|HTTP 或 HTTPS| T["被测服务"]
    H -->|请求耗时与结果| M["本次运行的样本通道"]
    G -->|迭代次数与耗时| M
    S -->|丢弃迭代等调度指标| M
    M --> A["指标聚合<br/>请求、完成与丢弃迭代、失败率、p95"]
    A --> R["本机摘要与退出状态"]
```

</details>

| 组件 | 职责 |
| --- | --- |
| 单机引擎入口 | 为每次运行创建独立的指标注册表、内置指标、样本通道和本地执行控制器。先启动样本消费者，再初始化和运行调度器。 |
| 调度器与执行器 | 复用 `internal/execution` 和 `lib/executor`。`shared-iterations` 让所有 VU 共享全场迭代数，`constant-vus` 让各分片在指定时长内保持分配的 VU 数，`constant-arrival-rate` 按分片的启动时间调度并记录 VU 不足时的丢弃。 |
| Go Runner 与 VU | 实现 `lib.Runner`、`lib.InitializedVU` 和 `lib.ActiveVU`。每个 VU 持有自己的网络状态，包括连接池、Cookie Jar 和标签。完成一轮场景时发送 `iterations` 与 `iteration_duration` 样本。 |
| HTTP 适配层 | 将场景请求转换成 `httpext.ParsedHTTPRequest`，带上运行上下文和 VU 状态调用 `MakeRequest`。由上游 HTTP 路径记录请求数、阶段耗时和请求失败样本。 |
| 指标与结果 | 消费 k6 的指标样本并使用 `metrics` 聚合器。摘要呈现完成迭代、丢弃迭代、请求数、失败请求比例和 HTTP 请求耗时 p95。 |

在独立 Go 模块 `github.com/sine-io/mini-k6` 中迁入所需上游源码、改写仓内导入路径并保留上游许可证和版权声明。调度器位于 `internal`，`lib.Runner.HandleSummary` 的签名也引用内部类型。上游测试中的 `MiniRunner` 展示了纯 Go VU 的激活和归还过程，可作为实现参照。[Runner 接口](https://github.com/grafana/k6/blob/v2.4.0/lib/runner.go) · [测试用 MiniRunner](https://github.com/grafana/k6/blob/v2.4.0/internal/lib/testutils/minirunner/minirunner.go)

## 取消、失败与收尾

- **用户取消任务时**，CLI 将中断信号传给运行上下文，VU 将取消传到进行中的 HTTP 请求。场景退出后通过停用回调将 VU 归还一次。只把完整执行的迭代计入完成数，摘要标出运行被中断。
- **计算 HTTP 失败率时**，适配层显式传入预期状态判断。沿用 k6 默认范围，HTTP 200–399 计为成功。对于产生 `http_req_failed` 样本的请求，失败记 1，成功记 0。按样本总数计算比例，保留请求耗时的原始分布供 p95 使用。[预期状态默认值](https://github.com/grafana/k6/blob/v2.4.0/js/modules/k6/http/response_callback.go) · [HTTP 采样](https://github.com/grafana/k6/blob/v2.4.0/lib/netext/httpext/transport.go)
- **任务结束时**，引擎等待执行器、VU 和周期性 VU 采样退出，关闭样本通道，等待最后一批样本送达指标引擎，输出摘要。参数无效、执行错误和主动中断分别标明原因。HTTP 500 计入失败率，单次请求的状态码与整个任务的退出状态分别处理。[上游运行收尾顺序](https://github.com/grafana/k6/blob/v2.4.0/internal/cmd/run.go#L334-L380)

## 分片入口

分布式节点通过 `engine.RunShard` 接入。它用 k6 的 `ExecutionTuple` 和选定的执行器计算本节点的 VU 配额；定次模型分配迭代数，定时模型分配请求上限，在 `Scheduler.Init` 与 `Scheduler.Run` 之间等待开始指令。即使该节点的分片分到零次迭代，也参与就绪与收尾。

```mermaid
flowchart LR
    worker["flowers · 全局计划和本机区段"] --> tuple["ExecutionTuple · 本机 VU 和迭代预算"]
    tuple --> init["Scheduler.Init · 初始化"]
    init --> ready["ready · 等待 sun 放行"]
    ready --> run["Scheduler.Run · 执行本机分片"]
    run --> samples["k6 样本通道"]
    samples --> summary["本机摘要"]
    samples --> batch["计数增量和原始耗时 · 批量上报"]
```

采样线程使用同一通道生成本机摘要和上报批次。它保留 HTTP 耗时原始值，节点结束前刷新尾部批次。分片使用节点本机的目标 URL、请求头和固定 JSON 请求体，并关闭 HTTP 重定向。跨节点统计和结束确认由 `sun` 负责。[30 秒 POST 验收](mvp-4.md) · [分片代码](../engine/shard.go) · [全局聚合](../internal/fleet/aggregate.go)

## 验收

用本地测试服务做确定性验收。1 个 VU 共执行 10 轮，每轮请求一次。前 9 次返回 200，第 10 次返回 500。预期服务收到 10 次请求，摘要记 10 次迭代、10 次请求、10% 请求失败率。再让服务阻塞一轮并中断任务，验证请求能取消，程序能退出，摘要保留已完成的样本。

首版构建验收使用 `CGO_ENABLED=0 go build` 构建 CLI，并通过 `go list -deps` 检查该入口的依赖树中已移除 Sobek 和 k6 的 JS 包。

分片验收同时检查奇数 VU 的配额、零工作分片、采样重试、缺批和节点失联。[双节点验收](distributed-acceptance.md)
