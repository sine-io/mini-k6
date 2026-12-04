# mini-k6 压测平台架构

MVP 2 使用中心端 `sun` 和常驻节点 `flowers` 执行双节点任务。各节点运行同一纯 Go 压测引擎。管理端与节点经 HTTPS 访问跨机的 `sun`，使用各自的令牌。MVP 3 的 Web 控制台和 CLI 共用管理 API。中心端使用 SQLite 保存运行和批次，以全场样本判定阈值，并提供离线报告。MVP 4 在节点登记时上报执行器与场景指纹，用户可选择固定迭代数或固定 VU 时长。MVP 5 新增全场固定到达率，按节点汇总已完成与丢弃的迭代。

![sun 中心端、每机常驻的 flowers 节点与被测服务的架构图](figures/platform-architecture.png)

<details>
<summary>查看 Mermaid 图源</summary>

```mermaid
flowchart TB
    user["测试人员 · Web 或 CLI"]
    subgraph sun["sun · 中心端"]
        direction LR
        api["任务 API 与 Web 页面"]
        plan["场景版本校验与任务分片"]
        results["HTTP、完成及丢弃迭代汇总"]
        store[("任务、样本与报告")]
        api -->|创建、取消| plan
        api -->|查询结果| results
        plan -->|运行状态| store
        results -->|保存报告| store
    end
    subgraph fleet["flowers · 每机一份"]
        direction LR
        agent["常驻节点代理与本机场景"]
        engine["纯 Go 压测引擎"]
        agent <-->|执行分片、返回样本| engine
    end
    target["被测 HTTP / HTTPS 服务"]
    user -->|提交、查询| sun
    sun <-->|指令、心跳、样本| fleet
    fleet -->|引擎发起 HTTP 请求| target
    classDef engine fill:#e5f3ec,stroke:#317154,color:#143827
    class engine engine
```

</details>

绿色节点是纯 Go 引擎在平台中的复用位置。单机 CLI 直接调用同一个引擎。下方数据流对应仓库当前的实现。

## 一次分布式运行

```mermaid
flowchart LR
    cli["管理 CLI / Web 控制台"] -->|提交、查询、取消| sun["sun · 运行状态与全局统计"]
    sun -->|计划、批次、报告| db[("SQLite")]
    a["flowers A · 纯 Go 引擎"] <-->|轮询、心跳、样本、结束记录| sun
    b["flowers B · 纯 Go 引擎"] <-->|轮询、心跳、样本、结束记录| sun
    a -->|本机 GET 或 POST| fixture["被测服务"]
    b -->|本机 GET 或 POST| fixture
```

1. **下发计划。** 管理员选择在线节点与执行器，命名场景须在所有选中节点上匹配版本和配置指纹。所有节点接收同一份全局预算与分片序列，各自运行指定区段。例如 4 个 VU、100 次迭代等分给两个节点，每个承担 2 个 VU、50 次迭代。若改为固定 4 VU、30 秒，则每个节点保持 2 个 VU、按实际完成次数上报。固定到达率任务则按 k6 的执行区段分摊全场启动时间。[命名 HTTP 场景](mvp-4.md) · [固定到达率](mvp-5.md)
2. **启动与停止。** 各节点初始化本机调度器并上报就绪。全员就绪后，`sun` 通过节点的下一次轮询返回开始指令。用户取消时，节点中断本机执行，并上报尾部样本和结束记录。
3. **汇总。** `sun` 按运行、节点、批次序号去重，通过 k6 指标 Sink 汇总计数、失败率和全局 p95。失败率分母为收到的 `http_req_failed` 有效样本数，p95 使用所有节点的原始耗时。
4. **确定终态。** 结束记录声明末批序号。租约超时或批次缺失时，`sun` 停止其余分片并返回 `incomplete`。已收到的样本仍可查询。中心端一次执行一个运行。每个批次提交到 SQLite 后才确认，重启时根据已确认的批次恢复报告。运行中断时保留部分指标，标记 `interrupted`。正常完成后评估全场阈值。固定到达率完整运行且没有丢弃时，丢弃计数为零。[持久化与报告](mvp-3.md)
