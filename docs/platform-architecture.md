# mini-k6 压测平台架构

第一版 MVP 交付单机纯 Go 引擎，可从本地 CLI 启动。下图展示后续完整平台的设计。每台压力机常驻一个 `flowers`，直接运行二进制或同一二进制的 Docker 镜像。节点主动连接中心端 `sun`，物理机和虚拟机可直接加入。

![sun 中心端、每机常驻的 flowers 节点与被测服务的架构图](figures/platform-architecture.png)

<details>
<summary>查看 Mermaid 图源</summary>

```mermaid
flowchart TB
    user["测试人员 · Web 或 CLI"]
    subgraph sun["sun · 中心端"]
        direction LR
        api["任务 API 与 Web 页面"]
        plan["节点登记与任务分片"]
        results["指标汇总与阈值判定"]
        store[("任务、样本与报告")]
        api -->|创建、取消| plan
        api -->|查询结果| results
        plan -->|运行状态| store
        results -->|保存报告| store
    end
    subgraph fleet["flowers · 每机一份"]
        direction LR
        agent["常驻节点代理"]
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

绿色节点是首版引擎在平台中的复用位置。单机模式由 CLI 直接调用同一个引擎。图中的控制与上报箭头表示数据流向，两类消息都可以经由节点发起的认证连接传输。

## 一次运行

1. **下发计划。** `sun` 保存运行 ID、已编译的 Go 场景名、参数和全场负载。它挑选支持该场景及版本的节点，为每个节点分配互不重叠的执行区间。所有节点使用同一份全局计划与分片序列。例如，全场 4 个 VU、100 次迭代等分给两台机器时，每台承担 2 个 VU、50 次迭代。
2. **启动与停止。** 各 `flowers` 确认分片就绪后，`sun` 发出开始指令。节点按运行 ID 和分片 ID 识别重复指令。用户取消时，节点将取消信号传给本机引擎，收齐尾部样本后上报结束记录。
3. **汇总与展示。** `sun` 按运行 ID、分片 ID 和批次序号去重。请求数求和，失败率用全场失败数除以全场请求数，p95 用同一指标与标签范围下的合并耗时样本计算。首个分布式版本可先上报批量原始样本，后续再评估聚合数据格式。
4. **确定终态。** 结束记录声明最后一个批次序号。所有分片结束且批次收齐后，`sun` 才发布完整报告，并按任务配置判定全场阈值。运行失败、用户取消或超时后仍缺分片时，页面分别说明原因和数据完整性，已收到的结果仍可查看。
