# mini-k6

mini-k6 的首个里程碑是可独立构建的纯 Go 单机 HTTP 压测引擎。内置 Go 场景随二进制编译，命令行指定目标地址、虚拟用户数和总迭代数。调度、HTTP 计时和指标聚合以 Grafana k6 v2.4.0 为基线。

| 项目文档 | 内容 |
| --- | --- |
| [压测平台架构](docs/platform-architecture.md) | 后续的中心端 sun、压力节点 flowers、负载分片、全局报告和异常终态 |
| [压测引擎架构](docs/engine-architecture.md) | 首版单机组件、Go VU 生命周期、HTTP 与迭代采样、取消与收尾 |
| [MVP 性能验收](docs/performance.md) | 对照原生 k6 的工作负载、测量方法、判定门槛和复测条件 |

当前提交提供设计与验收方案。性能结论随候选二进制、原始记录和实测报告一同归档。项目的 Git 远端为 `https://github.com/sine-io/mini-k6.git`。
