# MVP 2 · 双节点分布式执行（v0.2.0）

使用者向一个 `sun` 提交一次内置 HTTP GET 场景，两台机器各运行一个常驻 `flowers`，共同消费一份全局迭代预算。交付一个包含请求总数、失败率、全局 p95 和数据完整性状态的 CLI 报告。单机模式继续使用现有入口。[GitHub 里程碑与进度](https://github.com/sine-io/mini-k6/milestone/2)

## 交付顺序与复用位置

| 工作项 | 直接复用 | 需要接入的部分 | 验收 |
| --- | --- | --- | --- |
| [1. 执行分片](https://github.com/sine-io/mini-k6/issues/2) | [ExecutionTuple 与分片序列](../lib/execution_segment.go)、[shared-iterations](../lib/executor/shared_iterations.go) 的 `GetVUs`、`GetIterations`、`HasWork` | 给引擎传入同一份全局配置、完整序列和本机区段。运行完成时用本机应完成的迭代数核对摘要 | 4 VU / 100 轮等分为 50 + 50。用奇数预算验证取整。当可用 VU 少于节点数时，零工作分片可正常结束 |
| [2. sun 与 flowers](https://github.com/sine-io/mini-k6/issues/3) | [Scheduler.Init / Run](../internal/execution/scheduler.go)、[Go Runner 与 HTTP 执行](../engine/runner.go)、已有的 context 取消和样本收尾 | 节点主动建立认证连接，登记节点与引擎版本。按运行 ID 和分片 ID 下发参数，待节点完成 Init、上报 ready 后统一放行 Run。记录节点实际启动时间 | 两台真实机器各启动一个二进制。重复收到开始指令只执行一次；用户取消能停止两台；失联能定位到分片 |
| [3. 全场结果](https://github.com/sine-io/mini-k6/issues/4) | [k6 指标样本](../metrics/sample.go)、[CounterSink、RateSink、TrendSink](../metrics/sink.go) | 给现有样本消费者增加按批上报，耗时保留原始毫秒值。sun 按运行、分片、批次序号去重，并按结束记录检查是否收齐 | 请求数求和，失败率用总失败数除以有效样本数，全局 p95 用合并样本的 `P(0.95)`。重复、乱序、缺批均可复测 |
| [4. 双机验收](https://github.com/sine-io/mini-k6/issues/5) | [现有回归用例](../engine/engine_test.go)、[原生 k6 对照方法](performance.md)、[上游来源核验](../tools/check-upstream.sh) | 增加双节点编排、故障用例和服务端独立计数。记录拓扑、机器配置、版本及每轮结果 | 全场 100 次请求中固定一次 503，报告为 1%；移除一台未上报完的节点，报告为数据不完整。另测节点上报开销，归档性能对照的通过、回退或证据不足结论 |

第一项先在单机进程内验证分片。第二、三项可并行开发，第四项收口。Web 看板、更多协议与负载模型、任务中途重新分片分配到后续里程碑。本版场景已编译进节点，只分发场景标识和运行参数。

## 可复用代码的边界

- **分片与统计用原版实现。** `GetIterations` 会按分配到的 VU 数调整每个分片的迭代预算。节点只上报本机摘要会丢失分布，所以在现有采样通道上取数。用一组分布明显不同的双节点样本验证全局 p95。
- **跨机协调先核对已有实现。** 当前 k6 的 [local.Controller](../internal/execution/local/controller.go) 用于单机同步。社区项目 k6-fleet 已有可比对的 `Ready/Resume/Stop` 消息和失联测试；其代理通过标准输入输出收发消息并启动外部 k6 子进程。实现时逐项检查能直接保留的片段与测试，复用第三方代码时保留 MIT 许可和来源。常驻节点连接、任务幂等和完整性检查按本项目接口接入。[协议](https://github.com/Jwrede/k6-fleet/blob/302ff515a5d59de923429c6fa92e4d1bfad3225d/internal/proto/proto.go) · [代理](https://github.com/Jwrede/k6-fleet/blob/302ff515a5d59de923429c6fa92e4d1bfad3225d/internal/agent/agent.go) · [端到端测试](https://github.com/Jwrede/k6-fleet/blob/302ff515a5d59de923429c6fa92e4d1bfad3225d/internal/controller/fake_e2e_test.go)
- **每项引擎改动注明上游位置。** 直接调用现有函数，或迁入与 JS 无关的原函数。确需适配时在审查中说明依赖和语义差异，使用项目已有的来源核验脚本检查保留下来的上游文件。[源码来源说明](../NOTICE.md)
