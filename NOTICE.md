# 上游源码与许可

mini-k6 单机引擎包含 Grafana k6 及其贡献者的源码。基线为 k6 v2.4.0，提交为 `dd9395906d48437a8d7ab53e309afa47ad8d67e0`。k6 以 GNU Affero General Public License 第 3 版发布，仓库根目录保留上游许可证全文。[上游提交](https://github.com/grafana/k6/tree/dd9395906d48437a8d7ab53e309afa47ad8d67e0) · [许可证全文](LICENSE.md)

## 2026-11-30 的修改

- 从上游提取 `errext/`、`internal/`、`lib/`、`metrics/` 下当前保留的 Go 源文件。仓库内的相对路径对应上述提交中的路径。模块内导入路径调整为 `github.com/sine-io/mini-k6`。
- `lib/executor/` 仅保留共享迭代执行器及其公共辅助代码。上游的一秒最短时限定义来自裁掉的 constant-vus 执行器，现位于同包的 `helpers.go`。
- `internal/execution/scheduler.go` 使用运行上下文直接执行场景。移除调度过程中的 OpenTelemetry 场景跨度和初始化状态中的遥测、事件与密钥后端字段。`lib/archive.go` 仅保留满足 Runner 方法签名所需的类型。
- `engine/` 和 `cmd/mini-k6/` 提供本项目的 Go 场景执行、HTTP 适配、摘要与命令行入口。第三方 Go 依赖的具体版本见 [go.mod](go.mod)，各依赖的许可证随对应模块源码提供。

## 怎样核对代码来源

| 对照对象 | 从 k6 保留的 Go 文件 | 字节完全相同 | 仅模块导入路径不同 | 有裁剪或适配 |
| --- | ---: | ---: | ---: | ---: |
| 已发布的 mini-k6 v0.1.0 | 84 | 56 | 21 | 7 |
| MVP 1 复用修订 | 85 | 57 | 23 | 5 |
| MVP 4 | 86 | 57 | 24 | 5 |
| MVP 5 | 88 | 57 | 25 | 6 |

表中逐一比较 `errext/`、`internal/`（本项目的 `internal/fleet/` 除外）、`lib/`、`metrics/` 下保留的非测试 Go 文件与上游同路径文件。v0.1.0 另有 3 个本项目的生产文件（CLI、运行入口与汇总、Go Runner 与 VU）以及 4 个测试文件。

双节点版本直接调用上述源码中的 `ExecutionSegment.Split`、`ExecutionTuple`、共享迭代和固定 VU 执行器、调度器和指标 Sink。节点注册、启动同步、运行租约、跨进程样本传输与去重位于项目自有的 `internal/fleet/`。纯 Go 场景入口和采样批次适配位于 `engine/`。

本次修订恢复了上游的 `base_config.go`、`shared_iterations.go` 和公共常量定义。共享迭代的工作分配、HTTP 传输与分阶段计时、指标的计数和百分位实现都直接使用 k6 源码。本地摘要调用各指标已有的 `CounterSink`、`RateSink` 和 `TrendSink`。Go Runner 从上游 JS Runner 提取了纯 Go 函数 `iterationSamples`，并沿用其 VU 执行与归还之间的通道互斥逻辑。场景入口、每个 VU 的网络状态装配、CLI 参数和 JSON 输出适配本项目的纯 Go 接口。[上游 Runner](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/internal/js/runner.go) · [上游指标聚合](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/metrics/sink.go)

| 现存的六个差异文件 | 保留差异的原因 |
| --- | --- |
| `internal/execution/scheduler.go` | 使用原版调度器并移除 OpenTelemetry 场景追踪 |
| `lib/executor/helpers.go` | 保留已接入模型的辅助函数，公开固定到达率的原版计时器周期供计划校验使用 |
| `lib/executor/ramping_arrival_rate.go` | 保留固定到达率执行器所用的 `activeVUPool` 及其方法 |
| `lib/archive.go` | 保留 Runner 接口所需的归档类型，场景随二进制编译 |
| `lib/test_state.go`、`lib/vu_state.go` | 裁掉遥测、扩展服务等未接入组件的状态字段 |

在 mini-k6 仓库根目录执行以下命令。已有 k6 Git 仓库且包含固定提交时，可以直接传入其路径。

```sh
git clone --depth 1 --branch v2.4.0 https://github.com/grafana/k6.git ../k6-v2.4.0
./tools/check-upstream.sh ../k6-v2.4.0
```

核验脚本读取固定提交的 Git 对象，逐文件比较源码，并检查六个已审查差异的内容指纹、许可证和 `iterationSamples` 函数体。出现新的差异会返回非零退出码。新增引擎能力时先查固定版本中的现有入口和纯 Go 函数。直接复用受 JS 运行时或其他已裁组件限制时，在代码审查中注明上游位置及适配理由。修改上述六个文件时，同时更新差异说明和指纹。

## MVP 3 的控制端依赖

全局阈值调用仓库已保留的 k6 v2.4.0 `metrics.Thresholds`。离线报告使用该版本固定的 `github.com/grafana/xk6-dashboard-assets v0.1.2`，HTML 数据注入部分适配自 `internal/dashboard/report.go` 并保留原文件的署名。管理页面直接使用本项目的节点和运行 API。[上游报告实现](https://github.com/grafana/k6/blob/v2.4.0/internal/dashboard/report.go) · [报告前端及许可](https://github.com/grafana/xk6-dashboard-assets/tree/v0.1.2)

`sun` 使用 `modernc.org/sqlite v1.64.0` 实现纯 Go 持久化。数据库驱动注册在控制端入口。[驱动及第三方许可清单](https://pkg.go.dev/modernc.org/sqlite@v1.64.0?tab=licenses)

## MVP 4 的固定并发模型

`lib/executor/constant_vus.go` 直接取自同一 k6 提交，仅替换模块导入路径。固定 VU 的初始化、按时停止发起迭代以及等待在途迭代完成均由原版执行器负责。原先移至 `helpers.go` 的最短时限常量随该文件恢复。节点按 k6 的 VU 分片分配请求预算，项目的 Go Runner 在发送请求前执行预算检查。[上游固定 VU 执行器](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/lib/executor/constant_vus.go)

## MVP 5 的固定到达率模型

`lib/executor/constant_arrival_rate.go` 和基线提交仅有模块导入路径差异。`activeVUPool` 的完整定义及方法直接提取自同一提交的 `ramping_arrival_rate.go`。启动时间、分片条带、动态 VU 分配及 `dropped_iterations` 采样均使用 k6 的实现。mini-k6 通过 `ArrivalInterval` 调用上游计时函数，验证计划能用纳秒精度表示，并为控制端计算每个分片可上报的调度次数。[上游固定到达率执行器](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/lib/executor/constant_arrival_rate.go) · [上游 VU 池](https://github.com/grafana/k6/blob/dd9395906d48437a8d7ab53e309afa47ad8d67e0/lib/executor/ramping_arrival_rate.go#L530-L591)
