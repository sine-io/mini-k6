# 上游源码与许可

mini-k6 单机引擎包含 Grafana k6 及其贡献者的源码。基线为 k6 v2.4.0，提交为 `dd9395906d48437a8d7ab53e309afa47ad8d67e0`。k6 以 GNU Affero General Public License 第 3 版发布，仓库根目录保留上游许可证全文。[上游提交](https://github.com/grafana/k6/tree/dd9395906d48437a8d7ab53e309afa47ad8d67e0) · [许可证全文](LICENSE.md)

## 2026-11-30 的修改

- 从上游提取 `errext/`、`internal/`、`lib/`、`metrics/` 下当前保留的 Go 源文件。仓库内的相对路径对应上述提交中的路径。模块内导入路径调整为 `github.com/sine-io/mini-k6`。
- `lib/executor/` 仅保留共享迭代执行器及其公共辅助代码。保留上游的一秒最短时限，并将这条常量定义移入共享迭代执行器文件。
- `internal/execution/scheduler.go` 使用运行上下文直接执行场景。移除调度过程中的 OpenTelemetry 场景跨度和初始化状态中的遥测、事件与密钥后端字段。`lib/archive.go` 仅保留满足 Runner 方法签名所需的类型。
- `engine/` 和 `cmd/mini-k6/` 提供本项目的 Go 场景执行、HTTP 适配、摘要与命令行入口。第三方 Go 依赖的具体版本见 [go.mod](go.mod)，各依赖的许可证随对应模块源码提供。
