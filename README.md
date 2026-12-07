[English](README_en.md) | [中文](README.md)

<p align="center">
  <img src=".github/assets/logo.svg" alt="Pulse Durable" width="360">
</p>

<p align="center">Pulse 工作流的检查点存储与恢复</p>

<p align="center">
  <a href="https://go.dev/"><img src="https://img.shields.io/badge/Go-1.26%2B-2563eb" alt="Go 1.26+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-2563eb" alt="MIT license"></a>
  <a href="https://luo-root.github.io/pulse-durable/"><img src="https://img.shields.io/badge/docs-中文%20%7C%20English-2563eb" alt="双语文档"></a>
</p>

<p align="center">
  <a href="https://github.com/Luo-root/pulse-durable/stargazers"><img src="https://img.shields.io/github/stars/Luo-root/pulse-durable?style=social" alt="Stars"></a>
  <a href="https://github.com/Luo-root/pulse-durable/graphs/contributors"><img src="https://img.shields.io/github/contributors/Luo-root/pulse-durable?style=social" alt="Contributors"></a>
</p>

Pulse Durable 为 [Pulse](https://github.com/Luo-root/pulse) 工作流提供检查点存储与恢复。你仍然使用 Pulse 定义图、节点和输入输出，通过 Durable 的 `Run` 创建一次运行，通过 `Resume` 恢复已有运行。

完整节点链的检查点被存储确认后，输出才会发布给下游。恢复会复用有效作用域内已确认的节点成果，未确认的节点从函数开头重新执行。Durable 不保存 Go 调用栈，也不自动撤销数据库写入、HTTP 请求等外部副作用。

## 安装

本文描述当前**尚未发布的源码 checkout**，需要 **Go 1.26 或更高版本**，根模块的 Pulse 依赖见 `go.mod`。当前示例按[贡献指南](CONTRIBUTING.md)使用源码工作区验证。

相应 tag 的状态以 [GitHub Releases](https://github.com/Luo-root/pulse-durable/releases) 为准。当前可下载的根开发提交是 `v0.1.1-0.20261108162459-ccc90d4b53c3`，包含本轮根包契约；它是公开提交伪版本，不是发布 tag：

```sh
go get github.com/Luo-root/pulse-durable@v0.1.1-0.20261108162459-ccc90d4b53c3
```

可选后端是独立模块，go.mod 已固定这个根开发 pin。SQLite 与独立 PostgreSQL 的完整开发提交均已解析为 `v0.1.1-0.20261108164227-4babad07420f`，distributed 为 `v0.0.0-20261108164227-4babad07420f`；这些是公开开发伪版本，不是发布 tag。全新消费者已在 `GOWORK=off`、无 replace 下下载完整模块，核对四个版本并通过接口装配、snapshot2 与 `go test -race .`（4.858s）。安装命令见[安装](site/guide/installation.md)；完整使用见 [SQLite](site/guide/sqlite.md) 与 [PostgreSQL](site/guide/postgresql.md)，源码验证见[贡献指南](CONTRIBUTING.md)。

## 最小示例

下面的 `main.go` 声明一个输入和一个出口，运行“加一”节点，再读取本次执行的出口。`MemoryStore` 仅用于最小演示；跨进程恢复请使用持久存储。

```go
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/Luo-root/pulse"
	durable "github.com/Luo-root/pulse-durable"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	runtime, err := durable.New(durable.NewMemoryStore(), durable.NewCodecs())
	if err != nil {
		return err
	}
	input := pulse.NewKey[int]("input")
	output := pulse.NewKey[int]("output")
	graph, err := pulse.New("quickstart", "Add one")
	if err != nil {
		return err
	}
	if err := graph.DeclareInput(pulse.NewPort(input)); err != nil {
		return err
	}
	if err := graph.DeclareOutput(pulse.NewPort(output)); err != nil {
		return err
	}
	if err := graph.Add(pulse.NewNode("add", "Add one",
		pulse.Requires(input), pulse.Provides(output),
		func(rc *pulse.RunCtx) error {
			value, err := pulse.Get(rc, input)
			if err != nil {
				return err
			}
			return pulse.Set(rc, output, value+1)
		})); err != nil {
		return err
	}
	var inputs pulse.Inputs
	if err := pulse.Seed(&inputs, input, 41); err != nil {
		return err
	}
	execution, err := runtime.Run(context.Background(), graph, inputs,
		durable.RunOptions{RunID: "quickstart-001", Version: "increment/1"})
	if err != nil {
		return err
	}
	value, state, err := pulse.ReadOutput(execution, output)
	if err != nil {
		return err
	}
	if state != pulse.SlotStateReady {
		return fmt.Errorf("unexpected output state: %s", state)
	}
	fmt.Println("result:", value, state)
	return nil
}
```

在已安装依赖的模块中执行：

```sh
go run .
```

预期输出：

```text
result: 42 ready
```

从空目录开始的完整步骤见[快速开始](site/guide/quickstart.md)。要观察真正退出进程再恢复的效果，请继续[进程退出后恢复](site/guide/recovery.md)；该教程使用文件存储和两个独立进程。

## 文档地图

在线文档：[中文](https://luo-root.github.io/pulse-durable/) · [English](https://luo-root.github.io/pulse-durable/en/)。以下链接指向仓库内的文档源文件。

| 任务 | 文档 |
| --- | --- |
| 了解定位与阅读顺序 | [指南概览](site/guide/index.md) |
| 了解当前 checkout、公开依赖与发布状态 | [安装](site/guide/installation.md) |
| 完成第一次运行并读取出口 | [快速开始](site/guide/quickstart.md) |
| 保留检查点并在新进程中恢复 | [进程退出后恢复](site/guide/recovery.md) |
| 组合子图并理解 Retry 恢复 | [子图与重试](site/guide/subgraphs.md) |
| 保存业务结构体与自定义类型 | [值编码](site/guide/codecs.md) |
| 使用文件存储或实现 Store | [存储](site/guide/storage.md) |
| 使用 SQLite 并在新进程中恢复 | [SQLite 教程](site/guide/sqlite.md) |
| 使用 PostgreSQL 并管理连接与权限 | [PostgreSQL 教程](site/guide/postgresql.md) |
| 估算 1–10000 步的运行、存储与恢复成本，复跑同任务对照 | [规模与性能](site/guide/performance.md) · [评测源码与方法](benchmarks/README.md) |
| 核对 API、记录和错误规则 | [参考概览](site/reference/index.md)、[执行契约](site/reference/execution.md)、[数据模型](site/reference/data-model.md)、[错误处理](site/reference/errors.md) |

## 当前边界

- 支持普通值、受管 `pulse.Stream[T]`、静态子图，以及节点 Retry 和消息重试预算的保存与恢复。`Resume` 延续剩余预算；已失败的父尝试下的子成果不会复用。
- 流消息先可靠追加再交付；`HandleMessage` 的输入确认、显式 `SetMessageState` 状态和输出在同一 `ChangeBatch` 的 `Apply` 事务中确认。消息贡献的普通值在恢复时认回完整节点暂存，仍等完整节点确认才发布，不重跑已 Ack 输入。活跃来源须声明 `WithStreamSource(id, true)`，按 `StreamWriter.Position()` 与 `SendAt` 续读；已完成来源会重建未确认尾部而不重跑业务体。
- `RunID` 和业务 `Version` 必须是非空 UTF-8 文本，非法文本在访问 Store 前作为参数错误拒绝；`Version` 不要求 SemVer 格式。恢复需要相同的定义、输入和编码契约；修改业务函数、闭包或切面语义时，需要升级业务版本。
- `filestore` 面向本机单宿主，依赖文件系统的独占锁和同目录原子替换。Acquire 持锁后清理本运行遗留的严格匹配暂存文件，清理错误会返回；已提交快照与批由 `.head` 引用确定权威状态。它不提供分布式租约、跨机器调度或断电持久性保证。`MemoryStore` 只验证进程内协议。
- 未确认节点的外部副作用可能重复。业务应使用幂等键、事务、去重或 outbox。Durable 不承诺 exactly-once 或 deterministic replay；宿主可按[组合指南](site/guide/composition.md)登记业务等待并 Cancel/Resume，库不内置唤醒服务。不支持 channel、函数或 `unsafe.Pointer` 值。
- 领域记录不携带格式版本，业务 `Version` 保留。可选 HistorySummaries/CommitIndex/Provenance 全 nil 是普通记录，任一出现须闭合；摘要与来源不是权限凭证。当前边界为 wire `2`、snapshot envelope `2`、Task 顶层 protocol `2` / payload_format `1`；旧字节明确拒绝并保留，不自动迁移、重签或重编码。Codec 编码消息元素、游标和显式状态，不编码流端点；普通值中嵌套 channel 的拒绝不变。
- 根包 `BuildHistoryCompressionBatch` 已实现权威记录重规划、完整精确 CAS 删除、同批 AppliedRevision/CommitIndex 与恢复闭包。`PlanHistoryCompression` 仍只读且 `Executable=false`；首次权威证据物化、distributed 语义压缩/floor/永久 receipt 与指定位置派生回放尚未完成。物理 compact、GC、retention、语义压缩和 Replay 各自独立，见[存储](site/guide/storage.md)。
- `RunOptions.BeforeStart` 在 Start 前供宿主登记 `pulse.SubscribeStream` 并启动读取任务；Run/Resume 仍阻塞 Wait 并持有 Session，读取任务须确认消息或显式停止。
- 检查点包含编码后的业务输出，并非加密容器。存储访问控制、备份与数据保留由宿主管理。

## 验证仓库

在仓库根目录、未启用本地工作区替换的环境中执行：

```sh
go build ./...
go vet ./...
go test -race -count=1 ./...
```

节点、子图与受管流的可运行示例集中在 [example_test.go](example_test.go)；真实进程退出与重启测试见 [integration/recovery_test.go](integration/recovery_test.go)。

## 参与项目

提交修改前请阅读[贡献指南](CONTRIBUTING.md)，社区交流遵守[行为准则](CODE_OF_CONDUCT.md)。安全漏洞请按[安全政策](SECURITY.md)私密上报。

## 许可

本项目采用 [MIT 许可](LICENSE)，Copyright © 2026 Luo-root。Logo 中的字体轮廓素材保留[第三方字体许可](.github/assets/FONT-LICENSE.txt)。

## ⭐ 支持 pulse-durable

为 Pulse 工作流提供检查点存储与恢复能力。

如果你在做长流程、需要跨进程恢复的执行，Star 一下能帮它被更多人看到 —— 对个人维护的开源项目帮助很大。

- 遇到问题或想要功能：[提交 issue](https://github.com/Luo-root/pulse-durable/issues)
- 觉得好用但暂时没需求：点右上角的 ⭐ 就够了
- 想参与开发：[贡献指南](CONTRIBUTING.md)

