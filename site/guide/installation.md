# 安装

Pulse Durable 需要 Go 1.26 或更高版本。本页说明如何运行当前源码的示例。安装已发布版本时，请使用对应标签下的文档。 [GitHub Releases](https://github.com/Luo-root/pulse-durable/releases)

## 1. 检查前置条件

```sh
go version
```

预期 `go1.26.0` 或更新版本。下载模块需要访问 Go 模块代理或 GitHub；失败时先检查网络与 `GOPROXY`。

## 2. 使用配对源码

将 Pulse 和 Durable 源码放在示例目录的同一父目录，目录名分别为 `pulse` 和 `pulse-durable`。Durable 根模块的 `go.mod` 指定 Pulse `v0.5.3-0.20261212135431-a1382a5eaf95`，对应提交 `a1382a5eaf95`。已有工作区可通过 `go work use` 加入相同目录。 [根模块依赖](https://github.com/Luo-root/pulse-durable/blob/main/go.mod)

```sh
mkdir durable-quickstart
cd durable-quickstart
go mod init example.com/durable-quickstart
go work init . ../pulse ../pulse-durable
```

### 激活源码工作区 {#activate-workspace}

在示例目录中，将当前终端的 `GOWORK` 指向刚创建的 `go.work`。此前设置了 `GOWORK=off` 的终端也可用这一步切换到源码工作区。使用已有工作区时，填写对应 `go.work` 的绝对路径。

PowerShell

```powershell
$env:GOWORK = (Join-Path (Get-Location).Path 'go.work')
go env GOWORK
```

POSIX Shell

```sh
export GOWORK="$(pwd)/go.work"
go env GOWORK
```

确认 `go env GOWORK` 输出了预期的文件路径，再运行示例。

SQLite、PostgreSQL 和 Distributed 教程还需要将各自的子模块加入 `go.work`。各子模块的 `go.mod` 记录独立构建所用的依赖。 [贡献指南](https://github.com/Luo-root/pulse-durable/blob/main/CONTRIBUTING.md)

### 迁移已有运行

当前代码使用 `Payload[flow.Site]`，历史声明可能写作 `Payload[pulse.Site]`。旧记录和 YAML 中的类型标签参与身份校验，应保留原值。先在记录副本上用相同的业务版本、输入和 Codec 验证 `Resume`。当前定义指纹失配时，`Resume` 和 `ResumeClaimed` 会按已知的类型移包规则重建整张图的旧指纹。匹配成功后，追加提交沿用该记录的 `Definition`、根作用域与修订链。未知定义、真实接线变化、业务版本、输入或 Codec 身份变化仍返回 `ErrConflict`。

`Inspect`、`Prepare` 和新建运行使用当前定义。回退时按记录原有定义选择配套的程序和配置，先验证目标程序能读取该记录。分布式任务按提交时的完整路由匹配，旧任务需要支持原路由的 Worker。保留对应 Worker 直到这些任务完成。 [旧记录验收 #163](https://github.com/Luo-root/pulse-durable/issues/163)

### 安装已发布版本

在独立 Go 模块中安装 Durable v0.1.0，并使用该标签下的文档和示例。 [v0.1.0 Release](https://github.com/Luo-root/pulse-durable/releases/tag/v0.1.0) · [v0.1.0 快速开始](https://github.com/Luo-root/pulse-durable/blob/v0.1.0/site/guide/quickstart.md)

```sh
go get github.com/Luo-root/pulse-durable@v0.1.0
```

根模块与子模块分别发布。复现此前的开发组合时，请使用对应提交的依赖和示例。 [历史安装页](https://github.com/Luo-root/pulse-durable/blob/5ebc1410845a04e5327047d28e568b0f11ed267b/site/guide/installation.md) · [SQLite](sqlite.md) · [PostgreSQL](postgresql.md) · [分布式入口](https://github.com/Luo-root/pulse-durable/blob/main/distributed/README.md)

## 3. 核对依赖

```sh
go list -m github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

独立安装时核对解析出的版本，Go 可能为已有项目选用更高版本。使用源码工作区时，核对模块实际加载的目录。

```sh
go list -m -f '{{.Dir}}' github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

在已通过 `go get` 安装依赖的独立模块中，可关闭工作区来核对 `go.mod` 解析出的版本。PowerShell 命令如下。

```powershell
$env:GOWORK = 'off'
go list -m github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

POSIX shell：

```sh
GOWORK=off go list -m github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

完成后恢复先前的环境设置。

## 4. 选择导入包

使用 `pulse.New`、`pulse.NewNode`、`pulse.NewKey`、`pulse.NewPort` 和 `pulse.NewRegistry` 创建对象。工作流类型、节点读写与运行操作用 `flow`，持久化和恢复用 `durable`。快速开始示例导入以下三个包。

```go
import (
    "github.com/Luo-root/pulse"
    durable "github.com/Luo-root/pulse-durable"
    "github.com/Luo-root/pulse/flow"
)
```

检查 `*fault.CheckpointError` 等共享错误时，再导入 `github.com/Luo-root/pulse/fault`。Durable 的运行冲突用 `durable.ErrConflict` 判断。 [错误处理](../reference/errors.md)

`durable.NewMemoryStore()` 用于进程内示例。本机持久存储可以选择 `filestore` 或 [SQLite](sqlite.md)，数据库存储见 [PostgreSQL](postgresql.md)。

## 常见问题

| 现象 | 处理方式 |
| --- | --- |
| `unknown revision v0.1.0` | 核对 Releases 与模块对应 tag；发布前使用开发 pin 或源码验证，不把下载失败归为 API 错误 |
| Go 版本过低 | 使用 Go 1.26 或更高版本 |
| 模块下载失败 | 检查网络、代理和模块地址 |
| `go list` 版本不同 | 检查 `go.mod`、工作区和更高的现有依赖 |
| 本地 `replace` 干扰 | 用独立模块核对公开版本 |

## 下一步

继续[快速开始](quickstart.md)或[进程退出后恢复](recovery.md)。升级业务定义或 Codec 前先核对[执行契约](../reference/execution.md)。
