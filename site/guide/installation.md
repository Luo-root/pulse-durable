# 安装

Pulse Durable 需要 Go 1.26 或更高版本。这里列出可下载的开发依赖和当前源码的接入方式。正式版本见 [GitHub Releases](https://github.com/Luo-root/pulse-durable/releases)。

## 1. 检查前置条件

```sh
go version
```

预期 `go1.26.0` 或更新版本。下载模块需要访问 Go 模块代理或 GitHub；失败时先检查网络与 `GOPROXY`。

## 2. 安装根开发提交与验证子模块源码

普通示例和使用 `core/flow`、`core/errors` 的示例可以使用下列公开开发提交。请在同一个模块中指定两项依赖，因为更早的 Durable 仍使用旧的 `Graph.Validate` 签名。

```sh
mkdir durable-quickstart
cd durable-quickstart
go mod init example.com/durable-quickstart
go get github.com/Luo-root/pulse-durable@v0.1.1-0.20261210105757-12e37e1e443a github.com/Luo-root/pulse@v0.5.3-0.20261210130735-b6a8c0962c4c
```

升级已有应用时，先用旧记录的副本验证 `Resume`。Pulse 类型移入 `core/flow` 后，使用此类类型作为泛型参数的业务键可能有不同的定义指纹，例如 `Payload[pulse.Site]`。即使业务版本、输入及 Codec 相同，`Resume` 也会对指纹不匹配的记录返回 `ErrConflict`。保留原记录及对应的二进制和配置，以便恢复受影响的运行。 [旧记录兼容性跟踪 #163](https://github.com/Luo-root/pulse-durable/issues/163)

要验证当前 SQLite、PostgreSQL 或 Distributed 源码，将应用、Durable 根模块及所需的子模块纳入同一 `go.work`。各子模块的 `go.mod` 记录独立构建所用的 Pulse 和 Durable 依赖。工作区命令见[贡献指南](https://github.com/Luo-root/pulse-durable/blob/main/CONTRIBUTING.md)。

### 旧开发版本

此前验证的完整子模块可在一个单独项目中配合其原有依赖安装。以下提交使用收窄前的 Pulse API。

```sh
go get github.com/Luo-root/pulse-durable@v0.1.1-0.20261108162459-ccc90d4b53c3
go get github.com/Luo-root/pulse-durable/sqlitestore@v0.1.1-0.20261108164227-4babad07420f
go get github.com/Luo-root/pulse-durable/postgresstore@v0.1.1-0.20261108164227-4babad07420f
go get github.com/Luo-root/pulse-durable/distributed@v0.0.0-20261108164227-4babad07420f
```

根和子模块分别发布。当前使用见 [SQLite](sqlite.md)、[PostgreSQL](postgresql.md) 与[分布式入口](https://github.com/Luo-root/pulse-durable/blob/main/distributed/README.md)。

## 3. 核对依赖

```sh
go list -m github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

将结果与第 2 节的版本核对。Go 可能为已有项目选用更高版本。使用源码工作区时，可查看模块实际加载的目录。添加源码后再执行 `go mod tidy`，否则它会移除未使用的依赖。

```sh
go list -m -f '{{.Dir}}' github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

独立核对模块时，可暂时关闭工作区。PowerShell：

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

以下为导入片段，不是完整程序：

```go
import (
    "github.com/Luo-root/pulse"
    durable "github.com/Luo-root/pulse-durable"
)
```

`durable.NewMemoryStore()` 用于进程内示例；本机持久存储可以选择 `filestore` 或 [SQLite](sqlite.md)，数据库存储见 [PostgreSQL](postgresql.md)。添加完整代码后再执行 `go mod tidy`。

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
