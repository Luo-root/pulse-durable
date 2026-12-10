# Installation

Pulse Durable requires Go 1.26 or later. This page lists downloadable development dependencies and shows how to use the current source. For tagged releases, see [GitHub Releases](https://github.com/Luo-root/pulse-durable/releases).

## 1. Check prerequisites

```sh
go version
```

Expect `go1.26.0` or later. Downloads need a Go module proxy or GitHub; check connectivity and `GOPROXY` first if they fail.

## 2. Install the root development commit and validate submodule source

The following public development commits support ordinary examples and examples using `core/flow` or `core/errors`. Specify both dependencies in the same module because earlier Durable commits use the old `Graph.Validate` signature.

```sh
mkdir durable-quickstart
cd durable-quickstart
go mod init example.com/durable-quickstart
go get github.com/Luo-root/pulse-durable@v0.1.1-0.20261210105757-12e37e1e443a github.com/Luo-root/pulse@v0.5.3-0.20261210130735-b6a8c0962c4c
```

When upgrading an existing application, verify `Resume` on a copy of its old records first. Pulse types moved into `core/flow`, so keys with one of those types as a generic argument, such as `Payload[pulse.Site]`, may yield a different definition fingerprint. `Resume` returns `ErrConflict` for a mismatched fingerprint even when the business version, inputs, and codecs are the same. Keep the old records and their matching binary and configuration to recover affected runs. [Old-record compatibility #163](https://github.com/Luo-root/pulse-durable/issues/163)

To validate current SQLite, PostgreSQL, or Distributed source, put the application, the Durable root module, and the needed submodule in the same `go.work`. Each submodule's `go.mod` records the Pulse and Durable dependencies used by standalone builds. Follow the workspace commands in [Contributing](https://github.com/Luo-root/pulse-durable/blob/main/CONTRIBUTING.md).

### Earlier development versions

The previously validated submodule versions can be installed in a separate project with their original dependencies. These commits use the earlier Pulse API.

```sh
go get github.com/Luo-root/pulse-durable@v0.1.1-0.20261108162459-ccc90d4b53c3
go get github.com/Luo-root/pulse-durable/sqlitestore@v0.1.1-0.20261108164227-4babad07420f
go get github.com/Luo-root/pulse-durable/postgresstore@v0.1.1-0.20261108164227-4babad07420f
go get github.com/Luo-root/pulse-durable/distributed@v0.0.0-20261108164227-4babad07420f
```

The root module and submodules release independently. See [SQLite](sqlite.md), [PostgreSQL](postgresql.md), and the [distributed entry point](https://github.com/Luo-root/pulse-durable/blob/main/distributed/README.md) for current usage.

## 3. Inspect dependencies

```sh
go list -m github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

Compare the results with the versions in section 2. Go may select higher versions in an existing project. In a source workspace, check which source directories Go resolves. Run `go mod tidy` after adding source imports so it retains the dependencies you intend to use.

```sh
go list -m -f '{{.Dir}}' github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

Temporarily disable workspaces for an independent check. PowerShell:

```powershell
$env:GOWORK = 'off'
go list -m github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

POSIX shell:

```sh
GOWORK=off go list -m github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

Restore previous environment settings afterward.

## 4. Choose imports

This is an import fragment, not a complete program:

```go
import (
    "github.com/Luo-root/pulse"
    durable "github.com/Luo-root/pulse-durable"
)
```

Use `durable.NewMemoryStore()` for in-process examples, `filestore` or [SQLite](sqlite.md) for local persistence, and [PostgreSQL](postgresql.md) for database storage. Add complete source before running `go mod tidy`.

## Common problems

| Symptom | Action |
| --- | --- |
| `unknown revision v0.1.0` | Check Releases and the module-specific tag; before publication use development pins or source validation, not an API-error diagnosis |
| Go is too old | Use Go 1.26 or later |
| Module download fails | Check connectivity, proxy, and module address |
| `go list` reports another version | Check `go.mod`, workspaces, and higher existing dependencies |
| Local `replace` interferes | Check public versions in an independent module |

## Next steps

Continue with [Quick start](quickstart.md) or [Recovery after process exit](recovery.md). Before changing business definitions or codecs, check the [Execution contract](../reference/execution.md).
