# Installation

Pulse Durable requires Go 1.26 or later. This page lists downloadable development dependencies and shows how to use the current source. For tagged releases, see [GitHub Releases](https://github.com/Luo-root/pulse-durable/releases).

## 1. Check prerequisites

```sh
go version
```

Expect `go1.26.0` or later. Downloads need a Go module proxy or GitHub; check connectivity and `GOPROXY` first if they fail.

## 2. Use matching source checkouts

The current tutorials build workflows with `github.com/Luo-root/pulse/core/flow`. Put matching Pulse and Durable checkouts in the same parent directory as the example, named `pulse` and `pulse-durable`. With an existing workspace, add the same directories using `go work use`.

```sh
mkdir durable-quickstart
cd durable-quickstart
go mod init example.com/durable-quickstart
go work init . ../pulse ../pulse-durable
```

### Activate the source workspace {#activate-workspace}

From the example directory, set `GOWORK` in the current shell to the `go.work` file you just created. This also switches a shell that was set to `GOWORK=off` back to workspace mode. For an existing workspace, use the absolute path to its `go.work` file.

PowerShell

```powershell
$env:GOWORK = (Join-Path (Get-Location).Path 'go.work')
go env GOWORK
```

POSIX shell

```sh
export GOWORK="$(pwd)/go.work"
go env GOWORK
```

Run the example after `go env GOWORK` prints the expected file path.

The SQLite, PostgreSQL, and Distributed tutorials also add their respective submodules to `go.work`. Each submodule's `go.mod` records the dependencies used by standalone builds. [Contributing](https://github.com/Luo-root/pulse-durable/blob/main/CONTRIBUTING.md)

### Migrating existing runs

Test `Resume` on a copy of the old records with the same business version, inputs, and codecs. For keys that reference types from the original Pulse root package, such as `Payload[pulse.Site]`, `Resume` and `ResumeClaimed` reconstruct the original fingerprint of the entire graph when the current fingerprint differs. A match preserves the record's `Definition`, root scope, and revision chain on subsequent commits. Unknown definitions and changes to wiring, business version, inputs, or codec identity still return `ErrConflict`.

`Inspect`, `Prepare`, and new runs use the current definition. For rollback, select the binary and configuration matching the record's original definition and verify that the target binary can read it. Distributed tasks require the exact route recorded at submission. Keep workers for the original routes available until those tasks finish. [Old-record verification #163](https://github.com/Luo-root/pulse-durable/issues/163)

### Install the released version

Install Durable v0.1.0 in a standalone Go module and use the documentation and examples at that tag. [v0.1.0 Release](https://github.com/Luo-root/pulse-durable/releases/tag/v0.1.0) · [v0.1.0 Quick start](https://github.com/Luo-root/pulse-durable/blob/v0.1.0/site/en/guide/quickstart.md)

```sh
go get github.com/Luo-root/pulse-durable@v0.1.0
```

### Earlier development versions

These published development commits reproduce the earlier root module combination.

```sh
go get github.com/Luo-root/pulse-durable@v0.1.1-0.20261210105757-12e37e1e443a github.com/Luo-root/pulse@v0.5.3-0.20261210130735-b6a8c0962c4c
```

Use the earlier submodule development versions in a separate project with their original dependencies and the examples at the corresponding commits.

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

For a standalone installation, check the selected versions. Go may select higher versions in an existing project. In a source workspace, check which source directories Go resolves.

```sh
go list -m -f '{{.Dir}}' github.com/Luo-root/pulse-durable github.com/Luo-root/pulse
```

In a standalone module with dependencies installed through `go get`, disable workspace mode to verify the versions selected from `go.mod`. Use the following command in PowerShell.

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
    durable "github.com/Luo-root/pulse-durable"
    flow "github.com/Luo-root/pulse/core/flow"
)
```

Use `durable.NewMemoryStore()` for in-process examples, `filestore` or [SQLite](sqlite.md) for local persistence, and [PostgreSQL](postgresql.md) for database storage.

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
