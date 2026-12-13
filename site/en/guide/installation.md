# Installation

Pulse Durable requires Go 1.26 or later. This page shows how to run the current source examples. For released versions, follow the documentation at the corresponding tag. [GitHub Releases](https://github.com/Luo-root/pulse-durable/releases)

## 1. Check prerequisites

```sh
go version
```

Expect `go1.26.0` or later. Downloads need a Go module proxy or GitHub; check connectivity and `GOPROXY` first if they fail.

## 2. Use matching source checkouts

Put the Pulse and Durable checkouts alongside the example, in directories named `pulse` and `pulse-durable`. Durable's root `go.mod` pins Pulse to `v0.5.3-0.20261212135431-a1382a5eaf95`, which corresponds to commit `a1382a5eaf95`. With an existing workspace, add the same directories using `go work use`. [Root module dependencies](https://github.com/Luo-root/pulse-durable/blob/main/go.mod)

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

Current code uses `Payload[flow.Site]`. Earlier declarations may use `Payload[pulse.Site]`. Preserve type labels in existing records and YAML because identity checks depend on them. Test `Resume` on a copy of the old records with the same business version, inputs, and codecs. When the current fingerprint differs, `Resume` and `ResumeClaimed` reconstruct the original fingerprint of the entire graph using known type moves. A match preserves the record's `Definition`, root scope, and revision chain on subsequent commits. Unknown definitions and changes to wiring, business version, inputs, or codec identity still return `ErrConflict`.

`Inspect`, `Prepare`, and new runs use the current definition. For rollback, select the binary and configuration matching the record's original definition and verify that the target binary can read it. Distributed tasks require the exact route recorded at submission. Keep workers for the original routes available until those tasks finish. [Old-record verification #163](https://github.com/Luo-root/pulse-durable/issues/163)

### Install the released version

Install Durable v0.1.0 in a standalone Go module and use the documentation and examples at that tag. [v0.1.0 Release](https://github.com/Luo-root/pulse-durable/releases/tag/v0.1.0) · [v0.1.0 Quick start](https://github.com/Luo-root/pulse-durable/blob/v0.1.0/site/en/guide/quickstart.md)

```sh
go get github.com/Luo-root/pulse-durable@v0.1.0
```

The root module and submodules release independently. To reproduce an earlier development build, use the dependencies and examples at the corresponding commit. [Earlier installation guide](https://github.com/Luo-root/pulse-durable/blob/5ebc1410845a04e5327047d28e568b0f11ed267b/site/en/guide/installation.md) · [SQLite](sqlite.md) · [PostgreSQL](postgresql.md) · [Distributed](https://github.com/Luo-root/pulse-durable/blob/main/distributed/README_en.md)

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

Create objects with `pulse.New`, `pulse.NewNode`, `pulse.NewKey`, `pulse.NewPort`, and `pulse.NewRegistry`. Use `flow` for workflow types, node access, and execution, and `durable` for persistence and recovery. The quick start imports these three packages.

```go
import (
    "github.com/Luo-root/pulse"
    durable "github.com/Luo-root/pulse-durable"
    "github.com/Luo-root/pulse/flow"
)
```

Import `github.com/Luo-root/pulse/fault` when inspecting shared errors such as `*fault.CheckpointError`. Use `durable.ErrConflict` for Durable run conflicts. [Error handling](../reference/errors.md)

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
