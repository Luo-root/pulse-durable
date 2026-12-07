[English](README_en.md) | [中文](README.md)

<p align="center">
  <img src=".github/assets/logo.svg" alt="Pulse Durable" width="360">
</p>

<p align="center">Checkpoint storage and recovery for Pulse workflows</p>

<p align="center">
  <a href="https://go.dev/"><img src="https://img.shields.io/badge/Go-1.26%2B-2563eb" alt="Go 1.26+"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-2563eb" alt="MIT license"></a>
  <a href="https://luo-root.github.io/pulse-durable/en/"><img src="https://img.shields.io/badge/docs-中文%20%7C%20English-2563eb" alt="Bilingual documentation"></a>
</p>

Pulse Durable adds checkpoint storage and recovery to [Pulse](https://github.com/Luo-root/pulse) workflows. You continue to define graphs, nodes, and inputs and outputs with Pulse. Use Durable's `Run` to create a run and `Resume` to recover an existing run.

Outputs are published to downstream nodes after storage confirms the checkpoint for the complete node chain. Recovery reuses confirmed results in valid scopes and restarts unconfirmed nodes from the beginning of their functions. Durable does not save the Go call stack or automatically undo external effects such as database writes and HTTP requests.

## Install

This page describes the **current unreleased source checkout**, requiring **Go 1.26 or later**. The root module pins its Pulse dependency in `go.mod`. Validate current examples through the source workspace in [Contributing](CONTRIBUTING.md).

Check [GitHub Releases](https://github.com/Luo-root/pulse-durable/releases) for tag status. Downloadable root development commit `v0.1.1-0.20261108162459-ccc90d4b53c3` includes this round's root contract. It is a public commit pseudo-version, not a release tag:

```sh
go get github.com/Luo-root/pulse-durable@v0.1.1-0.20261108162459-ccc90d4b53c3
```

Optional backends are independent modules whose go.mod files pin this root development version. Complete SQLite and standalone PostgreSQL development commits both resolve to `v0.1.1-0.20261108164227-4babad07420f`; distributed resolves to `v0.0.0-20261108164227-4babad07420f`. These are public development pseudo-versions, not release tags. A fresh consumer downloaded the complete modules with `GOWORK=off` and no replace, checked all four versions, and passed interface assembly, snapshot2, and `go test -race .` (4.858s). See [Installation](site/en/guide/installation.md) for commands, [SQLite](site/en/guide/sqlite.md) and [PostgreSQL](site/en/guide/postgresql.md) for complete usage, and [Contributing](CONTRIBUTING.md) for source validation.

## Minimal example

This `main.go` declares an input and an outlet, runs an “add one” node, and reads the outlet from this execution. `MemoryStore` is used only for this minimal demonstration; use persistent storage for recovery across processes.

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

Run it in a module with the dependency installed:

```sh
go run .
```

Expected output:

```text
result: 42 ready
```

[Quick start](site/en/guide/quickstart.md) includes every step from an empty directory. Continue with [Recovery after process exit](site/en/guide/recovery.md) to observe a real exit and restart using file storage and two separate processes.

## Documentation map

Online documentation: [English](https://luo-root.github.io/pulse-durable/en/) · [中文](https://luo-root.github.io/pulse-durable/). The links below point to the source files in this repository.

| Task | Documentation |
| --- | --- |
| Understand the purpose and reading order | [Guide overview](site/en/guide/index.md) |
| Check the current checkout, public dependencies, and release status | [Installation](site/en/guide/installation.md) |
| Complete the first run and read an outlet | [Quick start](site/en/guide/quickstart.md) |
| Keep checkpoints and recover in a new process | [Recovery after process exit](site/en/guide/recovery.md) |
| Compose child graphs and understand Retry recovery | [Subgraphs and retries](site/en/guide/subgraphs.md) |
| Persist business structs and custom types | [Value codecs](site/en/guide/codecs.md) |
| Use file storage or implement a Store | [Storage](site/en/guide/storage.md) |
| Use SQLite and recover in a new process | [SQLite tutorial](site/en/guide/sqlite.md) |
| Use PostgreSQL and manage connections and permissions | [PostgreSQL tutorial](site/en/guide/postgresql.md) |
| Estimate execution, storage and recovery costs at 1–10000 steps | [Scale and performance](site/en/guide/performance.md) · [Benchmark source and method](benchmarks/README_en.md) |
| Check API, record, and error rules | [Reference overview](site/en/reference/index.md), [Execution contract](site/en/reference/execution.md), [Data model](site/en/reference/data-model.md), [Error handling](site/en/reference/errors.md) |

## Current boundaries

- Supports ordinary values, managed `pulse.Stream[T]`, static child graphs, and persistent node Retry and message retry budgets. `Resume` continues remaining budgets; child results beneath a failed parent attempt are not reused.
- Messages are durably appended before delivery. `HandleMessage` confirms its input, explicit `SetMessageState` snapshot, and outputs in one `ChangeBatch` applied atomically through `Apply`. Recovery reclaims ordinary message values into complete-node staging; publication still waits for complete node confirmation without replaying acknowledged inputs. Active sources must declare `WithStreamSource(id, true)` and continue through `StreamWriter.Position()` and `SendAt`. Completed sources rebuild unacknowledged tails without rerunning the source body.
- `RunID` and business `Version` must be nonempty UTF-8 text. Invalid text is rejected as an argument error before accessing Store; `Version` does not require SemVer syntax. Recovery needs the same definition, inputs, and encoding contract. Change the business version when changing functions, closures, or Aspect semantics.
- `filestore` targets one local host and depends on exclusive file locking and atomic replacement within a directory. After taking the lock, Acquire removes strictly matched temporary files left by that run and reports cleanup errors; `.head` references establish authority over committed snapshots and batches. It does not provide distributed leases, dispatch across machines, or a durability guarantee for power loss. `MemoryStore` validates only the in-process protocol.
- External effects from unconfirmed nodes may repeat. Applications need idempotency keys, transactions, deduplication, or an outbox. Durable does not promise exactly-once effects or deterministic replay. Hosts can register business waits and Cancel/Resume as described in [composition](site/en/guide/composition.md); the library includes no wake-up service. Channel, function, and `unsafe.Pointer` values are unsupported.
- Domain records have no format version; business `Version` remains. All-nil optional HistorySummaries/CommitIndex/Provenance fields describe an ordinary record; any present component requires complete closure. Summaries and provenance grant no authority. Current boundaries use wire `2`, snapshot envelope `2`, and Task top-level protocol `2` / payload_format `1`. Old bytes are explicitly rejected and preserved, without automatic migration, re-signing, or re-encoding. Codecs encode message elements, cursors, and explicit state, never stream endpoints; nested channel values remain unsupported.
- Root `BuildHistoryCompressionBatch` provides authoritative-record replanning, complete exact CAS deletion, same-batch AppliedRevision/CommitIndex, and recovery closure. `PlanHistoryCompression` remains read-only with `Executable=false`. First authoritative evidence materialization, distributed semantic compression/floors/permanent receipts, and positioned derived replay remain unfinished. Physical compact, GC, retention, semantic compression, and Replay are separate capabilities; see [Storage](site/en/guide/storage.md).
- `RunOptions.BeforeStart` lets the host register `pulse.SubscribeStream` and start its reader before Start. Run/Resume still block in Wait and own the Session; readers must acknowledge messages or explicitly stop.
- Checkpoints contain encoded business outputs and are not encrypted containers. The host manages storage access, backups, and retention.

## Validate the repository

From the repository root, with local workspace overrides disabled, run:

```sh
go build ./...
go vet ./...
go test -race -count=1 ./...
```

Runnable node, subgraph, and managed-stream examples are collected in [example_test.go](example_test.go). Actual process exit and restart tests are in [integration/recovery_test.go](integration/recovery_test.go).

## Contributing

Read the [contribution guide](CONTRIBUTING.md) before submitting changes and follow the [Code of Conduct](CODE_OF_CONDUCT.md) in community discussions. Report vulnerabilities privately according to the [security policy](SECURITY.md).

## License

This project is licensed under the [MIT License](LICENSE), Copyright © 2026 Luo-root. Font-derived logo assets retain their [third-party font license](.github/assets/FONT-LICENSE.txt).
