# Error handling

Use this page to decide what to do after Run/Resume fails. Identify reliable checkpoint failures before checking individual causes. Error text or a single underlying sentinel cannot determine business success. `pulseerrors` refers to `github.com/Luo-root/pulse/core/errors`.

## Error categories

| Category | Detection and scenarios | Action |
| --- | --- | --- |
| Argument or definition error | Nil Runtime/context/graph, empty RunID/Version, invalid RunID/Version UTF-8, invalid graph, missing Codec, unsupported type, or streaming declaration | Fix the call or configuration; these preflight contract errors are not CheckpointError |
| `durable.ErrBusy` | An active session owns the RunID during Acquire | Coordinate with the existing owner; Acquire does not wait for an owned run to release, but connection capacity and network checks may wait; deleting lock files does not resolve contention |
| `durable.ErrNotFound` | Resume loads a RunID with no record | Check the original storage and identity; continue Run only after confirming that this new Run never established its initial record, without automatic fallback |
| `durable.ErrConflict` | Existing RunID, or mismatched root recovery identity, Version, definition, or inputs; also registration and CAS conflicts | Check original contracts and the method; do not overwrite old records |
| `*pulseerrors.CheckpointError` | Reliable Store, Codec, recovery protocol, or callback operation fails | Stop this execution and resolve the cause; choose Run or Resume using the record prerequisites below |
| Host cancellation or deadline | The current host context was actually canceled or expired | Use a valid new context and choose Run or Resume using the record prerequisites below; preserve the original identity and compatible conditions |
| Real business failure | A node or business Aspect returns a real error; a confirmed scope failure returns `*pulseerrors.CheckpointScopeFailure` during recovery (original error identity is not persisted) | Consume the existing Retry budget; Resume does not replenish it after final failure |

A `CheckpointError` cause chain may also match `ErrConflict`, `context.Canceled`, or `pulseerrors.ErrSkipped`. For example, a CAS conflict at a reliable-save boundary remains a reliable failure. Do not downgrade it to an ordinary argument conflict or normal skip. Normal root Run/Resume identity conflicts, missing records, and ownership contention retain their original categories.

## Check with errors.Is/As

Do not rely on `err == durable.ErrBusy` or parse display text. This local classifier needs imports for `errors`, `pulseerrors`, and `durable`. Check the execution result and context alongside the labels.

```go
func classify(err error) string {
	if err == nil {
		return "success"
	}
	var checkpoint *pulseerrors.CheckpointError
	if errors.As(err, &checkpoint) {
		return "checkpoint failure"
	}
	if errors.Is(err, durable.ErrBusy) {
		return "run busy"
	}
	if errors.Is(err, durable.ErrNotFound) {
		return "record not found"
	}
	if errors.Is(err, durable.ErrConflict) {
		return "contract conflict"
	}
	return "argument, cancellation, or business error"
}
```

Identify `CheckpointError` first, then use `errors.Is/As` to inspect its underlying cause and select a repair action. `CheckpointError.Operation` identifies the reliable operation; `Err` and `Unwrap` preserve its error chain.

## Confirm the record before choosing Run or Resume

`CheckpointError` does not prove that a record exists. A new `Run` encodes inputs before its first save. If encoding fails, there may still be no record, and calling `Resume` directly after repair returns `ErrNotFound`.

Wait for the original call to finish and confirm ownership has been released. Check the original storage location and RunID, then read authoritative state through an exclusive session. The inspection tool on the [Storage page](../guide/storage.md) can do this; close its session before calling Runtime:

1. **An existing valid, compatible record**: call `Resume` with the original graph definition, inputs, Version, and Codec contract. The reloaded record determines reusable results, terminal state, and remaining budget; Resume does not reopen an exhausted root budget.
2. **Confirmed absence of this new Run's initial record**: repair the initialization failure and continue `Run` under the original compatible conditions. `Run` still reloads and refuses to overwrite an existing record.
3. **Read failure, corruption, or uncertain identity**: investigate first instead of treating it as absence. Neither `CheckpointError` nor a single `ErrNotFound` justifies automatic fallback to `Run`.

## Uncertain saves

A failed `Initialize` / `Apply` has two possible outcomes:

1. **No commit**: the disk or backend still has the previous record, and the node remains unconfirmed.
2. **Commit completed**: the record was updated, but a later sync or confirmation step failed.

Runtime stops this execution without treating the proposed record as its confirmed in-memory state, automatically rolling back, or repeating `Initialize` / `Apply`. Do not overwrite the backend with the previous record or blindly retry an old expectedRevision.

After resolving the cause, confirm the record prerequisites above. For an existing valid, compatible record, call Resume with a new or reused Runtime; it reloads and reuses results or continues unconfirmed nodes subject to terminal state and remaining budget. A failed initial `Initialize` may already have established a record. Continue Run only after checking the original storage and identity and confirming the initial record was never established. A returned `Initialize` / `Apply` error alone proves neither absence of a record nor whether a particular business action must repeat.

Later errors do not roll back confirmed results. A Session close failure is also joined into the returned error as CheckpointError. Even when the actual Execution completed, the Runtime call can fail during cleanup. Handle the returned error and investigate storage/ownership state; a completed Snapshot alone does not prove the entire call was error-free.

## Reliable failures cannot become normal skips

Normal skip means no value and is a business outcome that can finish successfully. Reliable checkpoint failure means execution cannot be safely confirmed or restored. These meanings are distinct.

If a Store, Codec, or recovery callback cause chain contains `pulseerrors.ErrSkipped`, the surrounding `CheckpointError` still means failure. A parent Retry cannot treat a reliable failure as an ordinary business error and keep retrying. Even an outer business Aspect that swallows the inner error cannot make the whole execution succeed. Do not use a lone `errors.Is(err, pulseerrors.ErrSkipped)` branch to downgrade such failures to skip.

Reading an outlet from a failed execution returns the failure cause, a zero value, and an empty state. Do not treat that zero value as normal absence. A normally skipped outlet returns a zero value, `skipped`, and nil error.

## Cancellation and real business failure

Identify host interruption using the current host context and the actual failure category together. The presence of `context.Canceled` or `context.DeadlineExceeded` in a chain does not by itself prove host cancellation. A recovery callback wrapping a context error still has a reliable failure. A node that cancels its local context and returns a real business error may still have a real failure to confirm.

Host interruption and reliable failures do not mark active attempts as business failures merely because execution was interrupted. Uncertain-save state follows the next Load. A confirmed business failure advances the failure cursor, and descendants of the old parent attempt cannot be reused.

Once a complete node root attempt has a real failure, this RunID's node budget is finished. Even if the cause is later fixed, Resume does not allocate a new root budget. Start with a new RunID according to application policy if work must begin again. Built-in Retry limits are persistent contracts, not counters restarted in every process.

## Error text and logging

Codec and recovery callback errors and panics become display text containing operation information, without business values, encoded bytes, or original panic text. Original error causes remain inspectable through Unwrap, including `panic(error)`. Non-error panics do not expose their original text.

Store errors also preserve returned causes through an operation wrapper that controls display text. Store panics become operation failures; do not rely on their panic cause being retained. Ordinary business errors, run identifiers, and causes that the host explicitly unwraps do not automatically have the same sanitization guarantee. Select log fields deliberately and avoid exposing business values or sensitive data in raw underlying errors.

RunRecord does not automatically save business error text, but it does save encoded outputs. Sanitized errors do not mean encrypted checkpoint data. Directory and backup access still need application controls.

## Troubleshooting order

1. Preserve RunID, business version, storage location, and the returned error category without changing the original record.
2. For CheckpointError, identify the reliable operation and underlying cause first. Do not automatically start new business work.
3. For Busy, inspect ownership; for NotFound, inspect directory and identity; for Conflict, inspect the method, version, definition, and inputs.
4. After repair, wait for the original call to finish and confirm ownership release. Check the original storage and identity and reload authoritative state: use Resume for an existing valid, compatible record, or continue Run only after confirming this new Run never established its initial record. Read failures are not absence; Resume retains the original terminal-state and remaining-budget constraints.
5. Explicitly allocate a new RunID for new business conditions or a new complete budget, while managing retention of the old record.

## Next steps

See [Recovery after process exit](../guide/recovery.md) for the procedure, the [Execution contract](execution.md) for version checks, and the [Data model](data-model.md) for CAS and record integrity.
