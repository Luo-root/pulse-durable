package durable

import (
	"context"
	"fmt"
	"reflect"

	pulseerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
)

func (s *runState) streamHooks() *flow.CheckpointStreamHooks {
	return &flow.CheckpointStreamHooks{Open: s.openStream, Append: s.appendStream, Commit: s.commitMessage,
		OpenMessage: s.openMessage, FailMessage: s.failMessage, Finish: s.finishStream}
}

func (s *runState) streamDeclaration(id StreamIDRecord) (flow.CheckpointKey, error) {
	scope, ok := s.record.Scopes[id.Scope]
	gs := s.def.graphs[location{scope.Graph, scope.Path}]
	if !ok || gs == nil || id.Group == "" {
		return flow.CheckpointKey{}, fmt.Errorf("durable: unknown stream scope or group")
	}
	n, ok := gs.nodes[id.NodeID]
	if ok {
		for _, key := range n.Provides {
			if key.Name == id.Key && key.Element != nil {
				return key, nil
			}
		}
	}
	return flow.CheckpointKey{}, fmt.Errorf("durable: undeclared stream source")
}

func (s *runState) streamReady(ctx context.Context) error {
	if stopped := s.stoppedError(); stopped != nil {
		return stopped
	}
	return checkCheckpointContext(ctx)
}

func (s *runState) openStream(ctx context.Context, req flow.CheckpointStreamOpen) (flow.CheckpointStreamRecord, error) {
	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}
	if !s.mu.lock(done) {
		if stopped := s.stoppedError(); stopped != nil {
			return flow.CheckpointStreamRecord{}, stopped
		}
		return flow.CheckpointStreamRecord{}, checkCheckpointContext(ctx)
	}
	defer s.mu.Unlock()
	if err := s.streamReady(ctx); err != nil {
		return flow.CheckpointStreamRecord{}, err
	}
	id := StreamIDRecord{Scope: req.Scope, NodeID: req.NodeID, Key: req.Key.Name, Group: req.Group, Generation: 1}
	key, err := s.streamDeclaration(id)
	if err != nil {
		return flow.CheckpointStreamRecord{}, err
	}
	if key != req.Key {
		return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: stream declaration mismatch")
	}
	descriptor, err := s.def.encodeDescriptor(key, flow.CheckpointStreamDescriptor{ID: id.checkpoint(), Graph: req.Site.Graph,
		Path: req.Site.Path, Attempt: req.Attempt, Element: key.Element, Source: req.Source, Capacity: req.Capacity})
	if err != nil {
		return flow.CheckpointStreamRecord{}, err
	}
	a, ok := s.record.Attempts[req.Attempt]
	scope := s.record.Scopes[req.Scope]
	if !ok || a.Boundary != "" || a.NodeID != req.NodeID || a.Parent != req.Scope || descriptor.Graph != scope.Graph || descriptor.Path != scope.Path {
		return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: stream owner does not match its root attempt")
	}
	storageKey := streamKey(id)
	wasResumed, openedThisRun := s.opened[storageKey]
	record, exists := s.record.Streams[storageKey]
	if exists {
		expected := record.Stream
		descriptor.ID.Generation, descriptor.Terminal, descriptor.Stopped = expected.ID.Generation, expected.Terminal, expected.Stopped
		if descriptor != expected {
			return flow.CheckpointStreamRecord{}, fmt.Errorf("%w: stream source identity changed", ErrConflict)
		}
		if err := s.ancestry(req.Attempt, false); err != nil {
			return flow.CheckpointStreamRecord{}, err
		}
		if expected.Terminal == string(flow.StreamFailed) || expected.Terminal == string(flow.StreamCanceled) {
			return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: failed stream source cannot reopen")
		}
		if req.Restore != nil {
			reference, err := s.def.encodeDescriptor(key, *req.Restore)
			if err != nil {
				return flow.CheckpointStreamRecord{}, err
			}
			if streamKey(reference.ID) != storageKey {
				return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: restore reference names another source")
			}
			if err := s.checkStreamReference(s.record, reference); err != nil {
				return flow.CheckpointStreamRecord{}, err
			}
		} else {
			if err := s.activeAttempt(req.Attempt); err != nil {
				return flow.CheckpointStreamRecord{}, err
			}
			if expected.Terminal != "" {
				return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: completed source requires a confirmed node reference")
			}
		}
		if expected.Terminal == "" && !expected.Resumable && !openedThisRun {
			return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: active stream source is not resumable")
		}
	} else {
		if req.Restore != nil {
			return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: missing referenced stream")
		}
		if err := s.activeAttempt(req.Attempt); err != nil {
			return flow.CheckpointStreamRecord{}, err
		}
		record.Stream = descriptor
	}
	if s.opened == nil {
		s.opened = make(map[string]bool)
	}
	if !openedThisRun {
		tx := newRecordTransaction(s.record.Revision)
		old := headerOf(record)
		if exists {
			if record.Stream.ID.Generation == ^uint64(0) {
				return flow.CheckpointStreamRecord{}, fmt.Errorf("durable: stream generation exhausted")
			}
			record.Stream.ID.Generation++
		}
		var expected *streamHeader
		if exists {
			expected = &old
		}
		if err := tx.putStream(storageKey, expected, headerOf(record)); err != nil {
			return flow.CheckpointStreamRecord{}, err
		}
		// 所有解码也须在 Save 之前完成，编解码失败不能留下半个 Open。
		result, err := s.decodeStreamRecord(record, exists)
		if err != nil {
			return result, err
		}
		if err := s.commitRecordTransaction(ctx, tx); err != nil {
			return flow.CheckpointStreamRecord{}, err
		}
		s.opened[storageKey] = exists
		return result, nil
	}
	return s.decodeStreamRecord(record, wasResumed)
}

func (s *runState) decodeStreamRecord(record StreamRecord, resumed bool) (flow.CheckpointStreamRecord, error) {
	key, err := s.streamDeclaration(record.Stream.ID)
	if err != nil {
		return flow.CheckpointStreamRecord{}, err
	}
	descriptor, err := s.def.decodeDescriptor(key, record.Stream)
	if err != nil {
		return flow.CheckpointStreamRecord{}, err
	}
	out := flow.CheckpointStreamRecord{Stream: descriptor, LastSequence: record.LastSequence, AckedThrough: record.AckedThrough, Resumed: resumed}
	for _, pending := range record.Pending {
		if pending.Value.State != string(flow.SlotStateReady) {
			return out, fmt.Errorf("durable: pending message is not ready")
		}
		value, err := s.def.decodeValue(flow.CheckpointKey{Name: "element", Type: key.Element}, pending.Value)
		if err != nil {
			return out, err
		}
		out.Pending = append(out.Pending, flow.CheckpointStreamMessage{Sequence: pending.Sequence, Value: value.Value})
	}
	if record.Cursor != nil {
		if record.Cursor.Name != "cursor" {
			return out, fmt.Errorf("durable: invalid source cursor name")
		}
		value, err := s.def.decodePayload(*record.Cursor)
		if err != nil {
			return out, err
		}
		out.Cursor = value.Value
	}
	return out, nil
}

func (s *runState) currentStream(record RunRecord, id flow.CheckpointStreamID, active bool) (string, StreamRecord, error) {
	key := streamKey(streamID(id))
	stream, ok := record.Streams[key]
	if err := s.checkCurrentStream(stream.Stream, ok, id, active); err != nil {
		return "", StreamRecord{}, err
	}
	return key, stream, nil
}

func (s *runState) checkCurrentStream(stream StreamDescriptorRecord, exists bool, id flow.CheckpointStreamID, active bool) error {
	if !exists || stream.ID != streamID(id) {
		return fmt.Errorf("durable: unknown stream or stale generation")
	}
	if err := s.ancestry(stream.Attempt, active); err != nil {
		return err
	}
	if stream.Terminal == string(flow.StreamFailed) || stream.Terminal == string(flow.StreamCanceled) {
		return fmt.Errorf("durable: failed stream cannot advance")
	}
	return nil
}

func (s *runState) appendTo(record *RunRecord, req flow.CheckpointStreamAppend) error {
	tx := newRecordTransaction(record.Revision)
	if err := s.stageAppend(tx, *record, req); err != nil {
		return err
	}
	tx.applyStreams(record)
	return nil
}

func (s *runState) stageAppend(tx *recordTransaction, record RunRecord, req flow.CheckpointStreamAppend) error {
	view, stream, err := s.currentStreamView(tx, record, req.Stream, true)
	if err != nil {
		return err
	}
	old := stream
	if req.Attempt != stream.Stream.Attempt || req.Site.Graph != stream.Stream.Graph || req.Site.Path != stream.Stream.Path ||
		stream.Stream.Terminal != "" || stream.Stream.Stopped || stream.LastSequence == ^uint64(0) || req.Message.Sequence != stream.LastSequence+1 ||
		view.count() >= stream.Stream.Capacity {
		return fmt.Errorf("durable: invalid stream append owner, position or capacity")
	}
	declaration, err := s.streamDeclaration(stream.Stream.ID)
	if err != nil {
		return err
	}
	value, err := s.def.encodePayload("element", declaration.Element, req.Message.Value)
	if err != nil {
		return err
	}
	var cursor *ValueRecord
	if req.Cursor != nil {
		encoded, err := s.def.encodePayload("cursor", reflect.TypeOf(req.Cursor), req.Cursor)
		if err != nil {
			return err
		}
		cursor = &encoded
	}
	next := old
	next.LastSequence, next.Cursor = req.Message.Sequence, cursor
	if err := view.putHeader(next); err != nil {
		return err
	}
	message := StreamMessageRecord{Sequence: req.Message.Sequence, Value: value}
	return view.putPending(message.Sequence, &message)
}

func (s *runState) appendStream(ctx context.Context, req flow.CheckpointStreamAppend) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.streamReady(ctx); err != nil {
		return err
	}
	tx := newRecordTransaction(s.record.Revision)
	if err := s.stageAppend(tx, s.record, req); err != nil {
		return err
	}
	return s.commitRecordTransaction(ctx, tx)
}

func (s *runState) acknowledge(record *RunRecord, input flow.CheckpointStreamAcknowledgement) error {
	tx := newRecordTransaction(record.Revision)
	if err := s.stageAcknowledgement(tx, *record, input); err != nil {
		return err
	}
	tx.applyStreams(record)
	return nil
}

func (s *runState) stageAcknowledgement(tx *recordTransaction, record RunRecord, input flow.CheckpointStreamAcknowledgement) error {
	view, stream, err := s.currentStreamView(tx, record, input.Stream, false)
	if err != nil {
		return err
	}
	if view.pending(input.Sequence) == nil || stream.Stream.Stopped {
		return fmt.Errorf("durable: message is not pending in this reading group")
	}
	if err := view.putPending(input.Sequence, nil); err != nil {
		return err
	}
	stream.AckedThrough = stream.LastSequence
	if first := view.firstPending(); first != nil {
		stream.AckedThrough = first.Sequence - 1
	}
	return view.putHeader(stream)
}

func (s *runState) stageStop(tx *recordTransaction, record RunRecord, id flow.CheckpointStreamID) error {
	view, stream, err := s.currentStreamView(tx, record, id, false)
	if err != nil {
		return err
	}
	// Stop 丢弃未完成义务，但不推进 ACK 前沿。
	for _, message := range record.Streams[view.key].Pending {
		if view.pending(message.Sequence) != nil {
			if err := view.putPending(message.Sequence, nil); err != nil {
				return err
			}
		}
	}
	for key, op := range tx.pending {
		if key.stream == view.key && !op.remove {
			if err := view.putPending(key.sequence, nil); err != nil {
				return err
			}
		}
	}
	stream.Stream.Stopped = true
	return view.putHeader(stream)
}

func (s *runState) stageFinish(tx *recordTransaction, record RunRecord, req flow.CheckpointStreamFinish, success bool) error {
	key, stream, err := s.currentStream(record, req.Stream, true)
	if err != nil {
		return err
	}
	valid := req.Terminal == flow.StreamFailed || req.Terminal == flow.StreamCanceled
	if success {
		valid = req.Terminal == flow.StreamCompleted || req.Terminal == flow.StreamStopped
	}
	if !valid || req.Attempt != stream.Stream.Attempt || req.Site.Graph != stream.Stream.Graph || req.Site.Path != stream.Stream.Path ||
		stream.Stream.Terminal != "" || req.LastSequence != stream.LastSequence || (req.Terminal == flow.StreamStopped) != stream.Stream.Stopped && success {
		return fmt.Errorf("durable: invalid source finish")
	}
	var cursor *ValueRecord
	if req.Cursor != nil {
		encoded, err := s.def.encodePayload("cursor", reflect.TypeOf(req.Cursor), req.Cursor)
		if err != nil {
			return err
		}
		cursor = &encoded
	}
	if !reflect.DeepEqual(cursor, stream.Cursor) {
		return fmt.Errorf("durable: source finish changed the last accepted cursor")
	}
	old := headerOf(stream)
	next := old
	next.Stream.Terminal = string(req.Terminal)
	return tx.putStream(key, &old, next)
}

func (s *runState) finishStream(ctx context.Context, req flow.CheckpointStreamFinish) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.streamReady(ctx); err != nil {
		return err
	}
	// Core 仍逐个完成输出，再使根失败。一旦失败的
	// Finish 原子关闭整个所有者，仅允许精确清理。
	key := streamKey(streamID(req.Stream))
	stream, exists := s.record.Streams[key]
	root := s.record.Attempts[req.Attempt]
	if exists && root.State == AttemptFailed && req.Terminal == flow.StreamFailed && stream.Stream.Terminal == string(flow.StreamFailed) {
		if stream.Stream.ID != streamID(req.Stream) || stream.Stream.Attempt != req.Attempt || root.Boundary != "" ||
			root.Parent != req.Stream.Scope || root.NodeID != req.Stream.NodeID || stream.Stream.Graph != req.Site.Graph ||
			stream.Stream.Path != req.Site.Path || stream.LastSequence != req.LastSequence {
			return fmt.Errorf("durable: invalid repeated source finish")
		}
		if err := s.activeScope(root.Parent); err != nil {
			return err
		}
		var cursor *ValueRecord
		if req.Cursor != nil {
			value, err := s.def.encodePayload("cursor", reflect.TypeOf(req.Cursor), req.Cursor)
			if err != nil {
				return err
			}
			cursor = &value
		}
		if !reflect.DeepEqual(cursor, stream.Cursor) {
			return fmt.Errorf("durable: repeated source finish changed the last accepted cursor")
		}
		return nil
	}
	tx := newRecordTransaction(s.record.Revision)
	if err := s.stageFinish(tx, s.record, req, false); err != nil {
		return err
	}
	if req.Terminal == flow.StreamFailed {
		if err := tx.failStreamOwner(s.record, req.Attempt); err != nil {
			return err
		}
	}
	return s.commitRecordTransaction(ctx, tx)
}

// 失败终态是整条链的业务结论，不是可靠操作
// 错误或宿主取消。所有已打开输出共享该所有者结论；
// 在此关闭兄弟输出可避免部分多输出恢复，且无须 Core
// 提供向已失败源发送或确认的 API。
func checkFailedStreamOwner(record RunRecord, id string) error {
	for _, stream := range record.Streams {
		if stream.Stream.Attempt == id && stream.Stream.Terminal != "" && stream.Stream.Terminal != string(flow.StreamFailed) {
			return fmt.Errorf("durable: failed source owner has inconsistent sibling terminals")
		}
	}
	return nil
}

// 仅在完整历史验证后执行：旧格式 2 保存可能在所有者失败前，
// 先持久化一个失败输出。在一次 CAS 中协调活跃作用域；
// 已确认或失败的祖先历史保持不变。Canceled 不构成证据。
func (s *runState) reconcileFailedStreams(ctx context.Context) error {
	tx := newRecordTransaction(s.record.Revision)
	for _, stream := range s.record.Streams {
		root := s.record.Attempts[stream.Stream.Attempt]
		if stream.Stream.Terminal != string(flow.StreamFailed) || s.activeScope(root.Parent) != nil {
			continue
		}
		if err := tx.failStreamOwner(s.record, stream.Stream.Attempt); err != nil {
			return err
		}
	}
	return s.commitRecordTransaction(ctx, tx)
}

// 调用方已验证完整记录及请求的活跃作用域。
// 只有失败的节点根才是最终作用域失败；内部 Retry 失败及
// 已取消流均不能证明这一点，也不消耗祖先预算。
func (s *runState) scopeFailure(scope string) error {
	if s.hasScopeFailure(scope) {
		return &pulseerrors.CheckpointScopeFailure{Scope: scope}
	}
	return nil
}

func (s *runState) hasScopeFailure(scope string) bool {
	if s.failedScopes == nil {
		s.failedScopes = make(map[string]struct{})
		for _, attempt := range s.record.Attempts {
			s.indexScopeFailure(attempt)
		}
	}
	_, failed := s.failedScopes[scope]
	return failed
}

func (s *runState) indexScopeFailure(attempt AttemptRecord) {
	if attempt.Boundary == "" && attempt.State == AttemptFailed {
		s.failedScopes[attempt.Parent] = struct{}{}
	}
}

// 引用可以早于实际来源的成功终态、读取组 Stop 或恢复升代际；每条历史仍须
// 匹配同一实际来源，已知终态不能倒退。active 来源有真实活跃根，成功来源有完整成果。
func (s *runState) checkStreamReference(record RunRecord, ref StreamDescriptorRecord) error {
	return s.checkStreamReferenceRecord(record, ref, false)
}

// historical 仅用于加载时的结构校验，不授权 Commit、Open 或建立恢复端点。
// 旧别名可早于后来发生的来源失败；稳定来源和已经声明的终态仍须一致。
func (s *runState) checkStreamReferenceRecord(record RunRecord, ref StreamDescriptorRecord, historical bool) error {
	// 每条历史引用先核自身状态，不能让缓存或稍后快照覆盖不可能的 stopped/false。
	if !streamTerminal(ref.Terminal, ref.Stopped) {
		return fmt.Errorf("durable: stream reference has an inconsistent terminal and reading group")
	}
	stream, ok := record.Streams[streamKey(ref.ID)]
	if !ok || ref.ID.Generation > stream.Stream.ID.Generation || ref.ID.Generation == 0 {
		return fmt.Errorf("durable: missing stream reference or future generation")
	}
	expected := stream.Stream
	if !historical && (expected.Terminal == string(flow.StreamFailed) || expected.Terminal == string(flow.StreamCanceled)) {
		return fmt.Errorf("durable: stream reference names a failed or canceled source")
	}
	expected.ID.Generation = ref.ID.Generation
	// 较早的 Sub 引用不知道将来的终态和 Stop，但不能抹掉已经知道的事实。
	if ref.Terminal == "" {
		expected.Terminal = ""
	}
	if !ref.Stopped {
		expected.Stopped = false
	}
	if ref != expected {
		return fmt.Errorf("durable: stream reference source or terminal mismatch")
	}
	root, ok := record.Attempts[ref.Attempt]
	scope, scoped := record.Scopes[ref.ID.Scope]
	if !ok || !scoped || root.Boundary != "" || root.Parent != ref.ID.Scope || root.NodeID != ref.ID.NodeID ||
		scope.Graph != ref.Graph || scope.Path != ref.Path {
		return fmt.Errorf("durable: stream reference has an invalid source root")
	}
	node, present := scope.Nodes[ref.ID.NodeID]
	if stream.Stream.Terminal == "" || stream.Stream.Terminal == string(flow.StreamFailed) || stream.Stream.Terminal == string(flow.StreamCanceled) {
		if (root.State != AttemptActive && (!historical || root.State != AttemptFailed)) || present {
			return fmt.Errorf("durable: unfinished stream reference has an invalid source node")
		}
		// Open 建立来源记录时已核过声明；恢复时 validateStreams 也逐条核声明。
		return nil
	}
	if !present || root.State != AttemptConfirmed || node.Attempt != ref.Attempt {
		return fmt.Errorf("durable: stream reference lacks a confirmed source node")
	}
	found := false
	for _, value := range node.Outputs {
		if value.Name == ref.ID.Key && value.Stream != nil {
			known := *value.Stream
			known.ID.Generation, known.Stopped = ref.ID.Generation, ref.Stopped
			if ref.Terminal == "" {
				known.Terminal = ""
			}
			found = known == ref
		}
	}
	if !found {
		return fmt.Errorf("durable: stream reference is not an owned source output")
	}
	return nil
}

// 先逐条核验历史引用，再给同一逻辑流返回一份权威引用。历史节点成果不会因
// Open 提升代际或稍后的 Stop 被倒改；差异不是两条来源，也不能靠放宽历史校验抹平。
// 调用方持 runState.mu，或处于业务尚未启动的根恢复阶段。
func (s *runState) restoreStreamReference(key flow.CheckpointKey, historical StreamDescriptorRecord) (flow.CheckpointStreamDescriptor, error) {
	if stream, exists := s.record.Streams[streamKey(historical.ID)]; exists && stream.Stream.Terminal == string(flow.StreamFailed) {
		// 已确认别名可能位于失败生产者的 Sub 上方。将该
		// 结果保留为只读失败端点，使中间父链仍可
		// 捕获或重试真实生产者；绝不重新打开它。
		if err := s.checkStreamReferenceRecord(s.record, historical, true); err != nil {
			return flow.CheckpointStreamDescriptor{}, err
		}
		if s.record.Attempts[stream.Stream.Attempt].State != AttemptFailed {
			return flow.CheckpointStreamDescriptor{}, fmt.Errorf("durable: failed reference lacks a confirmed failed source root")
		}
		if err := s.activeScope(stream.Stream.ID.Scope); err != nil {
			return flow.CheckpointStreamDescriptor{}, err
		}
		return s.def.decodeDescriptor(key, stream.Stream)
	}
	if err := s.checkStreamReference(s.record, historical); err != nil {
		return flow.CheckpointStreamDescriptor{}, err
	}
	logical := streamKey(historical.ID)
	current := s.record.Streams[logical].Stream
	if current.Terminal == "" && !current.Resumable {
		return flow.CheckpointStreamDescriptor{}, fmt.Errorf("durable: active stream source is not resumable")
	}
	descriptor, exists := s.restoreStreams[logical]
	if !exists {
		descriptor = s.record.Streams[logical].Stream
		if s.restoreStreams == nil {
			s.restoreStreams = make(map[string]StreamDescriptorRecord)
		}
		s.restoreStreams[logical] = descriptor
	}
	// 这份恢复计划身份在本次运行内固定。较早安装的端点可能已经 Open 并提升了
	// 当前记录代际；晚开的子图仍须命中 Core 的同一别名缓存，再由共享端点认回最新账。
	return s.def.decodeDescriptor(key, descriptor)
}
