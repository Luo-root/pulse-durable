package durable

import (
	"context"
	"encoding/hex"
	"fmt"
	"sort"

	flow "github.com/Luo-root/pulse/core/flow"
)

func (s *runState) openChild(ctx context.Context, req flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
	s.mu.Lock()
	records, err := s.openChildLocked(ctx, req)
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if err := s.restored(req.Attempt, records); err != nil {
		s.mu.Lock()
		s.stop(err)
		s.mu.Unlock()
		return nil, err
	}
	return records, nil
}

func (s *runState) openChildLocked(ctx context.Context, req flow.CheckpointChild) ([]flow.NodeCheckpoint, error) {
	if stopped := s.stoppedError(); stopped != nil {
		return nil, stopped
	}
	if err := checkCheckpointContext(ctx); err != nil {
		return nil, err
	}
	root, _, err := s.rootAttempt(req.Attempt)
	if err != nil {
		return nil, err
	}
	parent, ok := s.record.Scopes[root.Parent]
	parentLoc := location{parent.Graph, parent.Path}
	if !ok || root.NodeID != req.NodeID {
		return nil, fmt.Errorf("durable: child attempt or parent site mismatch")
	}
	if err := s.activeAttempt(req.Attempt); err != nil {
		return nil, err
	}
	childLoc, ok := s.def.graphs[parentLoc].children[req.NodeID]
	if !ok || childLoc.graph != req.Graph || childLoc != (location{req.Site.Graph, req.Site.Path}) {
		return nil, fmt.Errorf("durable: child graph does not match static mount")
	}
	inputHash, err := s.childFingerprint(childLoc, req, root.Parent)
	if err != nil {
		return nil, err
	}
	if scope, exists := s.record.Scopes[req.Attempt]; exists {
		// 所有子图统一核对稳定绑定指纹；旧输入值指纹只会产生冲突，
		// 不能在恢复时降级匹配，也不能借此改写已经持久化的作用域。
		if scope.Graph != childLoc.graph || scope.Path != childLoc.path || scope.Inputs != inputHash {
			return nil, fmt.Errorf("%w: child scope identity or input mismatch", ErrConflict)
		}
	} else {
		tx := newRecordTransaction(s.record.Revision)
		if err := tx.createScope(req.Attempt, ScopeRecord{Graph: childLoc.graph, Path: childLoc.path, Inputs: inputHash}); err != nil {
			return nil, err
		}
		if err := s.commitRecordTransaction(ctx, tx); err != nil {
			return nil, err
		}
	}
	if err := s.scopeFailure(req.Attempt); err != nil {
		// 旧 Core 沿用原信号。新版通过请求上的方法启用未创建内层作用域的透传。
		if supported, ok := any(req).(interface{ ScopeFailureWithNestedPassThrough() error }); ok {
			return nil, supported.ScopeFailureWithNestedPassThrough()
		}
		return nil, err
	}
	return s.decodeScope(req.Attempt)
}

func (s *runState) commit(ctx context.Context, req flow.CheckpointCommit) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if stopped := s.stoppedError(); stopped != nil {
		return stopped
	}
	if err := checkCheckpointContext(ctx); err != nil {
		return err
	}
	scope, ok := s.record.Scopes[req.Scope]
	if !ok || (location{scope.Graph, scope.Path}) != (location{req.Site.Graph, req.Site.Path}) {
		return fmt.Errorf("durable: commit graph scope mismatch")
	}
	a, ok := s.record.Attempts[req.Attempt]
	if !ok || a.Boundary != "" || a.Parent != req.Scope || a.NodeID != req.Node.NodeID || a.Limit != 1 {
		return fmt.Errorf("durable: commit root attempt or node mismatch")
	}
	if err := s.activeAttempt(req.Attempt); err != nil {
		return err
	}
	if _, exists := scope.Nodes[req.Node.NodeID]; exists {
		return fmt.Errorf("durable: node already confirmed")
	}
	values, err := s.def.encodeOutputs(req.Node.Outputs)
	if err != nil {
		return err
	}
	node := NodeRecord{NodeID: req.Node.NodeID, Attempt: req.Attempt, Reason: string(req.Node.Reason), Outputs: values}
	loc := location{scope.Graph, scope.Path}
	if _, err := s.def.decodeNode(loc, node); err != nil {
		return err
	}
	if err := s.checkDependencies(req.Scope, scope.Nodes, req.Node.NodeID, false); err != nil {
		return err
	}
	tx := newRecordTransaction(s.record.Revision)
	if err := tx.putNode(req.Scope, node.NodeID, nil, node); err != nil {
		return err
	}
	expected := a
	a.State = AttemptConfirmed
	if err := tx.putAttempt(req.Attempt, &expected, a); err != nil {
		return err
	}
	finished := make(map[string]bool)
	for _, finish := range req.Streams {
		key := streamKey(streamID(finish.Stream))
		if finish.Attempt != req.Attempt || finish.Stream.Scope != req.Scope || finish.Stream.NodeID != req.Node.NodeID || finished[key] {
			return fmt.Errorf("durable: node commit cannot finish another source")
		}
		finished[key] = true
		if err := s.stageFinish(tx, s.record, finish, true); err != nil {
			return err
		}
	}
	return s.commitRecordTransactionPrepared(ctx, tx, func(proposed *RunRecord) error {
		for key, stream := range proposed.Streams {
			if stream.Stream.Attempt == req.Attempt && stream.Stream.Terminal == "" && !finished[key] {
				return fmt.Errorf("durable: node commit omits an owned source finish")
			}
		}
		for _, managed := range proposed.Managed {
			if err := s.checkManagedValues(req.Scope, node, managed); err != nil {
				return err
			}
		}
		for _, value := range values {
			if value.Stream != nil {
				if !s.streamComesFrom(req.Scope, value.Name, value.Stream.ID, make(map[string]bool)) {
					return fmt.Errorf("durable: node output references an unrelated source")
				}
				if err := s.checkStreamReference(*proposed, *value.Stream); err != nil {
					return err
				}
				// 保存新别名不能借用失败祖先下的旧来源；历史解码仍按结构保留旧成果。
				if err := s.ancestry(value.Stream.Attempt, false); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *runState) decodeScope(scopeID string) ([]flow.NodeCheckpoint, error) {
	return s.decodeScopeRecords(scopeID, true)
}

// validateLoaded 还要检查失败祖先下的旧成果，但不为它们准备运行恢复，
// 不要求旧活跃来源可续读，也不将旧来源的真实失败当成格式损坏。
func (s *runState) decodeScopeRecords(scopeID string, restore bool) ([]flow.NodeCheckpoint, error) {
	scope, ok := s.record.Scopes[scopeID]
	if !ok {
		return nil, fmt.Errorf("durable: unknown checkpoint scope")
	}
	loc := location{scope.Graph, scope.Path}
	gs, ok := s.def.graphs[loc]
	if !ok {
		return nil, fmt.Errorf("durable: record has an unknown graph site")
	}
	out := make([]flow.NodeCheckpoint, 0, len(scope.Nodes))
	for _, id := range gs.order {
		if node, exists := scope.Nodes[id]; exists {
			if err := s.checkDependencies(scopeID, scope.Nodes, id, true); err != nil {
				return nil, err
			}
			decoded, err := s.def.decodeNode(loc, node)
			if err != nil {
				return nil, err
			}
			for i, output := range node.Outputs {
				if output.Stream != nil {
					if !s.streamComesFrom(scopeID, output.Name, output.Stream.ID, make(map[string]bool)) {
						return nil, fmt.Errorf("durable: node output references an unrelated source")
					}
					if !restore {
						if err := s.checkStreamReferenceRecord(s.record, *output.Stream, true); err != nil {
							return nil, err
						}
						continue
					}
					descriptor, err := s.restoreStreamReference(decoded.Outputs[i].Key, *output.Stream)
					if err != nil {
						return nil, err
					}
					decoded.Outputs[i].Stream = &descriptor
				}
			}
			out = append(out, decoded)
		}
	}
	if len(out) != len(scope.Nodes) {
		return nil, fmt.Errorf("durable: scope contains unknown node records")
	}
	return out, nil
}

func (s *runState) checkDependencies(scopeID string, nodes map[string]NodeRecord, nodeID string, historical bool) error {
	scope := s.record.Scopes[scopeID]
	gs := s.def.graphs[location{scope.Graph, scope.Path}]
	n, ok := gs.nodes[nodeID]
	if !ok {
		return fmt.Errorf("durable: checkpoint node is unknown")
	}
	// Sub 的 Requires 描述 In 接线，不是整节点的到达门。未使用的入口仍可
	// pending，而独立子图成果已经完整提交；不能额外要求它的生产者先确认。
	// 实际业务节点仍在各自作用域按下面的规则核依赖，普通输出也仍须完整提交。
	if _, mount := gs.children[nodeID]; mount {
		return nil
	}
	for _, k := range n.Requires {
		if producer, internal := gs.producers[k.Name]; internal {
			if _, exists := nodes[producer]; !exists {
				if k.Element != nil && s.hasIncrementalSource(scopeID, k.Name, historical) {
					continue
				}
				return fmt.Errorf("durable: checkpoint set lacks a required producer")
			}
		}
	}
	return nil
}

func (s *runState) validateLoaded() error {
	r := s.record
	root, ok := r.Scopes[r.RootScope]
	if r.Revision == 0 || !validIdentity(r.RootScope) || !ok ||
		(location{root.Graph, root.Path}) != s.def.root || root.Inputs != r.Inputs || !validDigest(r.Inputs) ||
		r.Scopes == nil || r.Attempts == nil || validateSemanticEvidence(r) != nil {
		return fmt.Errorf("durable: invalid run record header or root scope")
	}
	if _, collision := r.Attempts[r.RootScope]; collision {
		return fmt.Errorf("durable: root scope collides with an attempt")
	}
	index, err := buildRecoverySummaryIndex(r)
	if err != nil {
		return err
	}
	s.summaryIndex = index
	for _, prefix := range index.messages {
		root, _, err := s.rootAttempt(prefix.ProcessingAttempt)
		if err != nil || root.Parent != prefix.ProcessingScope || root.NodeID != prefix.NodeID || !s.nodeReadsStream(prefix.ProcessingScope, prefix.NodeID, prefix.Input) {
			return fmt.Errorf("%w: message recovery summary owner or input mismatch", ErrInvalidRecord)
		}
	}
	for _, prefix := range index.retries {
		if err := s.validateAncestry(prefix.Parent); err != nil {
			return err
		}
	}
	type groupKey struct{ parent, node, boundary string }
	groups := make(map[groupKey]map[int]AttemptRecord)
	for _, id := range sortedKeys(r.Attempts) {
		a := r.Attempts[id]
		if !validIdentity(id) || a.Index < 1 || a.Limit < 1 || a.Index > a.Limit || a.NodeID == "" ||
			(a.State != AttemptActive && a.State != AttemptFailed && a.State != AttemptConfirmed) {
			return fmt.Errorf("durable: invalid persisted attempt")
		}
		if a.Boundary == "" {
			parent, ok := r.Scopes[a.Parent]
			gs := s.def.graphs[location{parent.Graph, parent.Path}]
			if !ok || gs == nil || a.Limit != 1 {
				return fmt.Errorf("durable: invalid persisted root attempt")
			}
			if _, ok := gs.nodes[a.NodeID]; !ok {
				return fmt.Errorf("durable: persisted attempt refers to an unknown node")
			}
			if a.State == AttemptConfirmed {
				n, ok := parent.Nodes[a.NodeID]
				if !ok || n.Attempt != id {
					return fmt.Errorf("durable: confirmed attempt has no complete node record")
				}
			}
		} else {
			p, ok := r.Attempts[a.Parent]
			if !ok || p.NodeID != a.NodeID || a.State == AttemptConfirmed {
				return fmt.Errorf("durable: invalid persisted Retry attempt")
			}
		}
		key := groupKey{a.Parent, a.NodeID, a.Boundary}
		if groups[key] == nil {
			groups[key] = make(map[int]AttemptRecord)
		}
		if _, duplicate := groups[key][a.Index]; duplicate {
			return fmt.Errorf("durable: duplicate persisted attempt index")
		}
		groups[key][a.Index] = a
		if err := s.validateAncestry(id); err != nil {
			return err
		}
	}
	for key, attempts := range groups {
		start, limit := 1, attempts[1].Limit
		if prefix, ok := index.retries[retrySummaryGroup{key.parent, key.node, key.boundary}]; ok {
			if prefix.ThroughIndex > prefix.Limit-len(attempts) {
				return fmt.Errorf("durable: compressed retry suffix exceeds its budget")
			}
			start, limit = prefix.ThroughIndex+1, prefix.Limit
		}
		for offset := 0; offset < len(attempts); offset++ {
			a, ok := attempts[start+offset]
			if !ok || a.Limit != limit || (offset < len(attempts)-1 && a.State != AttemptFailed) {
				return fmt.Errorf("durable: invalid persisted attempt sequence")
			}
		}
	}
	for _, id := range sortedKeys(r.Scopes) {
		scope := r.Scopes[id]
		loc := location{scope.Graph, scope.Path}
		if !validIdentity(id) || scope.Nodes == nil || !validDigest(scope.Inputs) || s.def.graphs[loc] == nil {
			return fmt.Errorf("durable: invalid persisted graph scope")
		}
		if id != r.RootScope {
			ra, _, err := s.rootAttempt(id)
			if err != nil {
				return err
			}
			parent := r.Scopes[ra.Parent]
			gs := s.def.graphs[location{parent.Graph, parent.Path}]
			if gs == nil || gs.children[ra.NodeID] != loc {
				return fmt.Errorf("durable: persisted child scope does not match its mount")
			}
		}
		for key, n := range scope.Nodes {
			a, ok := r.Attempts[n.Attempt]
			if key != n.NodeID || !ok || a.Parent != id || a.NodeID != key || a.Boundary != "" || a.State != AttemptConfirmed {
				return fmt.Errorf("durable: persisted node root association mismatch")
			}
		}
		// 失败祖先下的旧成果也必须可解码且依赖闭合，但运行时永不复用它们。
		if _, err := s.decodeScopeRecords(id, false); err != nil {
			return err
		}
	}
	return s.validateStreams()
}

// validateAncestry 校验结构（包括失败祖先后面的部分），不把逻辑失效误报成格式损坏。
func (s *runState) validateAncestry(id string) error {
	seen := make(map[string]bool)
	for id != s.record.RootScope {
		if seen[id] {
			return fmt.Errorf("durable: persisted ancestry cycle")
		}
		seen[id] = true
		a, ok := s.record.Attempts[id]
		if !ok {
			return fmt.Errorf("durable: missing persisted attempt ancestor")
		}
		if a.Boundary == "" {
			if _, ok := s.record.Scopes[a.Parent]; !ok {
				return fmt.Errorf("durable: missing persisted graph ancestor")
			}
		} else {
			p, ok := s.record.Attempts[a.Parent]
			if !ok || p.NodeID != a.NodeID {
				return fmt.Errorf("durable: invalid persisted Retry ancestor")
			}
		}
		id = a.Parent
	}
	return nil
}

func (s *runState) restored(scopeID string, records []flow.NodeCheckpoint) (err error) {
	if s.event == nil || len(records) == 0 {
		return nil
	}
	s.mu.Lock()
	scope := s.record.Scopes[scopeID]
	runID := s.record.RunID
	s.mu.Unlock()
	// 每次回调单独标记正常返回，才能识别后续回调的兼容模式 panic(nil)。
	// operationPanic 保留 error 原因，显示文本仍只含操作信息。
	returned := false
	defer func() {
		if !returned {
			err = operationPanic("recovery event callback", recover())
		}
	}()
	for _, n := range records {
		returned = false
		err = s.event(Event{Kind: EventRestored, RunID: runID, Scope: scopeID, Graph: scope.Graph, Path: scope.Path, NodeID: n.NodeID})
		returned = true
		if err != nil {
			return &operationError{op: "recovery event callback", cause: err}
		}
	}
	return nil
}

func validIdentity(id string) bool {
	bytes, err := hex.DecodeString(id)
	return err == nil && len(bytes) == 16
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
