package durable

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"sync/atomic"

	pulseerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
)

type runState struct {
	mu      runStateGate
	session Session
	def     *definition
	record  RunRecord
	stopped atomic.Pointer[error]
	event   func(Event) error
	opened  map[string]bool
	// 同一 Resume 的各层恢复计划共用首次核验的权威描述符，后续 Open 升代际
	// 不得为晚装配的子图别名制造另一份本地消息账。
	restoreStreams map[string]StreamDescriptorRecord
	// 消息索引只定位各组最新尝试，record.Messages 始终是事实源。
	messageIndex      map[messageGroupKey]messageIndexEntry
	messageIndexReady bool
	// summaryIndex 只缓存已通过恢复校验的预算高水位；RunRecord 仍是事实源。
	// 摘要变更确认后清空，下一次访问重新构建，不在每次消息操作扫描历史。
	summaryIndex *recoverySummaryIndex
	// 节点根确认失败后不会再改变或随 Retry 压缩删除。按需从记录建立，确认增量后更新。
	failedScopes map[string]struct{}
}

// runStateGate 的零值可用。所有运行时操作共用同一把锁，Open 可以取消排队。
type runStateGate struct {
	once sync.Once
	held chan struct{}
}

func (g *runStateGate) Lock() {
	g.lock(nil)
}

func (g *runStateGate) lock(done <-chan struct{}) bool {
	g.once.Do(func() { g.held = make(chan struct{}, 1) })
	// 锁空闲时先取得锁，调用方仍可按既有顺序检查 stopped 和 context。
	select {
	case g.held <- struct{}{}:
		return true
	default:
	}
	select {
	case g.held <- struct{}{}:
		return true
	case <-done:
		return false
	}
}

func (g *runStateGate) Unlock() {
	<-g.held
}

func (s *runState) hooks() flow.CheckpointHooks {
	return flow.CheckpointHooks{OpenAttempt: s.openAttempt, FailAttempt: s.failAttempt, OpenChild: s.openChild, Commit: s.commit, StreamHooks: s.streamHooks()}
}

// 只有操作前的上下文检查可以返回这一明确事实。
// Store 错误（即使是可能已写入后的 context.Canceled）都会使可靠性检查停止。
func checkCheckpointContext(ctx context.Context) error {
	if ctx == nil {
		return fmt.Errorf("durable: nil checkpoint context")
	}
	if ctx.Err() != nil {
		return &pulseerrors.CheckpointNotStarted{}
	}
	return nil
}

// initialize 只在业务启动前调用；确认成功后发布，未知结果封闭本次运行。
func (s *runState) initialize(ctx context.Context, proposed RunRecord) (err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if stopped := s.stoppedError(); stopped != nil {
		return stopped
	}
	if err := checkCheckpointContext(ctx); err != nil {
		return err
	}
	if s.record.Revision != 0 {
		return s.stop(fmt.Errorf("%w: already initialized", ErrConflict))
	}
	proposed.Revision = 1
	// panic(nil) 在兼容模式下 recover 为 nil，须按调用是否正常返回判定。
	// Store panic 沿原契约不保留原值；Initialize 异常仍须锁存 stopped。
	returned := false
	defer func() {
		if !returned {
			_ = recover()
			err = s.stop(fmt.Errorf("durable: store initialize panicked"))
		}
	}()
	err = s.session.Initialize(ctx, cloneRecord(proposed))
	returned = true
	if err != nil {
		return s.stop(&operationError{op: "store initialize", cause: err})
	}
	s.record = cloneRecord(proposed)
	if err := s.rebuildMessageIndex(); err != nil {
		return s.stop(err)
	}
	return nil
}

// 首错一经发布便不再修改，Open 取消排队时也能在锁外读取。
func (s *runState) stoppedError() error {
	if err := s.stopped.Load(); err != nil {
		return *err
	}
	return nil
}

func (s *runState) stop(err error) error {
	if err != nil && s.stopped.CompareAndSwap(nil, &err) {
		return err
	}
	return s.stoppedError()
}

func (s *runState) openAttempt(ctx context.Context, req flow.CheckpointAttemptRequest) (flow.CheckpointAttempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if stopped := s.stoppedError(); stopped != nil {
		return flow.CheckpointAttempt{}, stopped
	}
	if err := checkCheckpointContext(ctx); err != nil {
		return flow.CheckpointAttempt{}, err
	}
	loc := location{req.Site.Graph, req.Site.Path}
	gs, ok := s.def.graphs[loc]
	if !ok {
		return flow.CheckpointAttempt{}, fmt.Errorf("durable: attempt has an unknown graph site")
	}
	if _, ok := gs.nodes[req.NodeID]; !ok {
		return flow.CheckpointAttempt{}, fmt.Errorf("durable: attempt has an unknown node")
	}
	if req.Boundary == "" {
		parent, ok := s.record.Scopes[req.Parent]
		if !ok || req.Limit != 1 || (location{parent.Graph, parent.Path}) != loc {
			return flow.CheckpointAttempt{}, fmt.Errorf("durable: invalid root attempt parent or limit")
		}
		if err := s.activeScope(req.Parent); err != nil {
			return flow.CheckpointAttempt{}, err
		}
	} else {
		parent, ok := s.record.Attempts[req.Parent]
		if !ok || req.Limit <= 0 || parent.NodeID != req.NodeID {
			return flow.CheckpointAttempt{}, fmt.Errorf("durable: invalid Retry attempt parent or limit")
		}
		root, _, err := s.rootAttempt(req.Parent)
		if err != nil {
			return flow.CheckpointAttempt{}, err
		}
		scope := s.record.Scopes[root.Parent]
		if (location{scope.Graph, scope.Path}) != loc {
			return flow.CheckpointAttempt{}, fmt.Errorf("durable: Retry attempt site mismatch")
		}
		if err := s.activeAttempt(req.Parent); err != nil {
			return flow.CheckpointAttempt{}, err
		}
	}
	var latest AttemptRecord
	var latestID string
	if hasAnySemanticEvidence(s.record) && req.Boundary != "" {
		index, err := s.recoverySummaries()
		if err != nil {
			return flow.CheckpointAttempt{}, err
		}
		if prefix, ok := index.retries[retrySummaryGroup{req.Parent, req.NodeID, req.Boundary}]; ok {
			if prefix.Limit != req.Limit {
				return flow.CheckpointAttempt{}, fmt.Errorf("%w: compressed attempt limit mismatch", ErrConflict)
			}
			latestID = prefix.LastPrunedID
			latest = AttemptRecord{Parent: req.Parent, NodeID: req.NodeID, Boundary: req.Boundary, Index: prefix.ThroughIndex, Limit: prefix.Limit, State: AttemptFailed}
		}
	}
	for id, a := range s.record.Attempts {
		if a.Parent == req.Parent && a.NodeID == req.NodeID && a.Boundary == req.Boundary {
			if a.Limit != req.Limit {
				return flow.CheckpointAttempt{}, fmt.Errorf("%w: attempt limit mismatch", ErrConflict)
			}
			if a.Index > latest.Index {
				latestID, latest = id, a
			}
		}
	}
	if latestID != "" {
		switch latest.State {
		case AttemptActive:
			resumed := true
			attempt := flow.CheckpointAttempt{Scope: latestID, Index: latest.Index, Resumed: &resumed}
			if req.Boundary == "" {
				if err := s.activeAttempt(latestID); err != nil {
					return flow.CheckpointAttempt{}, err
				}
				values, err := s.restoreAttemptValues(req.Parent, latestID, req.NodeID)
				if err != nil {
					return flow.CheckpointAttempt{}, err
				}
				attempt.Values = values
			}
			return attempt, nil
		case AttemptFailed:
			if latest.Index >= req.Limit {
				return flow.CheckpointAttempt{Scope: latestID, Index: latest.Index, Exhausted: true}, nil
			}
		case AttemptConfirmed:
			return flow.CheckpointAttempt{}, fmt.Errorf("durable: confirmed node attempt cannot be reopened")
		default:
			return flow.CheckpointAttempt{}, fmt.Errorf("durable: invalid attempt state")
		}
	}
	id, err := s.newID()
	if err != nil {
		return flow.CheckpointAttempt{}, err
	}
	tx := newRecordTransaction(s.record.Revision)
	a := AttemptRecord{Parent: req.Parent, NodeID: req.NodeID, Boundary: req.Boundary,
		Index: latest.Index + 1, Limit: req.Limit, State: AttemptActive}
	if err := tx.putAttempt(id, nil, a); err != nil {
		return flow.CheckpointAttempt{}, err
	}
	if err := s.commitRecordTransaction(ctx, tx); err != nil {
		return flow.CheckpointAttempt{}, err
	}
	resumed := false
	return flow.CheckpointAttempt{Scope: id, Index: a.Index, Resumed: &resumed}, nil
}

func (s *runState) failAttempt(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if stopped := s.stoppedError(); stopped != nil {
		return stopped
	}
	if err := checkCheckpointContext(ctx); err != nil {
		return err
	}
	a, ok := s.record.Attempts[id]
	if !ok {
		return fmt.Errorf("durable: unknown failed attempt")
	}
	if a.State == AttemptFailed {
		return nil
	}
	if err := s.activeAttempt(id); err != nil {
		return err
	}
	tx := newRecordTransaction(s.record.Revision)
	expected := a
	a.State = AttemptFailed
	if err := tx.putAttempt(id, &expected, a); err != nil {
		return err
	}
	return s.commitRecordTransaction(ctx, tx)
}

func (s *runState) rootAttempt(id string) (AttemptRecord, string, error) {
	seen := make(map[string]bool)
	for {
		if seen[id] {
			return AttemptRecord{}, "", fmt.Errorf("durable: attempt ancestry cycle")
		}
		seen[id] = true
		a, ok := s.record.Attempts[id]
		if !ok {
			return AttemptRecord{}, "", fmt.Errorf("durable: missing attempt ancestor")
		}
		if a.Boundary == "" {
			return a, id, nil
		}
		parent, ok := s.record.Attempts[a.Parent]
		if !ok || parent.NodeID != a.NodeID {
			return AttemptRecord{}, "", fmt.Errorf("durable: Retry ancestor node mismatch")
		}
		id = a.Parent
	}
}

func (s *runState) activeScope(id string) error {
	if id == s.record.RootScope {
		return nil
	}
	return s.activeAttempt(id)
}

// ancestry 沿 Retry → 节点根 → 子图 Scope → 父 Attempt 检查整条链。
// activeOnly 在变更时要求全部仍活跃；读取时允许已确认祖先，但失败永不有效。
func (s *runState) ancestry(id string, activeOnly bool) error {
	seen := make(map[string]bool)
	for id != s.record.RootScope {
		if seen[id] {
			return fmt.Errorf("durable: persistent ancestry cycle")
		}
		seen[id] = true
		a, ok := s.record.Attempts[id]
		if !ok || a.State == AttemptFailed || (activeOnly && a.State != AttemptActive) {
			return fmt.Errorf("durable: inactive attempt ancestry")
		}
		if a.Boundary == "" {
			if _, ok := s.record.Scopes[a.Parent]; !ok {
				return fmt.Errorf("durable: missing graph scope ancestor")
			}
		}
		id = a.Parent
	}
	return nil
}

func (s *runState) activeAttempt(id string) error { return s.ancestry(id, true) }

func randomID() (string, error) {
	var data [16]byte
	if _, err := rand.Read(data[:]); err != nil {
		return "", fmt.Errorf("durable: random identity generation failed")
	}
	return hex.EncodeToString(data[:]), nil
}

func (s *runState) newID() (string, error) {
	for range 3 {
		id, err := randomID()
		if err != nil {
			return "", err
		}
		_, scopeExists := s.record.Scopes[id]
		_, attemptExists := s.record.Attempts[id]
		_, messageExists := s.record.Messages[id]
		reserved := false
		if hasAnySemanticEvidence(s.record) {
			index, err := s.recoverySummaries()
			if err != nil {
				return "", err
			}
			reserved = index.reserved[id]
		}
		if !scopeExists && !attemptExists && !messageExists && !reserved {
			return id, nil
		}
	}
	return "", fmt.Errorf("durable: persistent identity collision")
}

// restoreAttemptValues 只认当前完整节点根尝试的已提交普通输出。Core 将它们恢复进
// checkpoint 外帧，不提前发布执行槽，也不重做已经确认的输入消息。
func (s *runState) restoreAttemptValues(scopeID, parent, nodeID string) ([]flow.CheckpointOutput, error) {
	managed, exists := s.record.Managed[managedKey(scopeID, parent, nodeID)]
	if !exists {
		return nil, nil
	}
	if managed.Scope != scopeID || managed.Parent != parent || managed.NodeID != nodeID {
		return nil, fmt.Errorf("durable: restored message values have a different processing owner")
	}
	scope := s.record.Scopes[scopeID]
	gs := s.def.graphs[location{scope.Graph, scope.Path}]
	if gs == nil {
		return nil, fmt.Errorf("durable: restored message values have an unknown graph")
	}
	node, ok := gs.nodes[nodeID]
	if !ok {
		return nil, fmt.Errorf("durable: restored message values have an unknown node")
	}
	keys := make(map[string]flow.CheckpointKey, len(node.Provides))
	for _, key := range node.Provides {
		keys[key.Name] = key
	}
	values := make([]flow.CheckpointOutput, 0, len(managed.Values))
	for _, value := range managed.Values {
		key, ok := keys[value.Name]
		if !ok || key.Element != nil || value.Stream != nil {
			return nil, fmt.Errorf("durable: restored message value is duplicate, undeclared or a stream")
		}
		delete(keys, value.Name)
		decoded, err := s.def.decodeValue(key, value)
		if err != nil {
			return nil, err
		}
		values = append(values, decoded)
	}
	return values, nil
}
