package durable

// nodeReadsStream 核验持久来源确实沿静态 In/Out 接到了处理节点；别的合法流也不能冒充输入。
// Generation 另由 currentStream 核验，此处只判断稳定接线身份。
func (s *runState) nodeReadsStream(scopeID, node string, source StreamIDRecord) bool {
	scope, ok := s.record.Scopes[scopeID]
	if !ok {
		return false
	}
	gs := s.def.graphs[location{scope.Graph, scope.Path}]
	if gs == nil {
		return false
	}
	for _, key := range gs.nodes[node].Requires {
		if key.Element != nil && s.streamComesFrom(scopeID, key.Name, source, make(map[string]bool)) {
			return true
		}
	}
	return false
}

func (s *runState) streamComesFrom(scopeID, key string, source StreamIDRecord, seen map[string]bool) bool {
	visit := managedKey(scopeID, "", key)
	if seen[visit] {
		return false
	}
	seen[visit] = true
	scope, ok := s.record.Scopes[scopeID]
	if !ok {
		return false
	}
	gs := s.def.graphs[location{scope.Graph, scope.Path}]
	if gs == nil {
		return false
	}
	if producer, internal := gs.producers[key]; internal {
		if scopeID == source.Scope && producer == source.NodeID && key == source.Key {
			return true
		}
		if child, sub := gs.children[producer]; sub {
			for childID, record := range s.record.Scopes {
				if (location{record.Graph, record.Path}) != child {
					continue
				}
				root, _, err := s.rootAttempt(childID)
				if err != nil || root.Parent != scopeID || root.NodeID != producer {
					continue
				}
				for _, binding := range gs.binds[producer] {
					if binding.In || binding.Parent != key {
						continue
					}
					if s.streamComesFrom(childID, binding.Child, source, seen) {
						return true
					}
					// 已确认失败的子图不会重跑。内层透传可能从未建过作用域，
					// 但只能沿它的接线回到本层实际来源，不能认领子图内部的写端。
					if s.hasScopeFailure(childID) {
						inlet := s.def.streamInlet(child, binding.Child, make(map[streamInletKey]bool))
						if parent := gs.parentStreamKey(producer, inlet); parent != "" && s.streamComesFrom(scopeID, parent, source, seen) {
							return true
						}
					}
				}
			}
		}
		return false
	}
	if scopeID == s.record.RootScope {
		return false
	}
	root, _, err := s.rootAttempt(scopeID)
	if err != nil {
		return false
	}
	parent := s.record.Scopes[root.Parent]
	parentSchema := s.def.graphs[location{parent.Graph, parent.Path}]
	if parentSchema == nil {
		return false
	}
	key = parentSchema.parentStreamKey(root.NodeID, key)
	return key != "" && s.streamComesFrom(root.Parent, key, source, seen)
}

func (g *graphSchema) parentStreamKey(node, inlet string) string {
	for _, binding := range g.binds[node] {
		if binding.In && !binding.Fixed && binding.Child == inlet {
			return binding.Parent
		}
	}
	return ""
}

type streamInletKey struct {
	loc location
	key string
}

// streamInlet 只回溯静态透传。任何实际写端仍须由持久作用域和来源记录证明。
func (d *definition) streamInlet(loc location, key string, seen map[streamInletKey]bool) string {
	visit := streamInletKey{loc, key}
	if key == "" || seen[visit] {
		return ""
	}
	seen[visit] = true
	gs := d.graphs[loc]
	if gs.inputs[key].Element != nil {
		return key
	}
	producer := gs.producers[key]
	child, ok := gs.children[producer]
	if !ok {
		return ""
	}
	for _, binding := range gs.binds[producer] {
		if !binding.In && binding.Parent == key {
			inlet := d.streamInlet(child, binding.Child, seen)
			return d.streamInlet(loc, gs.parentStreamKey(producer, inlet), seen)
		}
	}
	return ""
}
