package durable

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"

	flow "github.com/Luo-root/pulse/core/flow"
)

func streamID(id flow.CheckpointStreamID) StreamIDRecord {
	return StreamIDRecord{Scope: id.Scope, NodeID: id.NodeID, Key: id.Key, Group: id.Group, Generation: id.Generation}
}

func (id StreamIDRecord) checkpoint() flow.CheckpointStreamID {
	return flow.CheckpointStreamID{Scope: id.Scope, NodeID: id.NodeID, Key: id.Key, Group: id.Group, Generation: id.Generation}
}

// 长度无歧义的稳定身份；Generation 单独核验，不因恢复更换消息预算的归属。
func streamKey(id StreamIDRecord) string {
	data, _ := json.Marshal([4]string{id.Scope, id.NodeID, id.Key, id.Group})
	return digest(data)
}

func managedKey(scope, parent, node string) string {
	data, _ := json.Marshal([3]string{scope, parent, node})
	return digest(data)
}

func (d *definition) encodeDescriptor(key flow.CheckpointKey, value flow.CheckpointStreamDescriptor) (StreamDescriptorRecord, error) {
	c, err := d.codec(key)
	if err != nil {
		return StreamDescriptorRecord{}, err
	}
	id := value.ID
	if key.Element == nil || key.Element != value.Element || !validIdentity(id.Scope) || id.NodeID == "" || id.Key == "" || id.Group == "" ||
		id.Generation == 0 || !validIdentity(value.Attempt) || value.Graph == "" || value.Source.ID == "" || value.Capacity < 1 || !streamTerminal(string(value.Terminal), value.Stopped) {
		return StreamDescriptorRecord{}, fmt.Errorf("durable: invalid stream descriptor")
	}
	return StreamDescriptorRecord{ID: streamID(id), Graph: value.Graph, Path: value.Path, Attempt: value.Attempt,
		TypeID: c.id, Version: c.version, SourceID: value.Source.ID, Resumable: value.Source.Resumable, Capacity: value.Capacity,
		Terminal: string(value.Terminal), Stopped: value.Stopped}, nil
}

func (d *definition) decodeDescriptor(key flow.CheckpointKey, record StreamDescriptorRecord) (flow.CheckpointStreamDescriptor, error) {
	value := flow.CheckpointStreamDescriptor{ID: record.ID.checkpoint(), Graph: record.Graph, Path: record.Path, Attempt: record.Attempt,
		Element: key.Element, Source: flow.CheckpointStreamSource{ID: record.SourceID, Resumable: record.Resumable}, Capacity: record.Capacity,
		Terminal: flow.StreamTerminal(record.Terminal), Stopped: record.Stopped}
	encoded, err := d.encodeDescriptor(key, value)
	if err != nil {
		return value, err
	}
	if encoded != record {
		return value, fmt.Errorf("durable: stream element codec mismatch")
	}
	return value, nil
}

func streamTerminal(terminal string, stopped bool) bool {
	// stopped 是写端在读取组已停止后得出的终态，读取组 Stop 不能倒退。
	if terminal == string(flow.StreamStopped) && !stopped {
		return false
	}
	return terminal == "" || terminal == string(flow.StreamCompleted) || terminal == string(flow.StreamStopped) ||
		terminal == string(flow.StreamFailed) || terminal == string(flow.StreamCanceled)
}

func (d *definition) decodeValue(key flow.CheckpointKey, v ValueRecord) (flow.CheckpointOutput, error) {
	o := flow.CheckpointOutput{Key: key, State: flow.SlotState(v.State)}
	c, err := d.codec(key)
	if err != nil {
		return o, err
	}
	if v.Name != key.Name || v.TypeID != c.id || v.Version != c.version {
		return o, fmt.Errorf("durable: value codec or name mismatch")
	}
	if o.State == flow.SlotStateSkipped {
		if v.Data != nil || v.Digest != "" || v.Stream != nil {
			return o, fmt.Errorf("durable: skipped value contains data")
		}
		return o, nil
	}
	if o.State != flow.SlotStateReady {
		return o, fmt.Errorf("durable: invalid value state")
	}
	if key.Element != nil {
		if v.Stream == nil || len(v.Data) != 0 || v.Digest != "" {
			return o, fmt.Errorf("durable: stream value must contain only a descriptor")
		}
		value, err := d.decodeDescriptor(key, *v.Stream)
		o.Stream = &value
		return o, err
	}
	if v.Stream != nil || !validDigest(v.Digest) || digest(v.Data) != v.Digest {
		return o, fmt.Errorf("durable: encoded value checksum mismatch")
	}
	o.Value, err = c.decode(v.Data)
	return o, err
}

func (d *definition) encodePayload(name string, typ reflect.Type, value any) (ValueRecord, error) {
	values, err := d.encodeOutputs([]flow.CheckpointOutput{{Key: flow.CheckpointKey{Name: name, Type: typ}, State: flow.SlotStateReady, Value: value}})
	if err != nil {
		return ValueRecord{}, err
	}
	return values[0], nil
}

func (d *definition) payloadType(value ValueRecord) (reflect.Type, error) {
	for typ, codec := range d.codecs {
		if codec.id == value.TypeID && codec.version == value.Version {
			return typ, nil
		}
	}
	return nil, fmt.Errorf("durable: payload has no matching registered codec")
}

func (d *definition) decodePayload(value ValueRecord) (flow.CheckpointState, error) {
	typ, err := d.payloadType(value)
	if err != nil {
		return flow.CheckpointState{}, err
	}
	if value.State != string(flow.SlotStateReady) || value.Stream != nil {
		return flow.CheckpointState{}, fmt.Errorf("durable: invalid payload state")
	}
	output, err := d.decodeValue(flow.CheckpointKey{Name: value.Name, Type: typ}, value)
	return flow.CheckpointState{Name: value.Name, Type: typ, Value: output.Value}, err
}

// childFingerprint 的 In 只编码稳定绑定身份；即使绑定值已经到达，也不把
// 该值加入指纹，因此 pending/ready 的到达时序不会改变同一次子图的身份。
// 其余固定输入始终按值编码；没有 In 时直接使用固定输入的值指纹。
func (s *runState) childFingerprint(loc location, req flow.CheckpointChild, parentScope string) (string, error) {
	if len(req.Bindings) == 0 {
		return s.def.inputsFingerprint(loc, req.Inputs)
	}
	type binding struct {
		Scope, Attempt, Graph, Path string
		Parent, Child               keyFingerprint
	}
	bindings := make([]binding, 0, len(req.Bindings))
	bound := make(map[string]bool)
	parent := s.record.Scopes[parentScope]
	parentSchema := s.def.graphs[location{parent.Graph, parent.Path}]
	for _, b := range req.Bindings {
		childKey, ok := s.def.graphs[loc].inputs[b.Child.Name]
		if !ok || childKey != b.Child || bound[b.Child.Name] || b.Scope != parentScope || b.Attempt != req.Attempt ||
			(location{b.Source.Graph, b.Source.Path}) != (location{parent.Graph, parent.Path}) {
			return "", fmt.Errorf("durable: invalid child binding identity")
		}
		var parentKey flow.CheckpointKey
		if producer, ok := parentSchema.producers[b.Parent.Name]; ok {
			for _, key := range parentSchema.nodes[producer].Provides {
				if key.Name == b.Parent.Name {
					parentKey = key
				}
			}
		} else {
			parentKey = parentSchema.inputs[b.Parent.Name]
		}
		if parentKey != b.Parent || parentKey.Type != childKey.Type {
			return "", fmt.Errorf("durable: child binding declaration mismatch")
		}
		pk, err := s.def.keyFingerprints([]flow.CheckpointKey{b.Parent, b.Child})
		if err != nil {
			return "", err
		}
		bound[b.Child.Name] = true
		bindings = append(bindings, binding{b.Scope, b.Attempt, b.Source.Graph, b.Source.Path, pk[0], pk[1]})
	}
	fixed := make([]flow.CheckpointOutput, 0, len(req.Inputs))
	for _, input := range req.Inputs {
		if !bound[input.Key.Name] {
			fixed = append(fixed, input)
		}
	}
	fixedHash, err := s.def.inputsFingerprint(loc, fixed)
	if err != nil {
		return "", err
	}
	sort.Slice(bindings, func(i, j int) bool { return bindings[i].Child.Name < bindings[j].Child.Name })
	data, err := json.Marshal(struct {
		Fixed    string
		Bindings []binding
	}{fixedHash, bindings})
	if err != nil {
		return "", err
	}
	return digest(data), nil
}
