package durable

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strings"

	pulseerrors "github.com/Luo-root/pulse/core/errors"
	flow "github.com/Luo-root/pulse/core/flow"
)

type location struct{ graph, path string }

type graphSchema struct {
	nodes     map[string]flow.CheckpointNode
	order     []string
	inputs    map[string]flow.CheckpointKey
	outputs   map[string]flow.CheckpointKey
	producers map[string]string
	children  map[string]location
	binds     map[string][]flow.BindShape
}

type definition struct {
	fingerprint string
	root        location
	graphs      map[location]*graphSchema
	codecs      map[reflect.Type]codecEntry
}

type keyFingerprint struct {
	Name, TypeID, Version string
	Stream                bool `json:",omitempty"`
}

type nodeFingerprint struct {
	Graph, Path, ID, Stream string
	Requires, Provides      []keyFingerprint
}

type portFingerprint struct {
	Graph, Path   string
	Key           keyFingerprint
	Input, Output bool
}

type definitionProjection struct {
	Topology *flow.Topology
	Nodes    []nodeFingerprint
	Ports    []portFingerprint
}

func inspectDefinition(g *flow.Graph, codecs map[reflect.Type]codecEntry) (*definition, error) {
	var projection definitionProjection
	return projection.inspect(g, codecs)
}

func (p *definitionProjection) inspect(g *flow.Graph, codecs map[reflect.Type]codecEntry) (*definition, error) {
	if g == nil {
		return nil, fmt.Errorf("durable: graph is required")
	}
	if err := g.Validate().Err(); err != nil {
		return nil, err
	}
	top := g.Topology()
	d := &definition{root: location{top.Graph.ID, top.Graph.Path}, graphs: make(map[location]*graphSchema), codecs: codecs}
	var walk func(*flow.Topology)
	walk = func(t *flow.Topology) {
		s := &graphSchema{nodes: make(map[string]flow.CheckpointNode), inputs: make(map[string]flow.CheckpointKey),
			outputs: make(map[string]flow.CheckpointKey), producers: make(map[string]string), children: make(map[string]location), binds: make(map[string][]flow.BindShape)}
		for _, n := range t.Nodes {
			s.order = append(s.order, n.ID)
			for _, k := range n.Provides {
				s.producers[k.Name] = n.ID
			}
			if n.Sub != nil {
				s.binds[n.ID] = append([]flow.BindShape(nil), n.Binds...)
				s.children[n.ID] = location{n.Sub.Graph.ID, n.Sub.Graph.Path}
				walk(n.Sub)
			}
		}
		d.graphs[location{t.Graph.ID, t.Graph.Path}] = s
	}
	walk(top)
	var nodes []nodeFingerprint
	for _, n := range g.CheckpointNodes() {
		s, ok := d.graphs[location{n.Graph, n.Path}]
		if !ok {
			return nil, fmt.Errorf("durable: unknown checkpoint declaration at %q", n.Path)
		}
		if _, exists := s.nodes[n.ID]; exists {
			return nil, fmt.Errorf("durable: duplicate checkpoint node declaration")
		}
		nf := nodeFingerprint{Graph: n.Graph, Path: n.Path, ID: n.ID, Stream: n.Stream}
		var err error
		if nf.Requires, err = d.keyFingerprints(n.Requires); err != nil {
			return nil, err
		}
		if nf.Provides, err = d.keyFingerprints(n.Provides); err != nil {
			return nil, err
		}
		s.nodes[n.ID] = n
		nodes = append(nodes, nf)
	}
	var ports []portFingerprint
	for _, p := range g.CheckpointPorts() {
		s, ok := d.graphs[location{p.Graph, p.Path}]
		if !ok || (!p.Input && !p.Output) {
			return nil, fmt.Errorf("durable: invalid checkpoint port declaration")
		}
		keys, err := d.keyFingerprints([]flow.CheckpointKey{p.Key})
		if err != nil {
			return nil, err
		}
		if p.Input {
			s.inputs[p.Key.Name] = p.Key
		}
		if p.Output {
			s.outputs[p.Key.Name] = p.Key
		}
		ports = append(ports, portFingerprint{Graph: p.Graph, Path: p.Path, Key: keys[0], Input: p.Input, Output: p.Output})
	}
	for _, s := range d.graphs {
		if len(s.order) != len(s.nodes) {
			return nil, fmt.Errorf("durable: incomplete checkpoint declarations")
		}
	}
	*p = definitionProjection{top, nodes, ports}
	data, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("durable: definition fingerprint failed")
	}
	d.fingerprint = digest(data)
	return d, nil
}

// 只有当前摘要失配时才在本次检查的拓扑副本上还原旧类型名。每次只比对整张图的一种历史形状。
func (p *definitionProjection) matches(d *definition, stored string) bool {
	if stored == d.fingerprint {
		return true
	}
	d.restoreRootPackageTags(p.Topology)
	data, err := json.Marshal(p)
	return err == nil && digest(data) == stored
}

func (d *definition) restoreRootPackageTags(top *flow.Topology) {
	schema := d.graphs[location{top.Graph.ID, top.Graph.Path}]
	for _, ports := range [][]flow.KeyShape{top.Graph.InPorts, top.Graph.OutPorts} {
		for i, port := range ports {
			key, ok := schema.inputs[port.Name]
			if !ok {
				key = schema.outputs[port.Name]
			}
			ports[i].Type = rootPackageTypeTag(port.Type, key.Type)
		}
	}
	for _, node := range top.Nodes {
		decl := schema.nodes[node.ID]
		for i, key := range node.Requires {
			node.Requires[i].Type = rootPackageTypeTag(key.Type, decl.Requires[i].Type)
		}
		for i, key := range node.Provides {
			node.Provides[i].Type = rootPackageTypeTag(key.Type, decl.Provides[i].Type)
		}
		if node.Sub != nil {
			d.restoreRootPackageTags(node.Sub)
		}
	}
}

// 泛型实参使用完整路径。把引号内的结构体标签作为一个整体，避免重写标签里的路径。
var movedTypeToken = regexp.MustCompile(`"(?:[^"\\]|\\.)*"|\.\.\.|[^][ ,()*{};\t"]+`)

func rootPackageTypeTag(tag string, typ reflect.Type) string {
	const root = "github.com/Luo-root/pulse"
	if !strings.Contains(tag, root+"/core/") && !strings.Contains(tag, "errors.") {
		return tag
	}
	var errorTypes []reflect.Type
	if strings.Contains(tag, "errors.") {
		errorTypes = appendErrorTypes(nil, typ)
	}
	return movedTypeToken.ReplaceAllStringFunc(tag, func(token string) string {
		for _, path := range []string{root + "/core/flow.", root + "/core/errors."} {
			if name, ok := strings.CutPrefix(token, path); ok && !strings.ContainsAny(name, "./") {
				return root + "." + name
			}
		}
		if len(errorTypes) > 0 && token == "errors."+errorTypes[0].Name() {
			errType := errorTypes[0]
			errorTypes = errorTypes[1:]
			if errType.PkgPath() == reflect.TypeFor[pulseerrors.SkipError]().PkgPath() {
				return "pulse." + errType.Name()
			}
		}
		return token
	})
}

// 短名可能来自其他同名包。按匿名容器的打印顺序关联真实类型，具名类型只展示自身。
func appendErrorTypes(out []reflect.Type, typ reflect.Type) []reflect.Type {
	if typ.Name() != "" {
		if typ.PkgPath() == reflect.TypeFor[pulseerrors.SkipError]().PkgPath() || strings.HasPrefix(typ.String(), "errors.") {
			return append(out, typ)
		}
		return out
	}
	switch typ.Kind() {
	case reflect.Map:
		out = appendErrorTypes(out, typ.Key())
		return appendErrorTypes(out, typ.Elem())
	case reflect.Array, reflect.Slice, reflect.Pointer, reflect.Chan:
		return appendErrorTypes(out, typ.Elem())
	case reflect.Interface:
		for method := range typ.Methods() {
			out = appendErrorTypes(out, method.Type)
		}
	case reflect.Func:
		for input := range typ.Ins() {
			out = appendErrorTypes(out, input)
		}
		for output := range typ.Outs() {
			out = appendErrorTypes(out, output)
		}
	case reflect.Struct:
		for field := range typ.Fields() {
			out = appendErrorTypes(out, field.Type)
		}
	}
	return out
}

func (d *definition) keyFingerprints(keys []flow.CheckpointKey) ([]keyFingerprint, error) {
	out := make([]keyFingerprint, 0, len(keys))
	for _, k := range keys {
		c, err := d.codec(k)
		if err != nil {
			return nil, err
		}
		out = append(out, keyFingerprint{Name: k.Name, TypeID: c.id, Version: c.version, Stream: k.Element != nil})
	}
	return out, nil
}

func (d *definition) codec(k flow.CheckpointKey) (codecEntry, error) {
	typ := k.Type
	if k.Element != nil {
		typ = k.Element
	}
	if k.Name == "" || k.Type == nil || !supportedType(typ, make(map[reflect.Type]bool)) {
		return codecEntry{}, fmt.Errorf("durable: key %q has a non-persistable type", k.Name)
	}
	c, ok := d.codecs[typ]
	if !ok {
		return codecEntry{}, fmt.Errorf("durable: key %q has no registered codec", k.Name)
	}
	return c, nil
}

func (d *definition) encodeOutputs(outputs []flow.CheckpointOutput) ([]ValueRecord, error) {
	out := make([]ValueRecord, 0, len(outputs))
	seen := make(map[string]bool, len(outputs))
	for _, o := range outputs {
		if seen[o.Key.Name] {
			return nil, fmt.Errorf("durable: duplicate checkpoint output")
		}
		seen[o.Key.Name] = true
		c, err := d.codec(o.Key)
		if err != nil {
			return nil, err
		}
		v := ValueRecord{Name: o.Key.Name, TypeID: c.id, Version: c.version, State: string(o.State)}
		switch o.State {
		case flow.SlotStateReady:
			if o.Key.Element != nil {
				if o.Value != nil || o.Stream == nil {
					return nil, fmt.Errorf("durable: stream output requires only a descriptor")
				}
				descriptor, err := d.encodeDescriptor(o.Key, *o.Stream)
				if err != nil {
					return nil, err
				}
				v.Stream = &descriptor
			} else {
				if o.Stream != nil {
					return nil, fmt.Errorf("durable: ordinary output carries a stream descriptor")
				}
				v.Data, err = c.encode(o.Value)
				if err != nil {
					return nil, err
				}
				v.Digest = digest(v.Data)
			}
		case flow.SlotStateSkipped:
			if o.Value != nil || o.Stream != nil {
				return nil, fmt.Errorf("durable: skipped output contains a value")
			}
		default:
			return nil, fmt.Errorf("durable: checkpoint output has invalid state")
		}
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (d *definition) inputsFingerprint(loc location, inputs []flow.CheckpointOutput) (string, error) {
	s, ok := d.graphs[loc]
	if !ok {
		return "", fmt.Errorf("durable: unknown input scope")
	}
	for _, in := range inputs {
		k, ok := s.inputs[in.Key.Name]
		if !ok || k.Type != in.Key.Type {
			return "", fmt.Errorf("durable: invalid input declaration")
		}
	}
	values, err := d.encodeOutputs(inputs)
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(values)
	if err != nil {
		return "", fmt.Errorf("durable: input fingerprint failed")
	}
	return digest(data), nil
}

func (d *definition) decodeNode(loc location, node NodeRecord) (flow.NodeCheckpoint, error) {
	s, ok := d.graphs[loc]
	if !ok {
		return flow.NodeCheckpoint{}, fmt.Errorf("durable: unknown record scope")
	}
	n, ok := s.nodes[node.NodeID]
	if !ok || (node.Reason != string(flow.NodeCompleted) && node.Reason != string(flow.NodeSkipped)) || len(node.Outputs) != len(n.Provides) {
		return flow.NodeCheckpoint{}, fmt.Errorf("durable: invalid complete node record")
	}
	keys := make(map[string]flow.CheckpointKey, len(n.Provides))
	for _, k := range n.Provides {
		keys[k.Name] = k
	}
	out := flow.NodeCheckpoint{NodeID: node.NodeID, Reason: flow.NodeFinishReason(node.Reason)}
	for _, v := range node.Outputs {
		k, ok := keys[v.Name]
		if !ok {
			return flow.NodeCheckpoint{}, fmt.Errorf("durable: unknown or duplicate output record")
		}
		delete(keys, v.Name)
		c, err := d.codec(k)
		if err != nil {
			return flow.NodeCheckpoint{}, err
		}
		if v.TypeID != c.id || v.Version != c.version {
			return flow.NodeCheckpoint{}, fmt.Errorf("durable: output codec mismatch")
		}
		o := flow.CheckpointOutput{Key: k, State: flow.SlotState(v.State)}
		switch o.State {
		case flow.SlotStateReady:
			o, err = d.decodeValue(k, v)
			if err != nil {
				return flow.NodeCheckpoint{}, err
			}
			if o.Stream != nil && o.Stream.Terminal != flow.StreamCompleted && o.Stream.Terminal != flow.StreamStopped {
				// Sub 保存的是实时别名；挂载点完成不承诺实际来源已经结束。
				// 真正写端仍必须随自己的完整节点提交成功终态。
				_, mount := s.children[node.NodeID]
				if !mount || o.Stream.Terminal != "" {
					return flow.NodeCheckpoint{}, fmt.Errorf("durable: complete node references unfinished stream")
				}
			}
		case flow.SlotStateSkipped:
			if len(v.Data) != 0 || v.Digest != "" || v.Stream != nil {
				return flow.NodeCheckpoint{}, fmt.Errorf("durable: skipped record contains encoded data")
			}
		default:
			return flow.NodeCheckpoint{}, fmt.Errorf("durable: invalid output record state")
		}
		out.Outputs = append(out.Outputs, o)
	}
	return out, nil
}

func digest(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}

func validDigest(s string) bool {
	decoded, err := hex.DecodeString(s)
	return err == nil && len(decoded) == sha256.Size
}
