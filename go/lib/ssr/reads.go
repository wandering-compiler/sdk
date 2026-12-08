package ssr

import (
	"context"
	"sort"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Entity is an entity type: the proto package (the `group` of a
// `w17.invalidate` event) and the message name.
type Entity struct {
	Group, Message string
}

func (e Entity) String() string { return e.Group + "/" + e.Message }

// Reads records the entity types one render's API calls read. The gateway's
// backend interceptor ([UnaryClientInterceptor]) notes them; the page is
// then dropped by a `w17.invalidate` of any of them ([Stamps]).
type Reads struct {
	mu  sync.Mutex
	set map[Entity]struct{}
}

// NewReads returns an empty record.
func NewReads() *Reads { return &Reads{set: map[Entity]struct{}{}} }

// Note records entity types. A nil *Reads records nothing.
func (r *Reads) Note(es ...Entity) {
	if r == nil {
		return
	}
	r.mu.Lock()
	for _, e := range es {
		r.set[e] = struct{}{}
	}
	r.mu.Unlock()
}

// Entities returns what was recorded, sorted.
func (r *Reads) Entities() []Entity {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	out := make([]Entity, 0, len(r.set))
	for e := range r.set {
		out = append(out, e)
	}
	r.mu.Unlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Group != out[j].Group {
			return out[i].Group < out[j].Group
		}
		return out[i].Message < out[j].Message
	})
	return out
}

type readsKey struct{}

// WithReads returns ctx carrying r: the context of a render's API call.
func WithReads(ctx context.Context, r *Reads) context.Context {
	return context.WithValue(ctx, readsKey{}, r)
}

// ReadsFrom returns the record of the render ctx belongs to, nil outside a
// render.
func ReadsFrom(ctx context.Context) *Reads {
	r, _ := ctx.Value(readsKey{}).(*Reads)
	return r
}

// InRender reports whether ctx is a render's API call.
func InRender(ctx context.Context) bool { return ReadsFrom(ctx) != nil }

// UnaryClientInterceptor notes, for a call made inside a render, the entity
// types its method returns ([EntitiesOf], resolved from the global proto
// registry and cached per method). Outside a render it only calls through.
// The gateway mounts it on its backend connection when SSR is on.
func UnaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if r := ReadsFrom(ctx); r != nil {
			r.Note(entitiesOfMethod(method)...)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

var methodEntities sync.Map // full method → []Entity

// entitiesOfMethod resolves `/pkg.Service/Method` in the global registry.
func entitiesOfMethod(full string) []Entity {
	if v, ok := methodEntities.Load(full); ok {
		return v.([]Entity)
	}
	name := strings.Replace(strings.TrimPrefix(full, "/"), "/", ".", 1)
	var out []Entity
	if d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name)); err == nil {
		if md, ok := d.(protoreflect.MethodDescriptor); ok {
			out = EntitiesOf(md)
		}
	}
	methodEntities.Store(full, out)
	return out
}

// EntitiesOf returns the entity types a method's response carries — the
// same inference as the generated client's cache tags: the names
// `(w17.returns_entities)` declares (resolved in the response's message
// graph, else in the method's package), or else every message reachable from
// the response that has a `(w17.entity_id)` field, descending through
// singular wrapper messages and stopping at the first entity on a path.
func EntitiesOf(md protoreflect.MethodDescriptor) []Entity {
	seen := map[Entity]bool{}
	var out []Entity
	add := func(e Entity) {
		if !seen[e] {
			seen[e] = true
			out = append(out, e)
		}
	}
	graph := entityGraph(md.Output())
	if declared, _ := proto.GetExtension(md.Options(), w17pb.E_ReturnsEntities).([]string); len(declared) > 0 {
		pkg := string(md.ParentFile().Package())
		for _, n := range declared {
			e := Entity{Group: pkg, Message: n}
			for _, g := range graph {
				if g.Message == n {
					e = g
					break
				}
			}
			add(e)
		}
		return out
	}
	for _, e := range graph {
		add(e)
	}
	return out
}

func entityOf(m protoreflect.MessageDescriptor) Entity {
	return Entity{Group: string(m.ParentFile().Package()), Message: string(m.Name())}
}

func hasEntityID(m protoreflect.MessageDescriptor) bool {
	fs := m.Fields()
	for i := 0; i < fs.Len(); i++ {
		if v, _ := proto.GetExtension(fs.Get(i).Options(), w17pb.E_EntityId).(bool); v {
			return true
		}
	}
	return false
}

// entityGraph is inferEntityRefs: the entities reachable from root.
func entityGraph(root protoreflect.MessageDescriptor) []Entity {
	var out []Entity
	var walk func(m protoreflect.MessageDescriptor, depth int, top bool)
	walk = func(m protoreflect.MessageDescriptor, depth int, top bool) {
		if depth > 4 {
			return
		}
		if top && hasEntityID(m) {
			out = append(out, entityOf(m))
			return
		}
		fs := m.Fields()
		for i := 0; i < fs.Len(); i++ {
			f := fs.Get(i)
			if f.Kind() != protoreflect.MessageKind || f.IsMap() {
				continue
			}
			child := f.Message()
			if hasEntityID(child) {
				out = append(out, entityOf(child))
				continue
			}
			if !f.IsList() {
				walk(child, depth+1, false)
			}
		}
	}
	walk(root, 0, true)
	return out
}
