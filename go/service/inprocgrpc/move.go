package inprocgrpc

import (
	"fmt"
	"reflect"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/runtime/protoimpl"
)

// moveProto lands src in dst by MOVING it rather than copying it: dst is
// reset and then takes src's top-level fields as they are, so every nested
// message, repeated field, map and bytes value of src is now ALSO dst's — one
// set of values with two owners, not two copies. Nothing is allocated, where
// a deep copy allocates every nested message of the tree (a list of 100 rows
// is 100 rows, plus each row's own nested messages).
//
// It is for a src nobody touches again: a unary handler's response, which
// the handler gave up by returning it (the contract in the package doc), and
// a stream message the bridge cloned when it was sent ([cloneMsg]), which is
// the bridge's own until it is received. Where the sender may still use the
// value — a request, a message a handler Sends — use [copyProto].
//
// The move covers the messages protoc-gen-go generates with the open struct
// API: their state is the exported fields plus the unknown fields, which
// move too. A type with any other state — extensions, the opaque or hybrid
// API's hidden fields and presence bits, a dynamicpb message, a hand-written
// proto.Message — is deep-copied instead ([movePlanOf] decides once per
// type), and so is a src of another Go type for the same message (a dynamicpb
// reply, say). Messages of different types are an error.
func moveProto(dst, src any) error {
	dm, ok := dst.(proto.Message)
	if !ok {
		return fmt.Errorf("inprocgrpc: destination %T is not a proto.Message", dst)
	}
	sm, ok := src.(proto.Message)
	if !ok {
		return fmt.Errorf("inprocgrpc: source %T is not a proto.Message", src)
	}
	dv, sv := reflect.ValueOf(dm), reflect.ValueOf(sm)
	plan := movePlanOf(dv.Type())
	if dv.Type() != sv.Type() {
		// Two Go types of one message (a dynamicpb reply for a generated
		// response, say): a deep copy lands it, as it always did. Two
		// different messages do not land in each other at all.
		if dm.ProtoReflect().Descriptor().FullName() != sm.ProtoReflect().Descriptor().FullName() {
			return fmt.Errorf("inprocgrpc: cannot land a %T in a %T", src, dst)
		}
		plan = nil
	}
	if plan == nil {
		proto.Reset(dm)
		proto.Merge(dm, sm)
		return nil
	}
	if dv.IsNil() {
		return fmt.Errorf("inprocgrpc: destination %T is nil", dst)
	}
	proto.Reset(dm)
	if sv.IsNil() {
		return nil // a nil message is the empty message, as proto.Merge reads it
	}
	de, se := dv.Elem(), sv.Elem()
	for _, i := range plan.fields {
		de.Field(i).Set(se.Field(i))
	}
	if u := sm.ProtoReflect().GetUnknown(); len(u) > 0 {
		dm.ProtoReflect().SetUnknown(u)
	}
	return nil
}

// movePlan is how [moveProto] moves one message type: the indices of its
// exported fields.
type movePlan struct {
	fields []int
}

// movePlans caches [movePlanOf]'s verdict per pointer type: a *movePlan, or
// a nil *movePlan for a type that is deep-copied.
var movePlans sync.Map

// movePlanOf is the plan for messages of pointer type t, or nil when the type
// must be deep-copied: it is not a pointer to a struct, or the struct holds
// state beyond its exported fields and the three internal fields every
// generated open-struct message has (state, sizeCache, unknownFields).
// Anything else — extensionFields, an opaque or hybrid message's XXX_ fields
// and hidden fields, an unknown internal field a newer protoc-gen-go adds —
// is state a field-by-field move would drop or alias, so it is refused here
// rather than handled.
func movePlanOf(t reflect.Type) *movePlan {
	if v, ok := movePlans.Load(t); ok {
		return v.(*movePlan)
	}
	plan := buildMovePlan(t)
	movePlans.Store(t, plan)
	return plan
}

var (
	messageStateType = reflect.TypeFor[protoimpl.MessageState]()
	sizeCacheType    = reflect.TypeFor[protoimpl.SizeCache]()
	unknownType      = reflect.TypeFor[protoimpl.UnknownFields]()
)

func buildMovePlan(t reflect.Type) *movePlan {
	if t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Struct {
		return nil
	}
	st := t.Elem()
	plan := &movePlan{}
	hasState := false
	for i := 0; i < st.NumField(); i++ {
		f := st.Field(i)
		switch {
		case f.Name == "state" && f.Type == messageStateType:
			hasState = true
		case f.Name == "sizeCache" && f.Type == sizeCacheType:
		case f.Name == "unknownFields" && f.Type == unknownType:
		case f.IsExported() && !strings.HasPrefix(f.Name, "XXX_"):
			plan.fields = append(plan.fields, i)
		default:
			return nil
		}
	}
	if !hasState {
		return nil // not a generated message
	}
	return plan
}
