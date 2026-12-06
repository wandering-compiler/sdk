package wire

import (
	"fmt"
	"net/http"
	"strconv"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// FillResponse sets a response message's header and status fields from the
// HTTP response: a top-level field marked `EGRESS_IN_HEADER` takes the
// header of its name (a repeated string field every value, a scalar the
// first, parsed for its kind), one marked `EGRESS_IN_STATUS` the status.
// A header the response does not carry leaves its field unset.
func FillResponse(m proto.Message, header http.Header, status int) error {
	msg := m.ProtoReflect()
	for _, fp := range planFor(msg.Descriptor()).fields {
		fd := fp.fd
		switch fp.in {
		case w17pb.EgressIn_EGRESS_IN_STATUS:
			v, err := scalarValue(fd, strconv.Itoa(status))
			if err != nil {
				return fmt.Errorf("status field %s: %w", fd.FullName(), err)
			}
			msg.Set(fd, v)
		case w17pb.EgressIn_EGRESS_IN_HEADER:
			vals := header.Values(fp.name)
			if len(vals) == 0 {
				continue
			}
			if fd.IsList() {
				list := msg.Mutable(fd).List()
				for _, s := range vals {
					v, err := scalarValue(fd, s)
					if err != nil {
						return fmt.Errorf("header %q into %s: %w", fp.name, fd.FullName(), err)
					}
					list.Append(v)
				}
				continue
			}
			v, err := scalarValue(fd, vals[0])
			if err != nil {
				return fmt.Errorf("header %q into %s: %w", fp.name, fd.FullName(), err)
			}
			msg.Set(fd, v)
		}
	}
	return nil
}

// scalarValue parses a header's or status's text as fd's kind.
func scalarValue(fd protoreflect.FieldDescriptor, s string) (protoreflect.Value, error) {
	switch fd.Kind() {
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(s), nil
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes([]byte(s)), nil
	case protoreflect.BoolKind:
		b, err := strconv.ParseBool(s)
		return protoreflect.ValueOfBool(b), err
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		n, err := strconv.ParseInt(s, 10, 32)
		return protoreflect.ValueOfInt32(int32(n)), err
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		n, err := strconv.ParseInt(s, 10, 64)
		return protoreflect.ValueOfInt64(n), err
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		n, err := strconv.ParseUint(s, 10, 32)
		return protoreflect.ValueOfUint32(uint32(n)), err
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		n, err := strconv.ParseUint(s, 10, 64)
		return protoreflect.ValueOfUint64(n), err
	case protoreflect.FloatKind:
		f, err := strconv.ParseFloat(s, 32)
		return protoreflect.ValueOfFloat32(float32(f)), err
	case protoreflect.DoubleKind:
		f, err := strconv.ParseFloat(s, 64)
		return protoreflect.ValueOfFloat64(f), err
	}
	return protoreflect.Value{}, fmt.Errorf("a %s field cannot hold a header or a status", fd.Kind())
}

// Accepted reports a status the operation answers success with: any 2xx,
// and the call's `accept_status`.
func Accepted(call *w17pb.EgressCall, status int) bool {
	if status/100 == 2 {
		return true
	}
	for _, s := range call.GetAcceptStatus() {
		if int(s) == status {
			return true
		}
	}
	return false
}
