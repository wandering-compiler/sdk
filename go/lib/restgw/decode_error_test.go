package restgw_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

func TestWriteDecodeError_ALowerCamelKeyIsNamedToTheCaller(t *testing.T) {
	w := httptest.NewRecorder()
	err := fmt.Errorf("decode: %w", &protojsonx.JSONNameError{Key: "checkInDay", Want: "check_in_day"})
	restgw.WriteDecodeError(context.Background(), w, err)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", w.Code)
	}
	var env struct {
		Error struct {
			Code    string              `json:"code"`
			Details []restgw.FieldError `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if env.Error.Code != "INVALID_ARGUMENT" || len(env.Error.Details) != 1 {
		t.Fatalf("envelope %s", w.Body)
	}
	d := env.Error.Details[0]
	if d.Field != "checkInDay" || d.Code != restgw.CodeUseProtoName || d.Params["proto_name"] != "check_in_day" {
		t.Errorf("detail %+v, want field checkInDay, code %s, proto_name check_in_day", d, restgw.CodeUseProtoName)
	}
}

// The strict input's other refusals are answered the same way: one detail
// with the key, the code and the facts to act on.
func TestWriteDecodeError_AnInputErrorIsNamedToTheCaller(t *testing.T) {
	desc := (&descriptorpb.FileDescriptorProto{}).ProtoReflect().Descriptor()
	for _, tc := range []struct{ body, code, field string }{
		{`{"nope":1}`, restgw.CodeUnknownField, "nope"},
		{`{"name":"a","name":"b"}`, restgw.CodeDuplicateField, "name"},
	} {
		w := httptest.NewRecorder()
		restgw.WriteDecodeError(context.Background(), w, fmt.Errorf("invalid JSON: %w", protojsonx.CheckInput([]byte(tc.body), desc, nil)))
		var env struct {
			Error struct {
				Code    string              `json:"code"`
				Details []restgw.FieldError `json:"details"`
			} `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
			t.Fatal(err)
		}
		if w.Code != http.StatusBadRequest || env.Error.Code != "INVALID_ARGUMENT" || len(env.Error.Details) != 1 ||
			env.Error.Details[0].Code != tc.code || env.Error.Details[0].Field != tc.field {
			t.Errorf("%s: %d %s", tc.body, w.Code, w.Body)
		}
	}
}

func TestWriteDecodeError_AnyOtherFailureKeepsTheParserToTheOperator(t *testing.T) {
	w := httptest.NewRecorder()
	restgw.WriteDecodeError(context.Background(), w, errors.New("proto: syntax error (line 1:2): unexpected token"))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400", w.Code)
	}
	if b := w.Body.String(); json.Valid(w.Body.Bytes()) && (contains(b, "syntax error") || contains(b, "details")) {
		t.Errorf("the parser's words reached the client: %s", b)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}
