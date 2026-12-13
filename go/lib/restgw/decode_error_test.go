package restgw_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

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
