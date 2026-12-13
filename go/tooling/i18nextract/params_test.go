package i18nextract

import (
	"reflect"
	"testing"
)

// What a call passes is held to what its msgid reads.
func TestHarvest_ParamsMatchTheMsgid(t *testing.T) {
	src := `package h

import (
	"context"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"google.golang.org/grpc/codes"
)

const msgQuota = "You have {count} files left."

func f(ctx context.Context, n int, extra map[string]string) {
	_ = grpcerr.User(ctx, codes.FailedPrecondition, "OK", msgQuota, grpcerr.WithArgs(map[string]any{"count": n}))
	_ = grpcerr.User(ctx, codes.FailedPrecondition, "MISSING", "Period {period} is locked.", grpcerr.WithField("period"))
	_ = grpcerr.User(ctx, codes.FailedPrecondition, "EXTRA", "Done.", grpcerr.WithParams(map[string]string{"who": "x"}))
	_ = grpcerr.User(ctx, codes.FailedPrecondition, "UNKNOWN", "Hi {name}.", grpcerr.WithParams(extra))
	_ = i18n.T(ctx, "Hello {name}", map[string]string{"nmae": "x"})
	_ = i18n.TArgs(ctx, ".input {$n :number} {{{$n} rows}}", map[string]any{"n": n})
	_ = i18n.T(ctx, "Plain", nil)
}
`
	res := Harvest([]File{{Path: "domains/d/h.go", Contents: []byte(src)}})
	want := []string{
		`domains/d/h.go:15: "Period {period} is locked." reads {period}, which this call does not pass`,
		`domains/d/h.go:16: this call passes {who}, which "Done." does not read`,
		`domains/d/h.go:18: "Hello {name}" reads {name}, which this call does not pass`,
		`domains/d/h.go:18: this call passes {nmae}, which "Hello {name}" does not read`,
	}
	if !reflect.DeepEqual(res.Warnings, want) {
		t.Errorf("warnings:\n%q\nwant\n%q", res.Warnings, want)
	}
}
