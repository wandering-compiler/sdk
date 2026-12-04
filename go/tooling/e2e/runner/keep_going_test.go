package runner

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// failingCaller answers every call, except the refs in fail, which it refuses.
type failingCaller struct {
	fail  map[string]bool
	calls []string
}

func (f *failingCaller) Call(_ context.Context, ep Endpoint, _ map[string]any, _ string, _ map[string]string, _ string, _ []FilePart) (map[string]any, error) {
	f.calls = append(f.calls, ep.Ref)
	if f.fail[ep.Ref] {
		return nil, errors.New("refused")
	}
	return map[string]any{}, nil
}

func kgStep(ref, test string) Step {
	return Step{Endpoint: Endpoint{Ref: ref, Transport: "rest"}, Label: ref, Test: test}
}

// Three tests: the first fails in its pre: step, so its own call and its
// post: step are skipped; the second and third run. Every failure comes back.
func TestKeepGoing_SkipsTheFailedTestAndRunsTheRest(t *testing.T) {
	fc := &failingCaller{fail: map[string]bool{"a.pre": true, "c.own": true}}
	steps := []Step{
		kgStep("a.pre", "tests/rest/0010_a.yaml"),
		kgStep("a.own", "tests/rest/0010_a.yaml"),
		kgStep("a.post", "tests/rest/0010_a.yaml"),
		kgStep("b.own", "tests/rest/0020_b.yaml"),
		kgStep("c.own", "tests/rest/0030_c.yaml"),
		kgStep("c.post", "tests/rest/0030_c.yaml"),
		kgStep("d.own", "tests/rest/0040_d.yaml"),
	}
	err := RunScenario(context.Background(), steps, map[string]Caller{"rest": fc}, WithKeepGoing(0))
	var f *KeepGoingError
	if !errors.As(err, &f) {
		t.Fatalf("err = %v, want *KeepGoingError", err)
	}
	if len(f.Errs) != 2 || f.Skipped != 3 || f.Stopped {
		t.Errorf("failures = %d, skipped = %d, stopped = %v; want 2, 3, false", len(f.Errs), f.Skipped, f.Stopped)
	}
	if got := strings.Join(fc.calls, " "); got != "a.pre b.own c.own d.own" {
		t.Errorf("called %q, want the failed tests' remaining steps skipped and the rest run", got)
	}
	for _, want := range []string{"step 1 a.pre (in tests/rest/0010_a.yaml)", "step 5 c.own (in tests/rest/0030_c.yaml)", "2 step(s) failed, 3 skipped"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q:\n%v", want, err)
		}
	}
}

// Without the option the run is the dependency chain it always was.
func TestKeepGoing_OffStopsAtTheFirstFailure(t *testing.T) {
	fc := &failingCaller{fail: map[string]bool{"a.own": true}}
	err := RunScenario(context.Background(), []Step{kgStep("a.own", "t1"), kgStep("b.own", "t2")}, map[string]Caller{"rest": fc})
	var f *KeepGoingError
	if err == nil || errors.As(err, &f) {
		t.Fatalf("err = %v, want the first failure alone", err)
	}
	if len(fc.calls) != 1 {
		t.Errorf("called %v after the failure", fc.calls)
	}
}

// The limit stops the run, and says it left steps unrun.
func TestKeepGoing_MaxFailuresStopsTheRun(t *testing.T) {
	fc := &failingCaller{fail: map[string]bool{"a": true, "b": true, "c": true}}
	steps := []Step{kgStep("a", "t1"), kgStep("b", "t2"), kgStep("c", "t3")}
	err := RunScenario(context.Background(), steps, map[string]Caller{"rest": fc}, WithKeepGoing(2))
	var f *KeepGoingError
	if !errors.As(err, &f) || len(f.Errs) != 2 || !f.Stopped {
		t.Fatalf("err = %v, want two failures and a stop", err)
	}
	if len(fc.calls) != 2 {
		t.Errorf("called %v past the limit", fc.calls)
	}
}

// A step with no Test (a runner generated before the field) is a test of its
// own: its failure skips nothing.
func TestKeepGoing_NoTestSkipsNothing(t *testing.T) {
	fc := &failingCaller{fail: map[string]bool{"a": true}}
	steps := []Step{kgStep("a", ""), kgStep("b", "")}
	err := RunScenario(context.Background(), steps, map[string]Caller{"rest": fc}, WithKeepGoing(0))
	var f *KeepGoingError
	if !errors.As(err, &f) || len(f.Errs) != 1 || f.Skipped != 0 || len(fc.calls) != 2 {
		t.Fatalf("err = %v, calls %v", err, fc.calls)
	}
}

// A repeated step that fails skips its remaining iterations.
func TestKeepGoing_RepeatedStepSkipsItsRemainingIterations(t *testing.T) {
	fc := &failingCaller{fail: map[string]bool{"r": true}}
	s := kgStep("r", "t1")
	s.Repeat = 3
	err := RunScenario(context.Background(), []Step{s, kgStep("n", "t2")}, map[string]Caller{"rest": fc}, WithKeepGoing(0))
	var f *KeepGoingError
	if !errors.As(err, &f) || len(f.Errs) != 1 || f.Skipped != 2 {
		t.Fatalf("err = %v", err)
	}
	if strings.Join(fc.calls, " ") != "r n" {
		t.Errorf("calls %v", fc.calls)
	}
}
