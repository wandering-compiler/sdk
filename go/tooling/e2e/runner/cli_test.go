package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
)

// The CLI caller is driven against this test binary standing in for
// `docker compose run`: the helper below prints what the mode in
// CLI_HELPER_MODE says, and echoes the argv it got on stderr.
func TestCLIHelperProcess(t *testing.T) {
	if os.Getenv("GO_WANT_CLI_HELPER") != "1" {
		return
	}
	args := os.Args
	for i, a := range args {
		if a == "--" {
			args = args[i+1:]
			break
		}
	}
	fmt.Fprintf(os.Stderr, "argv: %s\n", strings.Join(args, " "))
	const trace = "0123456789abcdef0123456789abcdef"
	switch os.Getenv("CLI_HELPER_MODE") {
	case "count":
		fmt.Println(`{"total":"3"}`)
	case "token":
		fmt.Printf("{\"token\":%q}\n", os.Getenv("OPS_GATEWAY_TOKEN"))
	case "stdin":
		b, _ := io.ReadAll(os.Stdin)
		fmt.Printf("{\"read\":%q}\n", string(b))
	case "notfound":
		fmt.Fprintln(os.Stderr, "ops-gateway-cli: rpc error: code = NotFound desc = job 7 not found")
		os.Exit(1)
	case "usage":
		fmt.Fprintln(os.Stderr, "Usage: ops-gateway-cli job get <job_id> [flags]")
		os.Exit(2)
	case "scheduled":
		fmt.Fprintf(os.Stderr, "ops-gateway-cli: scheduled run of \"job count\" started (trace %s)\n", trace)
		fmt.Fprintln(os.Stderr, "ops-gateway-cli: organization org-a")
		fmt.Println(`{"total":"1"}`)
		fmt.Fprintln(os.Stderr, "ops-gateway-cli: organization org-b")
		fmt.Println(`{"total":"2"}`)
		fmt.Fprintf(os.Stderr, "ops-gateway-cli: scheduled run finished in 12ms (trace %s)\n", trace)
	case "scheduled-failed":
		fmt.Fprintf(os.Stderr, "ops-gateway-cli: scheduled run of \"job count\" started (trace %s)\n", trace)
		fmt.Fprintln(os.Stderr, "ops-gateway-cli: rpc error: code = Unavailable desc = storage down")
		fmt.Fprintf(os.Stderr, "ops-gateway-cli: scheduled run failed (exit 1) in 3ms (trace %s)\n", trace)
		os.Exit(1)
	case "scheduled-two-traces":
		fmt.Fprintf(os.Stderr, "ops-gateway-cli: scheduled run of \"job count\" started (trace %s)\n", trace)
		fmt.Fprintf(os.Stderr, "ops-gateway-cli: scheduled run finished in 1ms (trace %s)\n", strings.Repeat("f", 32))
	case "gc":
		fmt.Fprintf(os.Stderr, "gc: scheduled run of \"gc\" started (trace %s)\n", trace)
		fmt.Println(`{"deleted":2,"referenced":1,"refused":0,"failed":0,"pending_unknown":0,"connections":[]}`)
		fmt.Fprintf(os.Stderr, "gc: scheduled run finished in 5ms (trace %s)\n", trace)
	case "scheduled-unfinished":
		fmt.Fprintf(os.Stderr, "ops-gateway-cli: scheduled run of \"job count\" started (trace %s)\n", trace)
	}
	os.Exit(0)
}

func helperCLI(t *testing.T, mode string, scheduled bool) *CLICaller {
	t.Helper()
	t.Setenv("GO_WANT_CLI_HELPER", "1")
	t.Setenv("CLI_HELPER_MODE", mode)
	cfg, err := ParseCLIConfig(fmt.Sprintf(`{"exec":[%q,"-test.run=^TestCLIHelperProcess$","--"],"services":{"ops":"ops-gateway"}}`, os.Args[0]))
	if err != nil {
		t.Fatal(err)
	}
	c := cfg.Caller("ops", scheduled)
	if c == nil {
		t.Fatal("no caller for ops")
	}
	return c
}

var countEP = Endpoint{Ref: "jobs.JobQuery.CountJobs", Transport: "cli", Command: []string{"job", "count"}}

func TestCLICaller_RunsTheCommandAndDecodesItsOutput(t *testing.T) {
	c := helperCLI(t, "count", false)
	resp, err := c.Call(context.Background(), countEP, map[string]any{"args": []any{"--limit", 5}}, "", nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp["stdout"].(map[string]any)["total"]; got != "3" {
		t.Fatalf("stdout.total = %v, want 3", got)
	}
	if resp["exit_code"] != float64(0) {
		t.Fatalf("exit_code = %v", resp["exit_code"])
	}
	if want := "argv: ops-gateway cli job count --limit 5"; !strings.Contains(resp["stderr"].(string), want) {
		t.Fatalf("stderr %q does not hold %q", resp["stderr"], want)
	}
	if n := len(resp["outputs"].([]any)); n != 1 {
		t.Fatalf("outputs has %d documents", n)
	}
}

func TestCLICaller_TokenGoesInTheEnvironmentNotOnTheCommandLine(t *testing.T) {
	c := helperCLI(t, "token", false)
	resp, err := c.Call(context.Background(), countEP, nil, "s3cret", nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp["stdout"].(map[string]any)["token"]; got != "s3cret" {
		t.Fatalf("the CLI read token %v", got)
	}
	stderr := resp["stderr"].(string)
	if strings.Contains(stderr, "s3cret") || !strings.Contains(stderr, "argv: -e OPS_GATEWAY_TOKEN ops-gateway cli job count") {
		t.Fatalf("argv must name the variable and not carry its value: %q", stderr)
	}
}

// A step with input.org runs the command in that organization: `--org <org>`
// before the command, as an operator runs a command over organization-scoped
// models (the CLI reads no W17-Org header).
func TestCLICaller_OrgRunsTheCommandInOneOrganization(t *testing.T) {
	c := helperCLI(t, "count", false)
	resp, err := c.Call(context.Background(), countEP, map[string]any{"org": "acme", "args": []any{"--limit", 5}}, "", nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "argv: ops-gateway cli --org acme job count --limit 5"; !strings.Contains(resp["stderr"].(string), want) {
		t.Fatalf("stderr %q does not hold %q", resp["stderr"], want)
	}
	for _, bad := range []any{"", "  ", 7} {
		if _, err := c.Call(context.Background(), countEP, map[string]any{"org": bad}, "", nil, "", nil); err == nil || !strings.Contains(err.Error(), "input.org") {
			t.Errorf("org %#v: err = %v, want input.org refused", bad, err)
		}
	}
}

func TestCLICaller_Stdin(t *testing.T) {
	c := helperCLI(t, "stdin", false)
	resp, err := c.Call(context.Background(), countEP, map[string]any{"stdin": "hello"}, "", nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp["stdout"].(map[string]any)["read"]; got != "hello" {
		t.Fatalf("stdin read %v", got)
	}
}

func TestCLICaller_RefusalIsACallErrorWithTheStatus(t *testing.T) {
	c := helperCLI(t, "notfound", false)
	resp, err := c.Call(context.Background(), countEP, nil, "", nil, "", nil)
	var ce *CallError
	if !errors.As(err, &ce) || ce.Code != "NOT_FOUND" || ce.Status != 1 || ce.Message != "job 7 not found" {
		t.Fatalf("err = %#v", err)
	}
	if resp == nil || resp["exit_code"] != float64(1) {
		t.Fatalf("the response beside the refusal: %v", resp)
	}
	steps := []Step{{Endpoint: countEP, ExpectError: &ExpectError{Code: "NOT_FOUND"}}}
	if err := RunScenario(context.Background(), steps, map[string]Caller{"cli": c}); err != nil {
		t.Fatalf("expect_error NOT_FOUND: %v", err)
	}
	steps[0].ExpectError = nil
	steps[0].Expect = map[string]any{"stdout.total": "3"}
	if err := RunScenario(context.Background(), steps, map[string]Caller{"cli": c}); err == nil || !strings.Contains(err.Error(), "NOT_FOUND") {
		t.Fatalf("a non-zero exit with no exit_code expectation must fail the step, got %v", err)
	}
}

func TestCLICaller_UsageErrorAssertedByExitCode(t *testing.T) {
	c := helperCLI(t, "usage", false)
	steps := []Step{{Endpoint: countEP, Expect: map[string]any{
		"exit_code": 2,
		"stderr":    map[string]any{"matcher": "regex", "pattern": "Usage: ops-gateway-cli job get"},
	}}}
	if err := RunScenario(context.Background(), steps, map[string]Caller{"cli": c}); err != nil {
		t.Fatal(err)
	}
	steps[0].Expect["exit_code"] = 0
	if err := RunScenario(context.Background(), steps, map[string]Caller{"cli": c}); err == nil {
		t.Fatal("exit_code 0 passed on exit 2")
	}
}

func TestCLICaller_RefusesWhatACLIStepCannotCarry(t *testing.T) {
	c := helperCLI(t, "count", false)
	for name, call := range map[string]func() error{
		"headers": func() error {
			_, err := c.Call(context.Background(), countEP, nil, "", map[string]string{"x": "y"}, "", nil)
			return err
		},
		"credential": func() error {
			_, err := c.Call(context.Background(), countEP, nil, "", nil, "Bearer x", nil)
			return err
		},
		"files": func() error {
			_, err := c.Call(context.Background(), countEP, nil, "", nil, "", []FilePart{{Part: "f"}})
			return err
		},
		"unknown input": func() error {
			_, err := c.Call(context.Background(), countEP, map[string]any{"limit": 5}, "", nil, "", nil)
			return err
		},
		"args not a list": func() error {
			_, err := c.Call(context.Background(), countEP, map[string]any{"args": "x"}, "", nil, "", nil)
			return err
		},
		"no command": func() error {
			_, err := c.Call(context.Background(), Endpoint{Ref: "x", Transport: "cli"}, nil, "", nil, "", nil)
			return err
		},
	} {
		if err := call(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

var schedEP = Endpoint{Ref: "jobs.JobQuery.CountJobs", Transport: "schedule", Command: []string{"job", "count"},
	Schedule: &CLISchedule{Timeout: "24h0m0s", Args: []string{"--limit", "100"}}}

func TestCLICaller_ScheduledRunsAsTheJobAndReadsItsRecord(t *testing.T) {
	c := helperCLI(t, "scheduled", true)
	resp, err := c.Call(context.Background(), schedEP, nil, "", nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "argv: ops-gateway cli --each-organization --timeout 24h0m0s job count --limit 100"; !strings.Contains(resp["stderr"].(string), want) {
		t.Fatalf("stderr %q does not hold %q", resp["stderr"], want)
	}
	run := resp["run"].(map[string]any)
	if run["outcome"] != "finished" || run["trace_id"] != "0123456789abcdef0123456789abcdef" || run["command"] != "job count" {
		t.Fatalf("run = %v", run)
	}
	if orgs := run["organizations"].([]any); len(orgs) != 2 || orgs[0] != "org-a" {
		t.Fatalf("organizations = %v", orgs)
	}
	if _, one := resp["stdout"]; one {
		t.Fatal("stdout set for a run that printed two documents")
	}
	if outs := resp["outputs"].([]any); len(outs) != 2 {
		t.Fatalf("outputs = %v", outs)
	}

	once := schedEP
	once.Schedule = &CLISchedule{Once: true, Timeout: "1h0m0s"}
	resp, err = c.Call(context.Background(), once, nil, "", nil, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := "argv: ops-gateway cli --once --timeout 1h0m0s job count\n"; !strings.Contains(resp["stderr"].(string), want) {
		t.Fatalf("stderr %q does not hold %q", resp["stderr"], want)
	}
}

// The file GC is a binary root of its own: `<binary> gc --timeout <t>`, on
// the domain's storage service when the stack has one, else on its CLI
// service (a composed binary).
func TestCLICaller_FileGCRunsItsRootOnTheStorageService(t *testing.T) {
	t.Setenv("GO_WANT_CLI_HELPER", "1")
	t.Setenv("CLI_HELPER_MODE", "gc")
	gcEP := Endpoint{Ref: "w17.FileGC.Run", Transport: "schedule", Command: []string{"gc"}, Schedule: &CLISchedule{Root: "gc", Once: true, Timeout: "50m0s"}}
	for storage, want := range map[string]string{
		`,"storage":{"ops":"ops-storage"}`: "argv: ops-storage gc --timeout 50m0s\n",
		``:                                 "argv: ops-gateway gc --timeout 50m0s\n",
	} {
		cfg, err := ParseCLIConfig(fmt.Sprintf(`{"exec":[%q,"-test.run=^TestCLIHelperProcess$","--"],"services":{"ops":"ops-gateway"}%s}`, os.Args[0], storage))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := cfg.Caller("ops", true).Call(context.Background(), gcEP, nil, "", nil, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(resp["stderr"].(string), want) {
			t.Errorf("stderr %q does not hold %q", resp["stderr"], want)
		}
		if run := resp["run"].(map[string]any); run["outcome"] != "finished" || run["command"] != "gc" {
			t.Errorf("run = %v", run)
		}
		if got := resp["stdout"].(map[string]any)["deleted"]; got != float64(2) {
			t.Errorf("stdout.deleted = %v", got)
		}
	}
}

func TestCLICaller_ScheduledFailureKeepsTheRecord(t *testing.T) {
	c := helperCLI(t, "scheduled-failed", true)
	steps := []Step{{Endpoint: schedEP, Expect: map[string]any{
		"run": map[string]any{"outcome": "failed", "exit_code": 1},
	}}}
	if err := RunScenario(context.Background(), steps, map[string]Caller{"schedule": c}); err != nil {
		t.Fatal(err)
	}
	steps = []Step{{Endpoint: schedEP, ExpectError: &ExpectError{Code: "UNAVAILABLE"}}}
	if err := RunScenario(context.Background(), steps, map[string]Caller{"schedule": c}); err != nil {
		t.Fatal(err)
	}
}

func TestCLICaller_ScheduledRecordMustBeWhole(t *testing.T) {
	for mode, want := range map[string]string{
		"scheduled-two-traces": "one run is one trace",
		"scheduled-unfinished": "does not say how it ended",
		"count":                "does not say it started",
	} {
		c := helperCLI(t, mode, true)
		_, err := c.Call(context.Background(), schedEP, nil, "", nil, "", nil)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", mode, err, want)
		}
	}
}

func TestCLICaller_ScheduledTakesNoArgs(t *testing.T) {
	c := helperCLI(t, "scheduled", true)
	if _, err := c.Call(context.Background(), schedEP, map[string]any{"args": []any{"x"}}, "", nil, "", nil); err == nil {
		t.Fatal("a scheduled step ran with args")
	}
	if _, err := c.Call(context.Background(), schedEP, map[string]any{"org": "acme"}, "", nil, "", nil); err == nil {
		t.Fatal("a scheduled step ran with an org")
	}
	if _, err := c.Call(context.Background(), countEP, nil, "", nil, "", nil); err == nil {
		t.Fatal("a scheduled step ran a command with no schedule")
	}
}

func TestParseCLIConfig(t *testing.T) {
	if c, err := ParseCLIConfig(" "); c != nil || err != nil {
		t.Fatalf("empty: %v %v", c, err)
	}
	for _, bad := range []string{`{"exec":[]}`, `{"exec":["docker"],"extra":1}`, `not json`} {
		if _, err := ParseCLIConfig(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
	c, err := ParseCLIConfig(`{"exec":["docker","compose","run"],"services":{"ops":"ops-gateway"}}`)
	if err != nil {
		t.Fatal(err)
	}
	if c.Caller("billing", false) != nil {
		t.Fatal("a caller for a domain with no service")
	}
	if got := CLITokenEnv("my-shop"); got != "MY_SHOP_GATEWAY_TOKEN" {
		t.Fatalf("CLITokenEnv = %s", got)
	}
	var nilCfg *CLIConfig
	if nilCfg.Caller("ops", false) != nil {
		t.Fatal("a nil config gave a caller")
	}
}
