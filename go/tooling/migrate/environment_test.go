package migrate

import "testing"

func TestEnvironmentComment(t *testing.T) {
	got, err := CommentWithEnvironment("kept by ops\nw17:environment=prod", "staging")
	if err != nil || got != "kept by ops\nw17:environment=staging" {
		t.Fatalf("%q, %v", got, err)
	}
	if env := EnvironmentOfComment(got); env != "staging" {
		t.Fatalf("read back %q", env)
	}
	for _, bad := range []string{"", "a b", "x'y", "a\nb"} {
		if _, err := CommentWithEnvironment("", bad); err == nil {
			t.Errorf("%q recorded", bad)
		}
	}
	if env := EnvironmentOfComment("the environment is prod"); env != "" {
		t.Errorf("prose read as %q", env)
	}
}

func TestGroupEnvironment(t *testing.T) {
	for group, want := range map[string]string{
		"": "", "dev": "", "env": "", "environment/prod": "", "env/prod": "prod", "env/prod/extra": "prod",
	} {
		if got := GroupEnvironment(group); got != want {
			t.Errorf("%q: %q, want %q", group, got, want)
		}
	}
}

func TestDeployedEnvironment(t *testing.T) {
	for v, want := range map[string]string{"": "", "dev": "", "local": "", "prod": "prod", " staging ": "staging", "two words": ""} {
		if got := DeployedEnvironment(func(string) string { return v }); got != want {
			t.Errorf("%q: %q, want %q", v, got, want)
		}
	}
}
