package mcp

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
)

// A tool's title and hints are what tools/list sends: the title both as
// the tool's own `title` and in its annotations, and every hint set as an
// explicit boolean — false included, which the directories of MCP servers
// require — while a hint left nil is absent.
func TestAddTool_TitleAndHintsReachToolsList(t *testing.T) {
	s := NewServer("t", "1", nil)
	noop := func(context.Context, mcp.CallToolRequest) (*mcp.CallToolResult, error) { return nil, nil }
	s.AddTool("list_notes", "List notes.", json.RawMessage(`{"type":"object"}`), noop,
		WithTitle("List notes"),
		WithHints(ToolHints{ReadOnly: Hint(true), Destructive: Hint(false), OpenWorld: Hint(false)}))
	s.AddTool("ping", "Ping.", json.RawMessage(`{"type":"object"}`), noop)

	b, err := json.Marshal(s.Inner().GetTool("list_notes").Tool)
	if err != nil {
		t.Fatal(err)
	}
	got := string(b)
	for _, want := range []string{`"title":"List notes"`, `"readOnlyHint":true`, `"destructiveHint":false`, `"openWorldHint":false`} {
		if !strings.Contains(got, want) {
			t.Errorf("tool JSON lacks %s: %s", want, got)
		}
	}
	if strings.Contains(got, "idempotentHint") {
		t.Errorf("an unset hint is sent: %s", got)
	}
	b, _ = json.Marshal(s.Inner().GetTool("ping").Tool)
	if strings.Contains(string(b), "Hint") || strings.Contains(string(b), `"title"`) {
		t.Errorf("a tool without options carries a title or hints: %s", b)
	}
}
