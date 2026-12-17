package subscriber

import (
	"fmt"
	"sort"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Sources selects the calls a consumer reads by the node that recorded
// them (SystemEvent.origin) and the calls they were made under
// (SystemEvent.chain). It is written as a comma-separated list of
// selectors, each either
//
//   - an origin — `rest`, `mcp`, `storage`: every call that node served,
//     whatever it was made under; or
//   - a chain — origins joined by `+`, the edge first: `rest+storage` is
//     the REST calls and the storage calls a REST call made (directly or
//     through business); `rest+business+storage` adds the business calls
//     between them.
//
// A call is selected when one selector selects it. Metrics snapshots are
// never calls and never selected. The zero Sources selects nothing:
// [Sources.IsZero] tells a consumer to keep its own default.
//
// Each node passes the chain on in the metadata of the calls it makes, so a
// selector reads one event: no call is joined to another across batches.
type Sources struct {
	sel  []selector
	text string
}

type selector struct {
	// root is a chain's first origin; "" for a bare origin.
	root string
	// origins are the origins selected: the bare origin, or every origin
	// of the chain.
	origins map[string]bool
}

// ParseSources reads a Sources list. Every origin is 1 to 32 of
// [a-z0-9_-]; a selector names an origin once; empty entries are refused.
// An empty (or blank) list is the zero Sources.
func ParseSources(list string) (Sources, error) {
	list = strings.TrimSpace(list)
	if list == "" {
		return Sources{}, nil
	}
	var s Sources
	var canon []string
	for _, entry := range strings.Split(list, ",") {
		entry = strings.TrimSpace(entry)
		parts := strings.Split(entry, "+")
		sel := selector{origins: map[string]bool{}}
		for i, p := range parts {
			p = strings.TrimSpace(p)
			if !validOrigin(p) {
				return Sources{}, fmt.Errorf("subscriber: sources %q: %q is not an origin (1–32 of a–z 0–9 _ -, e.g. rest, mcp, storage; a chain joins them with +, the edge first)", list, p)
			}
			if sel.origins[p] {
				return Sources{}, fmt.Errorf("subscriber: sources %q: %q names %s twice", list, entry, p)
			}
			sel.origins[p] = true
			parts[i] = p
		}
		if len(parts) > 1 {
			sel.root = parts[0]
		}
		s.sel = append(s.sel, sel)
		canon = append(canon, strings.Join(parts, "+"))
	}
	s.text = strings.Join(canon, ",")
	return s, nil
}

// MustParseSources is ParseSources that panics: for a literal.
func MustParseSources(list string) Sources {
	s, err := ParseSources(list)
	if err != nil {
		panic(err)
	}
	return s
}

// IsZero reports whether s selects nothing (an empty list).
func (s Sources) IsZero() bool { return len(s.sel) == 0 }

// String is the list s was parsed from, normalised (no spaces).
func (s Sources) String() string { return s.text }

// Origins are every origin s names, sorted.
func (s Sources) Origins() []string {
	seen := map[string]bool{}
	for _, sel := range s.sel {
		for o := range sel.origins {
			seen[o] = true
		}
	}
	out := make([]string, 0, len(seen))
	for o := range seen {
		out = append(out, o)
	}
	sort.Strings(out)
	return out
}

// Selects reports whether the call ev records is selected.
func (s Sources) Selects(ev *syseventspb.SystemEvent) bool {
	if ev == nil || ev.GetKind() == syseventspb.Kind_KIND_METRICS {
		return false
	}
	origin := ev.GetOrigin()
	root := Root(ev)
	for _, sel := range s.sel {
		if !sel.origins[origin] {
			continue
		}
		if sel.root == "" || sel.root == root {
			return true
		}
	}
	return false
}

// bodySelectors are the calls s selects, as the recorders select an inner
// call's bodies: by its origin and the root of its chain.
func (s Sources) bodySelectors() []sysevents.BodySelector {
	var out []sysevents.BodySelector
	for _, sel := range s.sel {
		for o := range sel.origins {
			out = append(out, sysevents.BodySelector{Origin: o, Root: sel.root})
		}
	}
	return out
}

// Root is the origin a call's chain starts at: the edge the request
// entered by (its chain's first origin), or its own origin when it was
// made under nothing.
func Root(ev *syseventspb.SystemEvent) string {
	if c := ev.GetChain(); len(c) > 0 {
		return c[0]
	}
	return ev.GetOrigin()
}

func validOrigin(o string) bool {
	if o == "" || len(o) > 32 {
		return false
	}
	for i := 0; i < len(o); i++ {
		c := o[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}
