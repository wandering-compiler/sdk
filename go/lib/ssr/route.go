package ssr

import (
	"fmt"
	"strings"
)

// Routes decides which paths are rendered: included and not excluded.
// Globs are paths whose segments may be `*` (exactly one segment) or `**`
// (any number of segments, none included): `/blog/**` matches `/blog`,
// `/blog/a` and `/blog/a/b`; `/p/*` matches `/p/x` only.
//
// A glob is matched against the path's DECODED segments ([CanonicalPath]),
// as the app's router matches them. Exclude matches without regard to
// case (React Router and Vue Router match case-insensitively by default, so
// `/Account` renders the `/account` route); include matches exactly.
type Routes struct {
	include, exclude [][]string
}

// NewRoutes compiles the globs; one that does not start with `/`, or
// holds a segment mixing `*` with other characters, is refused.
func NewRoutes(include, exclude []string) (*Routes, error) {
	r := &Routes{}
	for _, g := range include {
		s, err := compileGlob(g)
		if err != nil {
			return nil, fmt.Errorf("routes.include: %w", err)
		}
		r.include = append(r.include, s)
	}
	for _, g := range exclude {
		s, err := compileGlob(g)
		if err != nil {
			return nil, fmt.Errorf("routes.exclude: %w", err)
		}
		r.exclude = append(r.exclude, s)
	}
	return r, nil
}

func compileGlob(g string) ([]string, error) {
	if !strings.HasPrefix(g, "/") {
		return nil, fmt.Errorf("%q does not start with /", g)
	}
	segs, ok := decodedSegments(g)
	if !ok {
		return nil, fmt.Errorf("%q is not a path", g)
	}
	for _, s := range segs {
		if strings.Contains(s, "*") && s != "*" && s != "**" {
			return nil, fmt.Errorf("%q: a segment is `*`, `**` or a literal, not %q", g, s)
		}
	}
	return segs, nil
}

// Decide reports whether p (an escaped path) is rendered, and whether it is
// excluded (which gets the shell with noindex). An excluded path is never
// rendered; a path [CanonicalPath] refuses is neither.
func (r *Routes) Decide(p string) (render, excluded bool) {
	segs, ok := decodedSegments(p)
	if !ok {
		return false, false
	}
	for _, g := range r.exclude {
		if matchSegs(g, segs, strings.EqualFold) {
			return false, true
		}
	}
	for _, g := range r.include {
		if matchSegs(g, segs, func(a, b string) bool { return a == b }) {
			return true, false
		}
	}
	return false, false
}

func matchSegs(g, p []string, eq func(a, b string) bool) bool {
	if len(g) == 0 {
		return len(p) == 0
	}
	switch g[0] {
	case "**":
		for i := 0; i <= len(p); i++ {
			if matchSegs(g[1:], p[i:], eq) {
				return true
			}
		}
		return false
	case "*":
		return len(p) > 0 && matchSegs(g[1:], p[1:], eq)
	}
	return len(p) > 0 && eq(g[0], p[0]) && matchSegs(g[1:], p[1:], eq)
}
