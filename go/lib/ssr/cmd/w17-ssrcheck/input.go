package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
)

// maxDoubleStars bounds the `**` segments of one glob: each one doubles the
// routes it expands to.
const maxDoubleStars = 4

// readRoutes reads a route list: a glob a line, `!` before an exclude
// glob, `#` a comment.
func readRoutes(path string) (include, exclude []string, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		switch {
		case line == "" || strings.HasPrefix(line, "#"):
		case strings.HasPrefix(line, "!"):
			exclude = append(exclude, strings.TrimSpace(line[1:]))
		default:
			include = append(include, line)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, nil, err
	}
	if len(include) == 0 {
		return nil, nil, fmt.Errorf("%s: no route to render", path)
	}
	return include, exclude, nil
}

// expandRoutes turns the include globs into the paths rendered: a `*`
// segment is sample, a `**` segment nothing and sample; a path an exclude
// glob matches is dropped. Paths come in the order of their globs, each
// once.
func expandRoutes(include, exclude []string, sample string) ([]string, error) {
	if sample == "" || sample == "." || sample == ".." || strings.ContainsAny(sample, "/*?#%\\") || url.PathEscape(sample) != sample {
		return nil, fmt.Errorf("-sample %q is not a plain path segment", sample)
	}
	routes, err := ssr.NewRoutes(include, exclude)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []string
	for _, g := range include {
		segs := strings.Split(strings.TrimPrefix(g, "/"), "/")
		if n := countSeg(segs, "**"); n > maxDoubleStars {
			return nil, fmt.Errorf("%q: more than %d `**` segments", g, maxDoubleStars)
		}
		paths := [][]string{{}}
		for _, s := range segs {
			var next [][]string
			for _, p := range paths {
				switch s {
				case "*":
					next = append(next, with(p, sample))
				case "**":
					next = append(next, with(p), with(p, sample))
				default:
					next = append(next, with(p, s))
				}
			}
			paths = next
		}
		for _, p := range paths {
			path := "/" + strings.Join(p, "/")
			if seen[path] {
				continue
			}
			seen[path] = true
			if render, _ := routes.Decide(path); render {
				out = append(out, path)
			}
		}
	}
	if len(out) == 0 {
		return nil, errors.New("every route is excluded: nothing to render")
	}
	return out, nil
}

func countSeg(segs []string, s string) int {
	n := 0
	for _, x := range segs {
		if x == s {
			n++
		}
	}
	return n
}

func with(p []string, segs ...string) []string {
	return append(append([]string(nil), p...), segs...)
}

// answer is one recorded API answer.
type answer struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    string            `json:"body"`
}

// answerKey is a call's key: its method and its path with the query.
func answerKey(method, rawURL string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	if method == "" {
		method = "GET"
	}
	return strings.ToUpper(method) + " " + u.RequestURI(), nil
}

func readAnswers(path string) (map[string]answer, error) {
	var f struct {
		Answers []answer `json:"answers"`
	}
	if err := readJSON(path, &f); err != nil {
		return nil, err
	}
	out := make(map[string]answer, len(f.Answers))
	for i, a := range f.Answers {
		k, err := answerKey(a.Method, a.URL)
		if err != nil {
			return nil, fmt.Errorf("%s: answer %d: %w", path, i, err)
		}
		if a.Status == 0 {
			a.Status = 200
		}
		if a.Status < 100 || a.Status > 599 {
			return nil, fmt.Errorf("%s: answer %d (%s): status %d", path, i, k, a.Status)
		}
		out[k] = a
	}
	return out, nil
}

// page is one route's render.
type page struct {
	URL      string `json:"url"`
	HTML     string `json:"html"`
	Head     string `json:"head"`
	Status   int    `json:"status"`
	Location string `json:"location"`
	// Error is why the render failed ("" when it did not).
	Error string `json:"error"`
}

type reference struct {
	Engine string
	Pages  map[string]page
}

func readReference(path string) (*reference, error) {
	var f struct {
		Engine string `json:"engine"`
		Pages  []page `json:"pages"`
	}
	if err := readJSON(path, &f); err != nil {
		return nil, err
	}
	r := &reference{Engine: f.Engine, Pages: map[string]page{}}
	if r.Engine == "" {
		r.Engine = "the reference"
	}
	for _, p := range f.Pages {
		if _, dup := r.Pages[p.URL]; dup {
			return nil, fmt.Errorf("%s: %s twice", path, p.URL)
		}
		r.Pages[p.URL] = normalize(p)
	}
	return r, nil
}

// normalize reads a page as lib/ssr does: no status is 200, and a
// Location counts only on a redirect.
func normalize(p page) page {
	if p.Status == 0 {
		p.Status = 200
	}
	switch p.Status {
	case 301, 302, 303, 307, 308:
	default:
		p.Location = ""
	}
	return p
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// parseSize reads a byte count with an optional Ki, Mi or Gi suffix.
func parseSize(s string) (int64, error) {
	mult := int64(1)
	for suf, m := range map[string]int64{"Ki": 1 << 10, "Mi": 1 << 20, "Gi": 1 << 30} {
		if strings.HasSuffix(s, suf) {
			s, mult = strings.TrimSuffix(s, suf), m
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 || n > (1<<40)/mult {
		return 0, fmt.Errorf("%q is not a size (bytes, or a number with Ki, Mi or Gi)", s)
	}
	return n * mult, nil
}

// sampleNote says what a `*` and a `**` of the route list rendered as (""
// when no glob has one): the routes the check renders are not the globs.
func sampleNote(include []string, sample string) string {
	for _, g := range include {
		for _, s := range strings.Split(g, "/") {
			if s == "*" || s == "**" {
				return fmt.Sprintf("w17-ssrcheck: a route's `*` segment renders as the sample %q (-sample), a `**` segment as nothing and as %q", sample, sample)
			}
		}
	}
	return ""
}
