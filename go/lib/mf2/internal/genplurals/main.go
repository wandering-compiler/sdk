// genplurals compiles CLDR's plural rules (cldr/plurals.json,
// cldr/ordinals.json — the pinned CLDR release) into plurals.gen.json:
// per locale, the categories in order, each an OR of ANDs of relations
// [operand, mod, negated, [[lo, hi], …]]. The Go and TypeScript runtimes
// evaluate the same compiled rules; neither parses CLDR syntax.
//
//	go run ./lib/mf2/internal/genplurals
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type relation struct {
	Operand string     `json:"o"`
	Mod     int64      `json:"m,omitempty"`
	Negated bool       `json:"x,omitempty"`
	Ranges  [][2]int64 `json:"r"`
}

type rule struct {
	Category  string       `json:"c"`
	Condition [][]relation `json:"w"`
}

type out struct {
	CLDR     string            `json:"cldr"`
	Cardinal map[string][]rule `json:"cardinal"`
	Ordinal  map[string][]rule `json:"ordinal"`
}

func main() {
	dir := filepath.Join("lib", "mf2")
	if len(os.Args) > 1 {
		dir = os.Args[1]
	}
	o := out{Cardinal: map[string][]rule{}, Ordinal: map[string][]rule{}}
	for _, k := range []struct {
		file, key string
		dst       map[string][]rule
	}{
		{"plurals.json", "plurals-type-cardinal", o.Cardinal},
		{"ordinals.json", "plurals-type-ordinal", o.Ordinal},
	} {
		raw, err := os.ReadFile(filepath.Join(dir, "cldr", k.file))
		must(err)
		var doc map[string]map[string]json.RawMessage
		must(json.Unmarshal(raw, &doc))
		sup := doc["supplemental"]
		var ver struct {
			V string `json:"_cldrVersion"`
		}
		must(json.Unmarshal(sup["version"], &ver))
		o.CLDR = ver.V
		var locales map[string]map[string]string
		must(json.Unmarshal(sup[k.key], &locales))
		for loc, rules := range locales {
			var rs []rule
			for _, cat := range []string{"zero", "one", "two", "few", "many"} {
				src, ok := rules["pluralRule-count-"+cat]
				if !ok {
					continue
				}
				cond := src
				if i := strings.IndexByte(cond, '@'); i >= 0 {
					cond = cond[:i]
				}
				cond = strings.TrimSpace(cond)
				if cond == "" {
					continue
				}
				rs = append(rs, rule{Category: cat, Condition: parse(cond)})
			}
			k.dst[loc] = rs
		}
	}
	b, err := json.Marshal(o)
	must(err)
	must(os.WriteFile(filepath.Join(dir, "plurals.gen.json"), append(b, '\n'), 0o644))
	fmt.Printf("plurals.gen.json: CLDR %s, %d cardinal / %d ordinal locales\n", o.CLDR, len(o.Cardinal), len(o.Ordinal))
	_ = sort.Strings
}

func parse(cond string) [][]relation {
	var ors [][]relation
	for _, and := range strings.Split(cond, " or ") {
		var rels []relation
		for _, rel := range strings.Split(and, " and ") {
			rels = append(rels, parseRelation(strings.TrimSpace(rel)))
		}
		ors = append(ors, rels)
	}
	return ors
}

func parseRelation(s string) relation {
	var r relation
	var op, rest string
	if i := strings.Index(s, "!="); i >= 0 {
		op, rest, r.Negated = strings.TrimSpace(s[:i]), strings.TrimSpace(s[i+2:]), true
	} else if i := strings.Index(s, "="); i >= 0 {
		op, rest = strings.TrimSpace(s[:i]), strings.TrimSpace(s[i+1:])
	} else {
		panic("relation: " + s)
	}
	if i := strings.Index(op, "%"); i >= 0 {
		m, err := strconv.ParseInt(strings.TrimSpace(op[i+1:]), 10, 64)
		must(err)
		r.Mod = m
		op = strings.TrimSpace(op[:i])
	}
	r.Operand = op
	for _, item := range strings.Split(rest, ",") {
		item = strings.TrimSpace(item)
		lo, hi := item, item
		if i := strings.Index(item, ".."); i >= 0 {
			lo, hi = item[:i], item[i+2:]
		}
		a, err := strconv.ParseInt(strings.TrimSpace(lo), 10, 64)
		must(err)
		b, err := strconv.ParseInt(strings.TrimSpace(hi), 10, 64)
		must(err)
		r.Ranges = append(r.Ranges, [2]int64{a, b})
	}
	return r
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
