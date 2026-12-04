// Package goprojection reduces a project's hand-written Go to the facts the
// console derives from it, so the code itself never leaves the developer's
// machine.
//
// The console reads four things out of a project's hand-written Go: the
// sentences it raises (for the translation catalogs), its imports (the
// cross-domain tier rule, and the project map's edges), the generated gRPC
// clients it calls (the map), and which packages serve gRPC and on which
// listen-address variable (the infra render). A projection is a Go file at the
// same path that carries exactly those and nothing else:
//
//   - the package clause;
//   - every import, at the line it has in the source, so a refusal that names
//     `path:line` names the developer's own line;
//   - each `<import>.<Name>` selector whose Name ends in `Client`, or is
//     `NewServer`;
//   - each string literal ending in `_LISTEN_ADDR`;
//   - the sentences i18nextract finds, as a `//w17:msgid` const block.
//
// No function body, no type, no other literal, no comment. A reader that
// parses Go reads the same facts out of the projection as out of the source,
// which is what lets every console engine take it in place of the file.
package goprojection

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"strconv"
	"strings"

	"github.com/wandering-compiler/sdk/go/tooling/i18nextract"
)

// File is one Go file: its project-root-relative slash path and body.
type File = i18nextract.File

// Result is the projections and what the extraction warned about.
type Result struct {
	// Files are the projections, in the order of the input; a test and a
	// file whose package clause or imports do not parse have none. A file
	// whose body does not parse keeps its package and imports; a generated
	// file under the hand-written tree (the developer's own generator) is
	// projected like any other, without sentences (i18nextract leaves a
	// generator's sentences to the generator).
	Files []File
	// Warnings are i18nextract's: a sentence that is not a constant, as
	// `path:line: …`. The console cannot see the code to say so.
	Warnings []string
}

// Project returns the projection of every hand-written Go file among files.
func Project(files []File) Result {
	ex := i18nextract.Harvest(files)
	msgids := map[string][]string{} // path → its sentences
	for _, m := range ex.Messages {
		seen := map[string]bool{}
		for _, loc := range m.Locations {
			p := loc[:strings.LastIndexByte(loc, ':')]
			if !seen[p] {
				seen[p] = true
				msgids[p] = append(msgids[p], m.Msgid)
			}
		}
	}
	out := Result{Warnings: ex.Warnings}
	for _, f := range files {
		if !strings.HasSuffix(f.Path, ".go") || strings.HasSuffix(f.Path, "_test.go") {
			continue
		}
		body, ok := project(f, msgids[f.Path])
		if !ok {
			continue
		}
		out.Files = append(out.Files, File{Path: f.Path, Contents: body})
	}
	return out
}

func project(f File, msgids []string) ([]byte, bool) {
	fset := token.NewFileSet()
	af, err := parser.ParseFile(fset, f.Path, f.Contents, parser.ParseComments|parser.SkipObjectResolution)
	if err != nil {
		// A body that does not parse (mid-edit, or a file a build tag keeps
		// out) still has its package clause and imports, which is what the
		// cross-domain gate reads — and read from the source, imports-only.
		fset = token.NewFileSet()
		if af, err = parser.ParseFile(fset, f.Path, f.Contents, parser.ImportsOnly|parser.SkipObjectResolution); err != nil {
			return nil, false
		}
	}
	// The lines of the projection, by source line: the package clause and
	// each import where it stands in the source.
	lines := map[int][]string{}
	last := fset.Position(af.Name.Pos()).Line
	lines[last] = []string{"package " + af.Name.Name}
	local := map[string]bool{} // the name each import is used by
	for _, is := range af.Imports {
		line := fset.Position(is.Pos()).Line
		spec := is.Path.Value
		if is.Name != nil {
			spec = is.Name.Name + " " + spec
		}
		lines[line] = append(lines[line], "import "+spec)
		if line > last {
			last = line
		}
		p, err := strconv.Unquote(is.Path.Value)
		if err != nil {
			continue
		}
		name := p[strings.LastIndexByte(p, '/')+1:]
		if is.Name != nil {
			name = is.Name.Name
		}
		if name != "_" && name != "." && name != "" {
			local[name] = true
		}
	}

	selectors := map[string]bool{}
	listen := map[string]bool{}
	ast.Inspect(af, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.SelectorExpr:
			id, ok := x.X.(*ast.Ident)
			if ok && local[id.Name] && (strings.HasSuffix(x.Sel.Name, "Client") || x.Sel.Name == "NewServer") {
				selectors[id.Name+"."+x.Sel.Name] = true
			}
		case *ast.BasicLit:
			if x.Kind == token.STRING {
				if s, err := strconv.Unquote(x.Value); err == nil && strings.HasSuffix(s, "_LISTEN_ADDR") {
					listen[s] = true
				}
			}
		}
		return true
	})

	var b strings.Builder
	for i := 1; i <= last; i++ {
		b.WriteString(strings.Join(lines[i], "; "))
		b.WriteByte('\n')
	}
	for _, s := range sorted(selectors) {
		fmt.Fprintf(&b, "\nvar _ = %s\n", s)
	}
	for _, s := range sorted(listen) {
		fmt.Fprintf(&b, "\nvar _ = %s\n", strconv.Quote(s))
	}
	if len(msgids) > 0 {
		b.WriteString("\n//w17:msgid\nconst (\n")
		for _, m := range msgids {
			fmt.Fprintf(&b, "\t_ = %s\n", strconv.Quote(m))
		}
		b.WriteString(")\n")
	}
	return []byte(b.String()), true
}

func sorted(set map[string]bool) []string {
	out := make([]string, 0, len(set))
	for s := range set {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// Msgids is a projection with nothing in it but sentences: a Go file at path,
// in package pkg, holding msgids as a `//w17:msgid` const block. It carries
// the sentences of handlers written in another language (Python, TypeScript,
// Rust), which their SDK's extractor read on the developer's machine, to the
// same reader a Go handler's projection reaches. With no import, selector or
// listen address, it gives the console's other readers nothing to act on.
//
// The sentences are written sorted and once each, so the same extraction is
// the same bytes. No sentences, no file: ok is false.
func Msgids(path, pkg string, msgids []string) (File, bool) {
	set := map[string]bool{}
	for _, m := range msgids {
		if strings.TrimSpace(m) != "" {
			set[m] = true
		}
	}
	if len(set) == 0 {
		return File{}, false
	}
	var b strings.Builder
	fmt.Fprintf(&b, "package %s\n\n//w17:msgid\nconst (\n", pkg)
	for _, m := range sorted(set) {
		fmt.Fprintf(&b, "\t_ = %s\n", strconv.Quote(m))
	}
	b.WriteString(")\n")
	return File{Path: path, Contents: []byte(b.String())}, true
}
