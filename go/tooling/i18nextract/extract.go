// Package i18nextract reads the user-facing sentences a project's
// hand-written Go raises, so its translation catalogs can carry them.
//
// Every other sentence a catalog holds comes from something the compiler
// owns: validation templates, enum labels, format prose, refusals declared in
// the proto, the runtime vocabulary, plugin manifests. A handler's sentence is
// none of those: it is a string literal in the project's own Go:
//
//	return grpcerr.User(ctx, codes.FailedPrecondition, "SUBSCRIPTION_INACTIVE",
//	    "This subscription is not active.")
//
// The extraction runs where the code is, on the developer's machine. What
// leaves it is the sentences, never the code (see Catalog for the shape every
// language's extractor writes).
package i18nextract

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/mf2"
)

// File is one Go file: its project-root-relative slash path and body.
type File struct {
	Path     string
	Contents []byte
}

// Result is the harvest: sentences per domain and what could not be read.
type Result struct {
	// ByDomain maps a domain to its sentences, sorted and deduplicated. The
	// "" key holds sentences from files under no `domains/<d>/` segment; the
	// caller adds them to every domain.
	ByDomain map[string][]string

	// Warnings name each call whose msgid is not a constant this harvest can
	// evaluate, as `path:line: …`. Such a sentence can reach no catalog, and
	// a per-value msgid is exactly the mistake grpcerr.WithParams exists to prevent.
	Warnings []string

	// Messages are the same sentences with where each was found, sorted by
	// msgid: the shape every language's extractor produces (Catalog).
	Messages []Message
}

// Message is one sentence and every place it is raised.
type Message struct {
	Msgid string `json:"msgid"`
	// Msgctxt is the gettext context. The w17 runtime has none yet, so it is
	// always empty; it is in the shape so a language that adds one needs no
	// new format.
	Msgctxt string `json:"msgctxt,omitempty"`
	// Locations are `path:line`, the project-root-relative slash path of the
	// file and the line of the sentence, sorted.
	Locations []string `json:"locations"`
}

// Format names the shape of Catalog. A change that an older reader would
// misread is a new number.
const Format = "w17-i18n-extract/1"

// Catalog is what an extractor writes, in every language the SDK serves:
// the same sentences in, the same bytes out (MarshalCatalog).
type Catalog struct {
	Format   string    `json:"format"`
	Messages []Message `json:"messages"`
}

const (
	grpcerrImport = "github.com/wandering-compiler/sdk/go/core/grpcerr"
	i18nImport    = "github.com/wandering-compiler/sdk/go/lib/i18n"
)

// msgidArg is the argument index of the msgid in each harvested call.
//
// i18n.T is harvested but never WARNED about: a generic helper translating
// whatever it is handed (a label, a stored key) is ordinary, and a warning on
// every one would be a list of candidates nobody can act on. The grpcerr
// constructors take a sentence written for one refusal, so a non-constant
// there is a real mistake.
var msgidArg = map[string]map[string]struct {
	index int
	warn  bool
}{
	grpcerrImport: {
		"User":        {3, true},
		"ForUser":     {5, true},
		"ForUserWith": {5, true},
		"OnPresent":   {6, true},
	},
	i18nImport: {
		"T":     {1, false},
		"TArgs": {1, false},
	},
}

// paramsArg is where a harvested call passes its placeholder values when the
// call takes them positionally (i18n.T's params, ForUserWith's); grpcerr.User
// takes them as options (grpcerr.WithParams / WithArgs), found among its
// trailing arguments.
var paramsArg = map[string]map[string]int{
	grpcerrImport: {"ForUserWith": 6},
	i18nImport:    {"T": 2, "TArgs": 2},
}

// paramNames reads the keys of a map literal of string keys
// (`map[string]string{"count": …}`). ok is false for anything else — a
// variable, a computed key — which this harvest cannot see into.
func paramNames(e ast.Expr, consts map[string]string) ([]string, bool) {
	lit, ok := e.(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	if _, isMap := lit.Type.(*ast.MapType); !isMap {
		return nil, false
	}
	var out []string
	for _, el := range lit.Elts {
		kv, ok := el.(*ast.KeyValueExpr)
		if !ok {
			return nil, false
		}
		k, ok := evalString(kv.Key, consts)
		if !ok {
			return nil, false
		}
		out = append(out, k)
	}
	return out, true
}

// passedParams is every placeholder name a harvested call passes, and
// whether the harvest saw all of them (a params value it cannot read makes
// the set unknown).
func passedParams(call *ast.CallExpr, imp, fn, pkgAlias string, aliases map[string]string, consts map[string]string) ([]string, bool) {
	if i, ok := paramsArg[imp][fn]; ok {
		if i >= len(call.Args) {
			return nil, true // no params passed
		}
		if id, isIdent := call.Args[i].(*ast.Ident); isIdent && id.Name == "nil" {
			return nil, true
		}
		return paramNames(call.Args[i], consts)
	}
	if imp != grpcerrImport || fn != "User" {
		return nil, false
	}
	var out []string
	for _, a := range call.Args[4:] {
		opt, ok := a.(*ast.CallExpr)
		if !ok {
			return nil, false // an option built elsewhere: unknown
		}
		sel, ok := opt.Fun.(*ast.SelectorExpr)
		if !ok {
			return nil, false
		}
		x, ok := sel.X.(*ast.Ident)
		if !ok || aliases[x.Name] != grpcerrImport {
			return nil, false
		}
		switch sel.Sel.Name {
		case "WithParams", "WithArgs":
			if len(opt.Args) != 1 {
				return nil, false
			}
			names, ok := paramNames(opt.Args[0], consts)
			if !ok {
				return nil, false
			}
			out = append(out, names...)
		}
	}
	return out, true
}

// checkParams compares what a call passes with the variables its msgid
// reads (`{name}`, or an MF2 source's `$name`) and describes each mismatch:
// a variable nothing passes shows as a hole in the sentence, a value no
// variable reads is lost.
func checkParams(msgid string, passed []string) []string {
	m, errs := mf2.Parse(mf2.FromGettext(msgid))
	if errs != nil {
		return nil
	}
	vars := map[string]bool{}
	for _, v := range m.Variables() {
		vars[v] = true
	}
	given := map[string]bool{}
	for _, p := range passed {
		given[p] = true
	}
	var out []string
	for _, v := range sortedSet(vars) {
		if !given[v] {
			out = append(out, fmt.Sprintf("%q reads {%s}, which this call does not pass", msgid, v))
		}
	}
	for _, p := range sortedSet(given) {
		if !vars[p] {
			out = append(out, fmt.Sprintf("this call passes {%s}, which %q does not read", p, msgid))
		}
	}
	return out
}

func sortedSet(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Harvest reads the sentences out of files.
func Harvest(files []File) Result {
	fset := token.NewFileSet()
	type parsed struct {
		path string
		file *ast.File
	}
	var all []parsed
	// Package-level string constants per directory, so a sentence named once
	// (`const msgBusy = "…"`) and used at several call sites is still found.
	consts := map[string]map[string]string{}
	for _, f := range files {
		if !strings.HasSuffix(f.Path, ".go") || strings.HasSuffix(f.Path, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f.Path, f.Contents, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil || ast.IsGenerated(af) {
			continue // a file that does not parse is go build's to report
		}
		all = append(all, parsed{f.Path, af})
		dir := path.Dir(f.Path)
		if consts[dir] == nil {
			consts[dir] = map[string]string{}
		}
		collectConsts(af, consts[dir])
	}

	sets := map[string]map[string]bool{}
	locs := map[string]map[string]bool{}
	var warnings []string
	add := func(domain, msgid, file string, pos token.Pos) {
		if strings.TrimSpace(msgid) == "" {
			return
		}
		if sets[domain] == nil {
			sets[domain] = map[string]bool{}
		}
		sets[domain][msgid] = true
		if locs[msgid] == nil {
			locs[msgid] = map[string]bool{}
		}
		locs[msgid][fmt.Sprintf("%s:%d", file, fset.Position(pos).Line)] = true
	}
	for _, p := range all {
		domain := domainOf(p.path)
		dirConsts := consts[path.Dir(p.path)]
		// `//w17:msgid` on a const block declares its values as sentences:
		// the plugins' convention, for a sentence built where no ctx exists
		// to translate it (a GRPCStatus method) and so never passed to a
		// call this harvest can see.
		for _, m := range markedConsts(p.file, dirConsts) {
			add(domain, m.value, p.path, m.pos)
		}
		aliases := importAliases(p.file)
		if len(aliases) == 0 {
			continue
		}
		ast.Inspect(p.file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			imp, ok := aliases[pkg.Name]
			if !ok {
				return true
			}
			spec, ok := msgidArg[imp][sel.Sel.Name]
			if !ok || spec.index >= len(call.Args) {
				return true
			}
			arg := call.Args[spec.index]
			msgid, ok := evalString(arg, dirConsts)
			if !ok {
				if spec.warn && !isSDKConstant(arg, aliases) {
					pos := fset.Position(arg.Pos())
					warnings = append(warnings, fmt.Sprintf(
						"%s:%d: the sentence passed to %s.%s is not a constant, so no translation catalog can carry it — "+
							"pass the sentence as a string literal or a const (grpcerr.WithParams carries a value in a {placeholder})",
						p.path, pos.Line, pkg.Name, sel.Sel.Name))
				}
				return true
			}
			add(domain, msgid, p.path, arg.Pos())
			if passed, known := passedParams(call, imp, sel.Sel.Name, pkg.Name, aliases, dirConsts); known {
				line := fset.Position(call.Pos()).Line
				for _, w := range checkParams(msgid, passed) {
					warnings = append(warnings, fmt.Sprintf("%s:%d: %s", p.path, line, w))
				}
			}
			return true
		})
	}

	out := Result{ByDomain: map[string][]string{}, Warnings: warnings}
	for d, set := range sets {
		ms := make([]string, 0, len(set))
		for m := range set {
			ms = append(ms, m)
		}
		sort.Strings(ms)
		out.ByDomain[d] = ms
	}
	sort.Strings(out.Warnings)
	for m, at := range locs {
		msg := Message{Msgid: m}
		for l := range at {
			msg.Locations = append(msg.Locations, l)
		}
		sort.Strings(msg.Locations)
		out.Messages = append(out.Messages, msg)
	}
	sort.Slice(out.Messages, func(i, j int) bool { return out.Messages[i].Msgid < out.Messages[j].Msgid })
	return out
}

// MarshalCatalog writes the messages as a Catalog: indented JSON with a
// trailing newline, keys in a fixed order, so two extractions of the same
// sentences are the same bytes.
func MarshalCatalog(messages []Message) ([]byte, error) {
	if messages == nil {
		messages = []Message{}
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(Catalog{Format: Format, Messages: messages}); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// domainOf reads `<d>` out of the first `domains/<d>/` directory pair — the
// DOMAIN only, never a module position (a group may sit between the two).
func domainOf(p string) string {
	dirs := strings.Split(path.Dir(p), "/")
	for i, seg := range dirs {
		if seg == "domains" && i+1 < len(dirs) {
			return dirs[i+1]
		}
	}
	return ""
}

// importAliases maps the local name of each harvested import to its path.
func importAliases(f *ast.File) map[string]string {
	out := map[string]string{}
	for _, imp := range f.Imports {
		p, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		if _, ok := msgidArg[p]; !ok {
			continue
		}
		name := path.Base(p)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == "_" || name == "." {
			continue
		}
		out[name] = p
	}
	return out
}

// collectConsts records the file's package-level untyped or string constants
// whose value is a string this harvest can evaluate.
func collectConsts(f *ast.File, into map[string]string) {
	for _, decl := range f.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok || len(vs.Values) != len(vs.Names) {
				continue
			}
			for i, name := range vs.Names {
				if s, ok := evalString(vs.Values[i], into); ok {
					into[name.Name] = s
				}
			}
		}
	}
}

type markedValue struct {
	value string
	pos   token.Pos
}

// markedConsts returns the values of every const block whose doc comment
// carries a `//w17:msgid` line.
func markedConsts(f *ast.File, consts map[string]string) []markedValue {
	var out []markedValue
	for _, decl := range f.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST || gd.Doc == nil {
			continue
		}
		marked := false
		for _, c := range gd.Doc.List {
			if strings.TrimSpace(c.Text) == "//w17:msgid" {
				marked = true
			}
		}
		if !marked {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for _, v := range vs.Values {
				if s, ok := evalString(v, consts); ok {
					out = append(out, markedValue{s, v.Pos()})
				}
			}
		}
	}
	return out
}

// evalString evaluates a constant string expression: literals, `+`
// concatenations, parentheses, and identifiers naming a package constant.
func evalString(e ast.Expr, consts map[string]string) (string, bool) {
	switch x := e.(type) {
	case *ast.BasicLit:
		if x.Kind != token.STRING {
			return "", false
		}
		s, err := strconv.Unquote(x.Value)
		return s, err == nil
	case *ast.ParenExpr:
		return evalString(x.X, consts)
	case *ast.BinaryExpr:
		if x.Op != token.ADD {
			return "", false
		}
		l, ok := evalString(x.X, consts)
		if !ok {
			return "", false
		}
		r, ok := evalString(x.Y, consts)
		return l + r, ok
	case *ast.Ident:
		s, ok := consts[x.Name]
		return s, ok
	}
	return "", false
}

// isSDKConstant reports a msgid that is one of the SDK's own constants
// (`grpcerr.MsgidNoPermissions`, `grpcerr.UserMsgid(code)`). Those sentences
// are already in every catalog through grpcerr.Vocabulary(), so they are
// neither harvested nor warned about.
func isSDKConstant(e ast.Expr, aliases map[string]string) bool {
	if call, ok := e.(*ast.CallExpr); ok {
		e = call.Fun
	}
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && aliases[pkg.Name] == grpcerrImport
}
