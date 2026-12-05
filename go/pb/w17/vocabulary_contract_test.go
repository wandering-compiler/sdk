package w17pb_test

// The w17 vocabulary is a contract: a project's .proto spells its option
// names, enum value names and extension numbers, and 1.0 freezes them. These
// tests hold the two rules that are cheap to keep and expensive to repair:
//
//   - every enum value is prefixed with its enum's name, so a value never
//     claims a bare name for the whole package (an unprefixed `HEADER` blocks
//     every future enum in package w17 from having one);
//   - every extension number is recorded in proto/w17/README.md, so the next
//     option is not given a number some other option, a retired one, or a
//     plugin already holds.

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	_ "github.com/wandering-compiler/sdk/go/pb/w17"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/db"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/grant"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/mysql"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/pg"
	_ "github.com/wandering-compiler/sdk/go/pb/w17/sqlite"
)

// unprefixedEnums are the enums whose values predate the rule, frozen as
// they are: `Type` and `DbType` are what every model writes (`type: EMAIL`),
// `HttpMethod` reads like HTTP, and the rest either carry a shorter prefix of
// their own (`VALIDATION_`, `ON_EMPTY_`, `NULLS_`) or are spelled in nearly
// every project (`dialect: POSTGRES`, `on_delete: CASCADE`). Nothing may be
// added to this list — a new enum is prefixed with its own name.
var unprefixedEnums = map[protoreflect.FullName]bool{
	"w17.Type":       true,
	"w17.db.DbType":  true,
	"w17.HttpMethod": true,

	"w17.AutoDefault":        true,
	"w17.Capability":         true,
	"w17.Dialect":            true,
	"w17.DiffKind":           true,
	"w17.StorageEncoding":    true,
	"w17.ValidationRuleKind": true,
	"w17.ValidationType":     true,
	"w17.db.DeletionRule":    true,
	"w17.db.IndexMethod":     true,
	"w17.db.LockKind":        true,
	"w17.db.NullsOrder":      true,
	"w17.db.OnEmptyCode":     true,
	"w17.db.OnPresentCode":   true,
	"w17.db.TxIsolation":     true,
}

// legacyAliases are the unprefixed spellings kept as aliases of a prefixed
// value since 0.3, so a .proto written before keeps compiling. Codegen warns
// on them; 0.4 removes them.
var legacyAliases = map[protoreflect.FullName]map[protoreflect.Name]bool{
	"w17.Upload.Writer": {"GATEWAY": true, "BUSINESS": true},
	"w17.FieldSource":   {"PATH_VAR": true, "QUERY_PARAM": true, "HEADER": true, "FILE_PART": true},
	"w17.AutoChoices":   {"ACL_PERMISSIONS": true, "ACL_PERMISSION_IDS": true},
}

func vocabularyFiles() []protoreflect.FileDescriptor {
	var out []protoreflect.FileDescriptor
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		if strings.HasPrefix(fd.Path(), "w17/") {
			out = append(out, fd)
		}
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Path() < out[j].Path() })
	return out
}

func upperSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if unicode.IsUpper(r) && i > 0 {
			prev := rune(s[i-1])
			next := rune(0)
			if i+1 < len(s) {
				next = rune(s[i+1])
			}
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && unicode.IsLower(next)) {
				b.WriteByte('_')
			}
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}

func eachEnum(fd protoreflect.FileDescriptor, fn func(protoreflect.EnumDescriptor)) {
	var walkMsgs func(protoreflect.MessageDescriptors)
	walkMsgs = func(ms protoreflect.MessageDescriptors) {
		for i := 0; i < ms.Len(); i++ {
			m := ms.Get(i)
			for j := 0; j < m.Enums().Len(); j++ {
				fn(m.Enums().Get(j))
			}
			walkMsgs(m.Messages())
		}
	}
	for i := 0; i < fd.Enums().Len(); i++ {
		fn(fd.Enums().Get(i))
	}
	walkMsgs(fd.Messages())
}

func TestEveryVocabularyEnumValueIsPrefixed(t *testing.T) {
	seenAllow := map[protoreflect.FullName]bool{}
	for _, fd := range vocabularyFiles() {
		eachEnum(fd, func(ed protoreflect.EnumDescriptor) {
			if unprefixedEnums[ed.FullName()] {
				seenAllow[ed.FullName()] = true
				return
			}
			prefix := upperSnake(string(ed.Name())) + "_"
			vals := ed.Values()
			for i := 0; i < vals.Len(); i++ {
				v := vals.Get(i)
				if strings.HasPrefix(string(v.Name()), prefix) {
					continue
				}
				if legacyAliases[ed.FullName()][v.Name()] {
					// An alias must still have a prefixed twin: the
					// canonical name, declared first.
					if canon := vals.ByNumber(v.Number()); !strings.HasPrefix(string(canon.Name()), prefix) {
						t.Errorf("%s: legacy alias %s has no prefixed canonical value (want %s%s declared first)", ed.FullName(), v.Name(), prefix, v.Name())
					}
					continue
				}
				t.Errorf("%s (%s): value %s is not prefixed with %s — an unprefixed value name is scoped to the whole package and blocks it for every future enum; name it %s%s",
					ed.FullName(), fd.Path(), v.Name(), prefix, prefix, v.Name())
			}
		})
	}
	for n := range unprefixedEnums {
		if !seenAllow[n] {
			t.Errorf("unprefixedEnums lists %s, which no longer exists — drop it from the list", n)
		}
	}
}

// burnedNumbers are extension numbers that belonged to a retired option. They
// are never reused: an old .proto compiled against a new vocabulary would
// read one option as another, silently.
var burnedNumbers = map[int]string{
	51027: "w17.contrib.plugin_feature_rpc_unless (MethodOptions), retired 2026-08-26",
}

// pluginRange is the block reserved for options a plugin declares itself.
const pluginRangeLo, pluginRangeHi = 60000, 60999

type extRow struct {
	number   int
	extendee string
	option   string
	file     string
}

func (r extRow) String() string {
	return fmt.Sprintf("| %d | `%s` | `(%s)` | `%s` |", r.number, r.extendee, r.option, r.file)
}

func vocabularyExtensions() []extRow {
	var rows []extRow
	for _, fd := range vocabularyFiles() {
		exts := fd.Extensions()
		for i := 0; i < exts.Len(); i++ {
			x := exts.Get(i)
			rows = append(rows, extRow{
				number:   int(x.Number()),
				extendee: strings.TrimPrefix(string(x.ContainingMessage().FullName()), "google.protobuf."),
				option:   string(x.FullName()),
				file:     fd.Path(),
			})
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].number != rows[j].number {
			return rows[i].number < rows[j].number
		}
		return rows[i].extendee < rows[j].extendee
	})
	return rows
}

var readmeRow = regexp.MustCompile("^\\| (\\d+) \\| `([A-Za-z]+)` \\| `\\(([a-z0-9_.]+)\\)` \\| `([a-z0-9_/.]+)` \\|$")

func TestExtensionNumbersAreRegisteredInTheReadme(t *testing.T) {
	path := filepath.Join("..", "..", "..", "proto", "w17", "README.md")
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()
	documented := map[string]bool{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		m := readmeRow.FindStringSubmatch(sc.Text())
		if m == nil {
			continue
		}
		n, _ := strconv.Atoi(m[1])
		documented[extRow{number: n, extendee: m[2], option: m[3], file: m[4]}.String()] = true
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}

	rows := vocabularyExtensions()
	live := map[string]bool{}
	byExtendee := map[string]string{}
	var missing []string
	for _, r := range rows {
		live[r.String()] = true
		if !documented[r.String()] {
			missing = append(missing, r.String())
		}
		key := fmt.Sprintf("%s/%d", r.extendee, r.number)
		if prev, dup := byExtendee[key]; dup {
			t.Errorf("extension number %d is used twice on %s: (%s) and (%s)", r.number, r.extendee, prev, r.option)
		}
		byExtendee[key] = r.option
		if why, burned := burnedNumbers[r.number]; burned {
			t.Errorf("(%s) reuses burned extension number %d — it belonged to %s", r.option, r.number, why)
		}
		if r.number >= pluginRangeLo && r.number <= pluginRangeHi {
			t.Errorf("(%s) takes %d from the range reserved for plugins (%d–%d)", r.option, r.number, pluginRangeLo, pluginRangeHi)
		}
	}
	if len(missing) > 0 {
		t.Errorf("proto/w17/README.md does not register these extensions — add the rows to its table:\n%s", strings.Join(missing, "\n"))
	}
	for row := range documented {
		if !live[row] {
			t.Errorf("proto/w17/README.md registers %s, which no vocabulary file declares — a retired option moves to the burned list, it is not deleted", row)
		}
	}
}
