package pgdriver

import (
	"database/sql/driver"
	"io"
	"reflect"
	"sort"
	"testing"

	"github.com/jackc/pgx/v5/stdlib"
)

// knownInterfaces is every optional interface database/sql (Go 1.27)
// discovers on a driver's values by type assertion.
var knownInterfaces = map[string]reflect.Type{
	"Driver":                         reflect.TypeFor[driver.Driver](),
	"DriverContext":                  reflect.TypeFor[driver.DriverContext](),
	"Connector":                      reflect.TypeFor[driver.Connector](),
	"Conn":                           reflect.TypeFor[driver.Conn](),
	"ConnBeginTx":                    reflect.TypeFor[driver.ConnBeginTx](),
	"ConnPrepareContext":             reflect.TypeFor[driver.ConnPrepareContext](),
	"Execer":                         reflect.TypeFor[driver.Execer](), //nolint:staticcheck // still discovered by database/sql
	"ExecerContext":                  reflect.TypeFor[driver.ExecerContext](),
	"Queryer":                        reflect.TypeFor[driver.Queryer](), //nolint:staticcheck // still discovered by database/sql
	"QueryerContext":                 reflect.TypeFor[driver.QueryerContext](),
	"Pinger":                         reflect.TypeFor[driver.Pinger](),
	"SessionResetter":                reflect.TypeFor[driver.SessionResetter](),
	"Validator":                      reflect.TypeFor[driver.Validator](),
	"NamedValueChecker":              reflect.TypeFor[driver.NamedValueChecker](),
	"ColumnConverter":                reflect.TypeFor[driver.ColumnConverter](), //nolint:staticcheck // still discovered by database/sql
	"Stmt":                           reflect.TypeFor[driver.Stmt](),
	"StmtExecContext":                reflect.TypeFor[driver.StmtExecContext](),
	"StmtQueryContext":               reflect.TypeFor[driver.StmtQueryContext](),
	"Rows":                           reflect.TypeFor[driver.Rows](),
	"RowsNextResultSet":              reflect.TypeFor[driver.RowsNextResultSet](),
	"RowsColumnTypeDatabaseTypeName": reflect.TypeFor[driver.RowsColumnTypeDatabaseTypeName](),
	"RowsColumnTypeLength":           reflect.TypeFor[driver.RowsColumnTypeLength](),
	"RowsColumnTypeNullable":         reflect.TypeFor[driver.RowsColumnTypeNullable](),
	"RowsColumnTypePrecisionScale":   reflect.TypeFor[driver.RowsColumnTypePrecisionScale](),
	"RowsColumnTypeScanType":         reflect.TypeFor[driver.RowsColumnTypeScanType](),
	"RowsColumnScanner":              reflect.TypeFor[driver.RowsColumnScanner](),
	"Tx":                             reflect.TypeFor[driver.Tx](),
	"Result":                         reflect.TypeFor[driver.Result](),
	"Closer":                         reflect.TypeFor[io.Closer](),
}

func implemented(t reflect.Type) []string {
	var out []string
	for name, it := range knownInterfaces {
		if t.Implements(it) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

func exportedMethods(t reflect.Type) []string {
	var out []string
	for i := range t.NumMethod() {
		out = append(out, t.Method(i).Name)
	}
	sort.Strings(out)
	return out
}

// TestInterfaceSetMatchesStdlib: each wrapper value offers database/sql
// exactly the optional interfaces pgx's own value does — and every method
// it has — so a pgx update that adds one shows up here instead of silently
// going missing behind the wrapper. The rows add RowsColumnScanner and
// nothing else.
func TestInterfaceSetMatchesStdlib(t *testing.T) {
	stdConnector, err := stdlib.GetDefaultDriver().(driver.DriverContext).OpenConnector("postgres://localhost/x")
	if err != nil {
		t.Fatal(err)
	}
	ourConnector, err := (&Driver{}).OpenConnector("postgres://localhost/x")
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name       string
		std, ours  reflect.Type
		extraIface []string
		extraMeth  []string
	}{
		{"driver", reflect.TypeOf(stdlib.GetDefaultDriver()), reflect.TypeFor[*Driver](), nil, nil},
		{"connector", reflect.TypeOf(stdConnector), reflect.TypeOf(ourConnector), nil, nil},
		{"conn", reflect.TypeFor[*stdlib.Conn](), reflect.TypeFor[*conn](), nil, nil},
		{"stmt", reflect.TypeFor[*stdlib.Stmt](), reflect.TypeFor[*stmt](), nil, nil},
		{"rows", reflect.TypeFor[*stdlib.Rows](), reflect.TypeFor[*rows](), []string{"RowsColumnScanner"}, []string{"NextRow", "ScanColumn"}},
	}
	for _, c := range cases {
		want := append(implemented(c.std), c.extraIface...)
		sort.Strings(want)
		if got := implemented(c.ours); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: interfaces\n got %v\nwant %v", c.name, got, want)
		}
		wantM := append(exportedMethods(c.std), c.extraMeth...)
		sort.Strings(wantM)
		if got := exportedMethods(c.ours); !reflect.DeepEqual(got, wantM) {
			t.Errorf("%s: methods\n got %v\nwant %v", c.name, got, wantM)
		}
	}
}
