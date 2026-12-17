package grpcerr_test

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/i18n"
	"github.com/wandering-compiler/sdk/go/lib/mf2"
)

// Typed arguments: on the wire and in the operator's copy as text; in an MF2
// catalog formatted and selected on as what they are.
func TestUser_WithArgs(t *testing.T) {
	i18n.Reset()
	defer i18n.Reset()
	po, err := i18n.MarshalPO("cs", []i18n.POEntry{
		{Msgid: "You have {count} files left, {price} due by {due}.", Msgstr: ".input {$count :number}\n.match $count\n" +
			"one {{Zbývá {$count} soubor, {$price :currency} splatné {$due :date}.}}\n" +
			"few {{Zbývají {$count} soubory, {$price :currency} splatné {$due :date}.}}\n" +
			"* {{Zbývá {$count} souborů, {$price :currency} splatné {$due :date}.}}"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := i18n.RegisterCatalog("cs", i18n.WithTranslationsHeader(po, true)); err != nil {
		t.Fatal(err)
	}
	ctx := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(i18n.LanguageMetadataKey, "cs"))
	due := time.Date(2027, 3, 31, 10, 0, 0, 0, time.UTC)
	e := grpcerr.User(ctx, codes.FailedPrecondition, "QUOTA", "You have {count} files left, {price} due by {due}.",
		grpcerr.WithArgs(map[string]any{"count": 3, "price": mf2.Money{Units: "125000", Scale: 2, Currency: "CZK"}, "due": due}),
		grpcerr.WithParams(map[string]string{"extra": "x"}))
	st, ed := detailOf(t, e)
	if want := "Zbývají 3 soubory, 1 250,00 Kč splatné 31.03.2027."; ed.GetMessage() != want {
		t.Errorf("message %q, want %q", ed.GetMessage(), want)
	}
	p := ed.GetParams()
	if p["count"] != "3" || p["price"] != "1250.00" || p["due"] != "2027-03-31T10:00:00Z" || p["extra"] != "x" {
		t.Errorf("wire params %v", p)
	}
	if st.Message() != "You have 3 files left, 1250.00 due by 2027-03-31T10:00:00Z." {
		t.Errorf("operator's copy %q", st.Message())
	}
}
