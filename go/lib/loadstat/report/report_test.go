package report_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/loadstat"
	_ "github.com/wandering-compiler/sdk/go/lib/loadstat/report"
	"github.com/wandering-compiler/sdk/go/service/bootstrap"
)

// A binary that imports the package and names a store reports its load
// under its service name while bootstrap.Run runs.
func TestImportReportsUnderRun(t *testing.T) {
	ns, err := server.NewServer(&server.Options{Port: -1, JetStream: true, StoreDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(ns.Shutdown)
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats not ready")
	}
	t.Setenv(loadstat.EnvDSN, ns.ClientURL())
	seen := make(chan []loadstat.Sample, 1)
	err = bootstrap.Run(context.Background(), obscore.Config{ServiceName: "report-test"}, bootstrap.Func(func(ctx context.Context) error {
		store, err := loadstat.OpenNATS(ctx, ns.ClientURL(), 0)
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			all, _ := store.All(ctx)
			if len(all) > 0 {
				seen <- all
				return nil
			}
			time.Sleep(100 * time.Millisecond)
		}
		seen <- nil
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	all := <-seen
	if len(all) == 0 || all[0].Service != "report-test" {
		t.Fatalf("samples %+v, want one of report-test", all)
	}
}
