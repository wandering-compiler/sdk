// Package report makes a binary report its load: imported (the generated
// mains import it), it installs loadstat.Start as bootstrap's load reporter,
// so bootstrap.Run reports the process's CPU, memory and disk use under its
// service name to the store W17_LOAD_DSN names — a NATS bucket on swarm, a
// cloud provider's metrics service on a cloud target (every scheme of
// package loadstat/cloud is linked) — and every adaptive limit with a
// Target reads the other services' pressure from it. W17_LOAD_DSN empty:
// nothing is reported or read.
package report

import (
	"github.com/wandering-compiler/sdk/go/lib/loadstat"
	_ "github.com/wandering-compiler/sdk/go/lib/loadstat/cloud" // cloudwatch://, gcm://, azmon://
	"github.com/wandering-compiler/sdk/go/service/bootstrap"
)

func init() {
	bootstrap.SetLoadReporter(loadstat.Start)
}
