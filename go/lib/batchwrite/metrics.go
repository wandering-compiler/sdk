package batchwrite

import (
	"time"

	"github.com/wandering-compiler/sdk/go/lib/metrics"
)

// The buffer's metrics, on the process registry (metrics.Default):
//
//	w17.batchwrite.rows        rows answered, by outcome (written / failed)
//	w17.batchwrite.batch.size  rows per batch written
//	w17.batchwrite.wait        a caller's wait, hand-in to answer (seconds)
//	w17.batchwrite.splits      failed statements written again in halves
//
// every one carrying `method` = `<Service>.<Method>`.
const scope = "github.com/wandering-compiler/sdk/go/lib/batchwrite"

var (
	rowsC   = metrics.Default.Counter("w17.batchwrite.rows", "", "Rows of batched writes answered, by outcome.", metrics.Scope(scope))
	sizeH   = metrics.Default.Histogram("w17.batchwrite.batch.size", "", "Rows per batch written.", nil, metrics.Integer(), metrics.Scope(scope))
	waitH   = metrics.Default.Histogram("w17.batchwrite.wait", "s", "A caller's wait from hand-in to answer.", nil, metrics.Scope(scope))
	splitsC = metrics.Default.Counter("w17.batchwrite.splits", "", "Failed batch statements written again in halves.", metrics.Scope(scope))
)

// instruments are one buffer's series, bound once.
type instruments struct {
	rowsOK, rowsBad *metrics.BoundCounter
	size            *metrics.BoundHistogram
	waitOK, waitBad *metrics.BoundHistogram
	splits          *metrics.BoundCounter
}

func newInstruments(method string) *instruments {
	m := metrics.A("method", method)
	ok, bad := metrics.A("outcome", "written"), metrics.A("outcome", "failed")
	return &instruments{
		rowsOK:  rowsC.With(m, ok),
		rowsBad: rowsC.With(m, bad),
		size:    sizeH.With(m),
		waitOK:  waitH.With(m, ok),
		waitBad: waitH.With(m, bad),
		splits:  splitsC.With(m),
	}
}

func (in *instruments) row(ok bool) {
	if in == nil {
		return
	}
	if ok {
		in.rowsOK.Add(1)
	} else {
		in.rowsBad.Add(1)
	}
}

func (in *instruments) batch(n int) {
	if in == nil {
		return
	}
	in.size.Record(float64(n))
}

func (in *instruments) wait(d time.Duration, ok bool) {
	if in == nil {
		return
	}
	if ok {
		in.waitOK.Record(d.Seconds())
	} else {
		in.waitBad.Record(d.Seconds())
	}
}

func (in *instruments) split() {
	if in == nil {
		return
	}
	in.splits.Add(1)
}

// outcomesC counts the outcomes of accepted rows (`ack: ACK_ON_ACCEPT`):
// outcome written / failed, published true / false.
var outcomesC = metrics.Default.Counter("w17.batchwrite.outcomes", "", "Outcomes of accepted batched rows, by outcome and whether they were published.", metrics.Scope(scope))

// outcomeInstruments are one method's outcome series, bound once.
type outcomeInstruments struct {
	series [2][2]*metrics.BoundCounter // [written][published]
}

func newOutcomeInstruments(method string) *outcomeInstruments {
	m := metrics.A("method", method)
	in := &outcomeInstruments{}
	for w, wn := range []string{"failed", "written"} {
		for p, pn := range []string{"false", "true"} {
			in.series[w][p] = outcomesC.With(m, metrics.A("outcome", wn), metrics.A("published", pn))
		}
	}
	return in
}

func (in *outcomeInstruments) add(written, published bool) {
	w, p := 0, 0
	if written {
		w = 1
	}
	if published {
		p = 1
	}
	in.series[w][p].Add(1)
}
