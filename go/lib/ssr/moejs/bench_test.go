package moejs

// The engine's cost on the fixture bundles (make ssr-bundles), comparable
// with the platform prototype's showcase measurements: a warm render's
// p50/p95, a spawn with the bundle ready, the heap a runtime holds with the
// bundle loaded, and renders per second at 4 and 8 workers. The host answers
// in memory (no bridge, no gateway): the in-process API's own cost is not
// in these numbers.
//
//	go test -run '^$' -bench . -benchtime 300x ./lib/ssr/moejs/
//
// W17_SSR_BENCH_BUNDLES (comma-separated names under testdata/bundles/)
// measures other bundles instead.

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
)

func benchEngine(b *testing.B, name string) *Engine {
	b.Helper()
	bundle := loadBundle(b, name)
	e := New(Options{})
	if err := e.Compile(context.Background(), bundle); err != nil {
		b.Fatal(err)
	}
	return e
}

func renderOnce(b *testing.B, rt ssr.Runtime, h ssr.Host) {
	if err := renderErr(rt, h); err != nil {
		b.Fatal(err)
	}
}

func renderErr(rt ssr.Runtime, h ssr.Host) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := rt.Render(ctx, "https://www.example.test/", h)
	return err
}

func BenchmarkSSR(b *testing.B) {
	names := []string{"react.js", "vue.js", "svelte.js"}
	if v := os.Getenv("W17_SSR_BENCH_BUNDLES"); v != "" {
		names = strings.Split(v, ",")
	}
	for _, name := range names {
		fw := strings.TrimSuffix(name, ".js")
		h := apiHost{api: &fixtureAPI{}}
		b.Run(fw+"/render", func(b *testing.B) {
			e := benchEngine(b, name)
			rt, err := e.Spawn(context.Background())
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = rt.Close() }()
			for i := 0; i < 20; i++ {
				renderOnce(b, rt, h)
			}
			d := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t := time.Now()
				renderOnce(b, rt, h)
				d = append(d, time.Since(t))
			}
			b.StopTimer()
			sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
			b.ReportMetric(ms(d[len(d)/2]), "p50-ms")
			b.ReportMetric(ms(d[len(d)*95/100]), "p95-ms")
		})
		b.Run(fw+"/spawn", func(b *testing.B) {
			e := benchEngine(b, name)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rt, err := e.Spawn(context.Background())
				if err != nil {
					b.Fatal(err)
				}
				_ = rt.Close()
			}
		})
		b.Run(fw+"/heap-per-runtime", func(b *testing.B) {
			e := benchEngine(b, name)
			const n = 20
			var before, after runtime.MemStats
			var per float64
			for i := 0; i < b.N; i++ {
				runtime.GC()
				runtime.ReadMemStats(&before)
				rts := make([]ssr.Runtime, n)
				for j := range rts {
					rt, err := e.Spawn(context.Background())
					if err != nil {
						b.Fatal(err)
					}
					renderOnce(b, rt, h)
					rts[j] = rt
				}
				runtime.GC()
				runtime.ReadMemStats(&after)
				per = float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / n / (1 << 20)
				for _, rt := range rts {
					_ = rt.Close()
				}
			}
			b.ReportMetric(per, "MiB/runtime")
		})
		for _, workers := range []int{4, 8} {
			b.Run(fmt.Sprintf("%s/throughput-%d", fw, workers), func(b *testing.B) {
				e := benchEngine(b, name)
				rts := make([]ssr.Runtime, workers)
				for i := range rts {
					rt, err := e.Spawn(context.Background())
					if err != nil {
						b.Fatal(err)
					}
					renderOnce(b, rt, h)
					rts[i] = rt
				}
				var left atomic.Int64
				left.Store(int64(b.N))
				var wg sync.WaitGroup
				b.ResetTimer()
				start := time.Now()
				for _, rt := range rts {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for left.Add(-1) >= 0 {
							if err := renderErr(rt, h); err != nil {
								b.Error(err)
								return
							}
						}
					}()
				}
				wg.Wait()
				b.StopTimer()
				b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "renders/s")
				for _, rt := range rts {
					_ = rt.Close()
				}
			})
		}
	}
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
