//go:build unix

package procengine_test

// The process engine's cost next to the in-process one (lib/ssr/moejs) on
// the fixture bundles (make ssr-bundles): a warm render's p50/p95, renders
// per second and the workers' total PSS at pool 4 and 8 (two processes),
// one API call's round trip (a render of 20 sequential calls against one of
// none, per call), a runtime's spawn in a running process (the bundle's top
// level), and a cold start (a process started, confined, the bundle
// compiled, then a runtime). The host answers in memory (no bridge, no
// gateway).
//
//	go test -run '^$' -bench . -benchtime 300x ./lib/ssr/procengine/

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr"
	"github.com/wandering-compiler/sdk/go/lib/ssr/moejs"
	"github.com/wandering-compiler/sdk/go/lib/ssr/procengine"
)

type benchEngine struct {
	name string
	new  func() ssr.Engine
}

var benchEngines = []benchEngine{
	{"inproc", func() ssr.Engine { return moejs.New(moejs.Options{}) }},
	{"proc", func() ssr.Engine { return newEngine(procengine.Options{}) }},
}

func compiled(b *testing.B, be benchEngine, bundle ssr.Bundle) ssr.Engine {
	b.Helper()
	e := be.new()
	if err := e.Compile(context.Background(), bundle); err != nil {
		b.Fatal(err)
	}
	if pe, ok := e.(*procengine.Engine); ok {
		b.Cleanup(pe.Close)
	}
	return e
}

func spawned(b *testing.B, e ssr.Engine) ssr.Runtime {
	b.Helper()
	rt, err := e.Spawn(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	return rt
}

func renderURL(rt ssr.Runtime, h ssr.Host, url string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := rt.Render(ctx, url, h)
	return err
}

func percentiles(b *testing.B, d []time.Duration) {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	b.ReportMetric(ms(d[len(d)/2]), "p50-ms")
	b.ReportMetric(ms(d[len(d)*95/100]), "p95-ms")
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// pssMiB is a process's proportional set: its shared pages (the program's
// text, shared by the workers) counted once across the processes.
func pssMiB(pid int) float64 {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/smaps_rollup")
	if err != nil {
		return 0
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "Pss:"); ok {
			kb, _ := strconv.Atoi(strings.TrimSuffix(strings.TrimSpace(v), " kB"))
			return float64(kb) / 1024
		}
	}
	return 0
}

func BenchmarkEngines(b *testing.B) {
	names := []string{"react.js", "vue.js", "svelte.js"}
	if v := os.Getenv("W17_SSR_BENCH_BUNDLES"); v != "" {
		names = strings.Split(v, ",")
	}
	h := apiHost{api: &fixtureAPI{}}
	for _, name := range names {
		fw := strings.TrimSuffix(name, ".js")
		for _, be := range benchEngines {
			b.Run(fw+"/"+be.name+"/render", func(b *testing.B) {
				e := compiled(b, be, loadBundle(b, name))
				rt := spawned(b, e)
				defer func() { _ = rt.Close() }()
				for i := 0; i < 20; i++ {
					if err := renderURL(rt, h, "https://www.example.test/"); err != nil {
						b.Fatal(err)
					}
				}
				d := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					t := time.Now()
					if err := renderURL(rt, h, "https://www.example.test/"); err != nil {
						b.Fatal(err)
					}
					d = append(d, time.Since(t))
				}
				b.StopTimer()
				percentiles(b, d)
				if pid := procengine.PID(rt); pid > 0 {
					b.ReportMetric(pssMiB(pid), "MiB-pss/worker")
				}
			})
			b.Run(fw+"/"+be.name+"/spawn", func(b *testing.B) {
				e := compiled(b, be, loadBundle(b, name))
				keep := spawned(b, e) // the process stays up while runtimes come and go
				defer func() { _ = keep.Close() }()
				d := make([]time.Duration, 0, b.N)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					t := time.Now()
					rt := spawned(b, e)
					d = append(d, time.Since(t))
					_ = rt.Close()
				}
				b.StopTimer()
				percentiles(b, d)
			})
			if be.name == "proc" {
				b.Run(fw+"/proc/coldstart", func(b *testing.B) {
					e := compiled(b, be, loadBundle(b, name))
					_ = spawned(b, e).Close() // the process Compile started ends
					d := make([]time.Duration, 0, b.N)
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						t := time.Now()
						rt := spawned(b, e) // a process, then a runtime
						d = append(d, time.Since(t))
						_ = rt.Close()
					}
					b.StopTimer()
					percentiles(b, d)
				})
			}
			for _, workers := range []int{4, 8} {
				b.Run(fmt.Sprintf("%s/%s/throughput-%d", fw, be.name, workers), func(b *testing.B) {
					eng := be.new()
					if pe, ok := eng.(*procengine.Engine); ok {
						threads, _ := strconv.Atoi(os.Getenv("W17_SSR_BENCH_THREADS")) // 0: the default, 2
						pe.SizePool(ssr.PoolShape{Max: workers, Processes: 2, Threads: threads})
					}
					if err := eng.Compile(context.Background(), loadBundle(b, name)); err != nil {
						b.Fatal(err)
					}
					e := eng
					if pe, ok := eng.(*procengine.Engine); ok {
						b.Cleanup(pe.Close)
					}
					rts := make([]ssr.Runtime, workers)
					for i := range rts {
						rts[i] = spawned(b, e)
						if err := renderURL(rts[i], h, "https://www.example.test/"); err != nil {
							b.Fatal(err)
						}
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
								if err := renderURL(rt, h, "https://www.example.test/"); err != nil {
									b.Error(err)
									return
								}
							}
						}()
					}
					wg.Wait()
					b.StopTimer()
					b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "renders/s")
					if pe, ok := e.(*procengine.Engine); ok {
						total := 0.0
						for _, pid := range pe.Workers() {
							total += pssMiB(pid)
						}
						b.ReportMetric(total, "MiB-pss-total")
						b.ReportMetric(float64(len(pe.Workers())), "processes")
					}
					for _, rt := range rts {
						_ = rt.Close()
					}
				})
			}
		}
	}
	// One API call's round trip: 20 sequential calls against none.
	calls := ssr.Bundle{Name: "calls.js", Source: []byte(clock + `var __ssr = { render: function(url){
	  var n = Number(url.split('?n=')[1]), p = Promise.resolve(0);
	  for (var i = 0; i < n; i++) p = p.then(function(k){ return __w17_host.fetch('GET', '/api/v1/w/' + k, {}, null).then(function(){ return k + 1; }); });
	  return p.then(function(k){ return {html: String(k)}; });
	}};`)}
	for _, be := range benchEngines {
		b.Run("hostcall/"+be.name, func(b *testing.B) {
			e := compiled(b, be, calls)
			rt := spawned(b, e)
			defer func() { _ = rt.Close() }()
			host := nopHost{}
			var zero, twenty time.Duration
			for i := 0; i < 10; i++ {
				_ = renderURL(rt, host, "https://x.test/?n=20")
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				t := time.Now()
				if err := renderURL(rt, host, "https://x.test/?n=0"); err != nil {
					b.Fatal(err)
				}
				zero += time.Since(t)
				t = time.Now()
				if err := renderURL(rt, host, "https://x.test/?n=20"); err != nil {
					b.Fatal(err)
				}
				twenty += time.Since(t)
			}
			b.StopTimer()
			b.ReportMetric(float64(twenty-zero)/float64(b.N)/20/float64(time.Microsecond), "µs/call")
		})
	}
}
