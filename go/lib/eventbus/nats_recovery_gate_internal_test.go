package eventbus

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

// A signal that arrives while a recovery runs is not dropped: the recovery
// runs once more when it is done, and carries the "deleted" of any signal
// since. Dropped, a recovery that looked a moment too early (the consumer
// still there) was the last one the subscription ever got.
func TestRecoveryGate_SignalDuringARunRunsItAgain(t *testing.T) {
	var g recoveryGate
	started := make(chan bool)
	release := make(chan struct{})
	var mu sync.Mutex
	var runs []bool
	done := make(chan struct{})
	run := func(deleted bool) {
		mu.Lock()
		runs = append(runs, deleted)
		n := len(runs)
		mu.Unlock()
		if n == 1 {
			started <- deleted
			<-release
			return
		}
		close(done)
	}

	g.signal(false, run) // a missed heartbeat
	if d := <-started; d {
		t.Fatal("the first run was told the consumer was deleted")
	}
	g.signal(true, run)  // the stream deleted, while the first run is still looking
	g.signal(false, run) // and its "no responders"
	close(release)
	select {
	case <-done:
	case <-time.After(30 * time.Second): // only turns the old hang into a failure
		t.Fatal("no second run: the signals that came during the first were dropped")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(runs) != 2 || !runs[1] {
		t.Fatalf("runs = %v, want a second run told the consumer was deleted", runs)
	}
}

// One run at a time: signals while a run is under way never start a second
// concurrent one.
func TestRecoveryGate_OneRunAtATime(t *testing.T) {
	var g recoveryGate
	var mu sync.Mutex
	active, peak, total := 0, 0, 0
	var wg sync.WaitGroup
	run := func(bool) {
		mu.Lock()
		active++
		total++
		if active > peak {
			peak = active
		}
		mu.Unlock()
		mu.Lock()
		active--
		mu.Unlock()
	}
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				g.signal(false, run)
			}
		}()
	}
	wg.Wait()
	for g.running.Load() {
		runtime.Gosched() // the last run finishing
	}
	mu.Lock()
	defer mu.Unlock()
	if peak != 1 || total == 0 {
		t.Fatalf("peak %d concurrent runs over %d, want exactly one at a time", peak, total)
	}
}
