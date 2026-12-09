//go:build race

package eventbus_test

// raceSlowdown stretches the embedded-broker suites' wall-clock budgets under
// the race detector, which slows every goroutine several times over on a
// loaded CI runner. A condition met in time still returns at once.
const raceSlowdown = 5
