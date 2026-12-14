//go:build race

package restgw

// raceEnabled: the race detector's instrumentation allocates, so the
// allocation pins do not hold under it.
const raceEnabled = true
