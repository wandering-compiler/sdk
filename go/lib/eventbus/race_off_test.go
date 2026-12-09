//go:build !race

package eventbus_test

// raceSlowdown: no race detector, the budgets as written (race_on_test.go).
const raceSlowdown = 1
