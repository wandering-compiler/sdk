//go:build race

package wire

// allocSlack: the race detector's instrumentation allocates more.
const allocSlack = 8
