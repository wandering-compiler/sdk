//go:build linux && race

package sandbox

// raceBuild: the race detector maps its shadow memory as the program
// grows, past any address-space limit, so a race build gets no RLIMIT_AS
// (tests only: no production binary is built with -race).
const raceBuild = true
