//go:build !linux

package sandbox

import "runtime"

func apply(Limits) (Report, error) {
	return Report{Missing: []string{"every layer (" + runtime.GOOS + " has none the worker applies: a plain subprocess with an empty environment)"}}, ErrUnsupported
}

// LandlockABI is 0: Landlock is Linux's.
func LandlockABI() int { return 0 }
