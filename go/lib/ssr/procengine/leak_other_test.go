//go:build unix && !linux

package procengine_test

import "testing"

func leakAnonFD(*testing.T) func() { return func() {} }

func sigioProbe() map[string]string { return map[string]string{} }
