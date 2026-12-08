//go:build !linux

package procengine

import "errors"

// fromMemory is Linux's: elsewhere the program goes to a temporary file.
func fromMemory([]byte) (*program, error) {
	return nil, errors.New("memfd is Linux's")
}

// checkMachine checks nothing outside Linux: a wrong program fails to
// start, and says so.
func checkMachine([]byte) error { return nil }
