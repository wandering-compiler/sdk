//go:build linux

package procengine_test

import (
	"os"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// leakAnonFD leaves an eventfd open without close-on-exec, as a gateway's
// parent might; the returned func closes it.
func leakAnonFD(t *testing.T) func() {
	t.Helper()
	fd, err := unix.Eventfd(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return func() { _ = unix.Close(fd) }
}

// sigioProbe tries to have the kernel signal the gateway when it writes to
// the worker's stdin: the owner, the signal, O_ASYNC.
func sigioProbe() map[string]string {
	out := map[string]string{}
	_, err := unix.FcntlInt(0, unix.F_SETOWN, os.Getppid())
	out["setown"] = errName(err)
	_, err = unix.FcntlInt(0, unix.F_SETSIG, int(syscall.SIGUSR1))
	out["setsig"] = errName(err)
	fl, _ := unix.FcntlInt(0, unix.F_GETFL, 0)
	_, err = unix.FcntlInt(0, unix.F_SETFL, fl|unix.O_ASYNC)
	out["setfl"] = errName(err)
	return out
}
