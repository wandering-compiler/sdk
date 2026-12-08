//go:build unix

package worker

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// prepareFiles closes what the worker inherited past stdin, stdout and
// stderr, and moves the protocol's output to a descriptor of its own: fd 1
// becomes a copy of stderr, so a stray write to stdout cannot forge a frame.
func prepareFiles() (out *os.File, closed int, err error) {
	closed, err = closeInherited()
	if err != nil {
		return nil, closed, err
	}
	fd, err := unix.FcntlInt(1, unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return nil, closed, fmt.Errorf("moving the protocol off stdout: %w", err)
	}
	if err := unix.Dup2(2, 1); err != nil {
		return nil, closed, fmt.Errorf("pointing stdout at stderr: %w", err)
	}
	return os.NewFile(uintptr(fd), "ssr-protocol"), closed, nil
}
