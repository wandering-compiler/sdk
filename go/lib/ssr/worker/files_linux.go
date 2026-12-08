//go:build linux

package worker

import (
	"errors"
	"fmt"
	"os"
	"strconv"

	"golang.org/x/sys/unix"
)

// closeInherited closes every descriptor above stderr that was inherited
// across the exec: those are exactly the ones without close-on-exec (one
// with it would not have survived the exec), whatever they are — a file, a
// socket, an eventfd, a pidfd, a cgroup or fanotify descriptor. The Go
// runtime opens its own (its poller's epoll and eventfd, its cgroup CPU
// limit files) with close-on-exec, so they are kept by the same rule. An
// unreadable /proc/self/fd is an error: the worker cannot know what it
// holds.
func closeInherited() (int, error) {
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0, fmt.Errorf("listing the inherited descriptors: %w", err)
	}
	n := 0
	for _, e := range ents {
		fd, err := strconv.Atoi(e.Name())
		if err != nil || fd <= 2 {
			continue
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if errors.Is(err, unix.EBADF) {
			continue // the directory's own descriptor, closed already
		}
		if err != nil {
			return n, fmt.Errorf("descriptor %d: %w", fd, err)
		}
		if flags&unix.FD_CLOEXEC != 0 {
			continue
		}
		if err := unix.Close(fd); err != nil {
			return n, fmt.Errorf("closing descriptor %d: %w", fd, err)
		}
		n++
	}
	return n, nil
}
