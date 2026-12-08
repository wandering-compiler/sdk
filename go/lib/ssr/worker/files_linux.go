//go:build linux

package worker

import (
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// closeInherited closes every descriptor above stderr that is not the Go
// runtime's own — its poller (an epoll and an eventfd: anonymous inodes) and
// the cgroup CPU limit it keeps open — so a descriptor the gateway's own
// parent left without close-on-exec does not reach the worker.
func closeInherited() int {
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return 0
	}
	n := 0
	for _, e := range ents {
		fd, err := strconv.Atoi(e.Name())
		if err != nil || fd <= 2 {
			continue
		}
		target, err := os.Readlink("/proc/self/fd/" + e.Name())
		if err != nil || strings.HasPrefix(target, "anon_inode:") || strings.HasPrefix(target, "/sys/fs/cgroup/") {
			continue
		}
		if unix.Close(fd) == nil {
			n++
		}
	}
	return n
}
