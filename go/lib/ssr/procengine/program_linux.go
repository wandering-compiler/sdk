//go:build linux

package procengine

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"

	"golang.org/x/sys/unix"
)

// memfdFloor is the lowest descriptor number the memfd is kept at: exec's
// descriptor shuffling in the child (os/exec moves the child's stdio around
// low numbers) never touches it.
const memfdFloor = 100

// fromMemory copies the program into a sealed anonymous file (memfd, with
// close-on-exec, so neither a worker nor any other child of the gateway
// inherits it) and returns /proc/self/fd/N: a child executes it through its
// own copy of the descriptor, the kernel opening it before close-on-exec
// closes it. No file is written anywhere.
func fromMemory(b []byte) (*program, error) {
	fd, err := unix.MemfdCreate("w17-ssr-worker", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING|unix.MFD_EXEC)
	if errors.Is(err, unix.EINVAL) { // a kernel before 6.3 has no MFD_EXEC (every memfd is executable)
		fd, err = unix.MemfdCreate("w17-ssr-worker", unix.MFD_CLOEXEC|unix.MFD_ALLOW_SEALING)
	}
	if err != nil {
		return nil, fmt.Errorf("memfd_create: %w", err)
	}
	if hi, err := unix.FcntlInt(uintptr(fd), unix.F_DUPFD_CLOEXEC, memfdFloor); err == nil {
		_ = unix.Close(fd)
		fd = hi
	}
	f := os.NewFile(uintptr(fd), "w17-ssr-worker")
	if _, err := f.Write(b); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("writing the memfd: %w", err)
	}
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_ADD_SEALS, unix.F_SEAL_SHRINK|unix.F_SEAL_GROW|unix.F_SEAL_WRITE|unix.F_SEAL_SEAL); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("sealing the memfd: %w", err)
	}
	path := "/proc/self/fd/" + strconv.Itoa(fd)
	if _, err := os.Stat(path); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("no /proc to execute it from: %w", err)
	}
	return &program{path: path, close: func() { _ = f.Close() }}, nil
}

// elfMachine is the ELF e_machine of each architecture a gateway is built
// for.
var elfMachine = map[string]uint16{"amd64": 62, "arm64": 183, "386": 3, "arm": 40, "riscv64": 243, "ppc64le": 21, "s390x": 22, "loong64": 258}

// checkMachine refuses an embedded program that is not a 64-bit ELF for
// this architecture (a worker built for the wrong image).
func checkMachine(b []byte) error {
	if len(b) < 20 || string(b[:4]) != "\x7fELF" {
		return errors.New("the embedded render worker is not a Linux (ELF) program: build lib/ssr/cmd/w17-ssr-worker with GOOS=linux")
	}
	got := binary.LittleEndian.Uint16(b[18:20])
	if want, ok := elfMachine[runtime.GOARCH]; ok && got != want {
		name := "machine " + strconv.Itoa(int(got))
		for a, m := range elfMachine {
			if m == got {
				name = a
			}
		}
		return fmt.Errorf("the embedded render worker is built for %s, this gateway runs on %s: build lib/ssr/cmd/w17-ssr-worker with GOARCH=%s", name, runtime.GOARCH, runtime.GOARCH)
	}
	return nil
}
