//go:build linux

package procengine

import (
	"os/exec"
	"runtime"
	"sync"
	"syscall"
)

// sysProcAttr: a process group of its own (killed as one), and SIGKILL when
// the gateway dies.
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}

func killGroup(pid int) { _ = syscall.Kill(-pid, syscall.SIGKILL) }

// The parent-death signal is sent when the THREAD that forked the worker
// exits, not the process; a Go thread can exit (a goroutine that ends
// locked to it). Workers are started from one goroutine locked to its
// thread for the process's life, so the signal comes only with the gateway.
var spawner struct {
	once sync.Once
	reqs chan spawnReq
}

type spawnReq struct {
	cmd  *exec.Cmd
	done chan error
}

func init() {
	startProcess = func(cmd *exec.Cmd) error {
		spawner.once.Do(func() {
			spawner.reqs = make(chan spawnReq)
			go func() {
				runtime.LockOSThread() // never unlocked: the thread lives as long as the process
				for r := range spawner.reqs {
					r.done <- r.cmd.Start()
				}
			}()
		})
		done := make(chan error, 1)
		spawner.reqs <- spawnReq{cmd, done}
		return <-done
	}
}
