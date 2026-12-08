package procengine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// program is the worker program the processes are started from.
type program struct {
	path  string
	close func()
}

// errNoWorker: no worker program was given.
var errNoWorker = errors.New("no worker program: a gateway embeds lib/ssr/cmd/w17-ssr-worker (Options.Worker), or names one (Options.WorkerPath, " + EnvWorker + ")")

// program returns the path the processes are started from: a named file,
// or the embedded program in memory (Linux) or in a private temporary
// directory. Made once.
func (e *Engine) program() (string, error) {
	e.progOnce.Do(func() {
		o := e.options()
		path := o.WorkerPath
		if path == "" {
			path = os.Getenv(EnvWorker)
		}
		switch {
		case path != "":
			e.prog = &program{path: path, close: func() {}}
		case len(o.Worker) == 0:
			e.progErr = &StartError{Kind: kindProgram, Message: errNoWorker.Error(), err: errNoWorker}
		default:
			if err := checkMachine(o.Worker); err != nil {
				e.progErr = &StartError{Kind: kindProgram, Message: err.Error(), err: err}
				return
			}
			p, err := fromMemory(o.Worker)
			if err != nil {
				o.Logf("ssr: the render worker cannot start from memory (%v): writing it to a private temporary directory", err)
				p, err = toTempFile(o.Worker)
			}
			if err != nil {
				e.progErr = &StartError{Kind: kindProgram, Message: err.Error(), err: err}
				return
			}
			e.prog = p
		}
	})
	if e.progErr != nil {
		return "", e.progErr
	}
	return e.prog.path, nil
}

// toTempFile writes the program to a new private directory (0700), as a
// file only its owner may read and run; close removes both.
func toTempFile(b []byte) (*program, error) {
	dir, err := os.MkdirTemp(tempDir(), "w17-ssr-program-")
	if err != nil {
		return nil, err
	}
	name := "w17-ssr-worker"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, b, 0o500); err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("writing the render worker: %w", err)
	}
	return &program{path: path, close: func() { _ = os.RemoveAll(dir) }}, nil
}
