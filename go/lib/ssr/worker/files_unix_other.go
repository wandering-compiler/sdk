//go:build unix && !linux

package worker

// closeInherited closes nothing where there is no /proc to list the
// descriptors: the gateway starts the worker with close-on-exec everywhere.
func closeInherited() (int, error) { return 0, nil }
