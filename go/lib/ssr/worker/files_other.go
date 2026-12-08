//go:build !unix

package worker

import "os"

func prepareFiles() (*os.File, int, error) { return os.Stdout, 0, nil }
