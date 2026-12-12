// Package loadstat is the load of every w17 binary, readable by every other:
// each process samples its CPU, memory and disk use every second and puts
// the sample in a shared store under its service and instance, with a short
// lifetime (10 s), so the store always holds the live instances' current
// load and nothing of the gone ones.
//
// The store is an interface: on swarm a NATS JetStream key-value bucket
// (NATSStore); a cloud target reads its provider's metrics behind the same
// interface. A reader (View) keeps the latest sample of every instance and
// answers a service's pressure — the busiest of its CPU and memory use — as
// the extra input of an adaptive concurrency limit (package adaptive).
//
// bootstrap.Run starts the reporter when W17_LOAD_DSN names the store, so a
// binary reports its load without code of its own.
package loadstat

import (
	"bufio"
	"bytes"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Sample is one instance's load at one moment. Every share is a fraction in
// [0, 1]; a negative one is unknown (no cgroup limit to measure against).
type Sample struct {
	Service  string    `json:"service"`
	Instance string    `json:"instance"`
	CPU      float64   `json:"cpu"`
	Memory   float64   `json:"memory"`
	Disk     float64   `json:"disk"`
	At       time.Time `json:"at"`
}

// Pressure is the busier known share of CPU and memory, -1 when neither is
// known. Disk is reported but not counted: in a container it is the host's
// root filesystem, so one full host disk would throttle every limit.
func (s Sample) Pressure() float64 {
	p := -1.0
	for _, v := range []float64{s.CPU, s.Memory} {
		if v > p {
			p = v
		}
	}
	return p
}

// Sampler measures this process's container: CPU against its cgroup quota
// (or the host's CPUs), memory against its cgroup limit, disk use of one
// path's filesystem.
type Sampler struct {
	// Root is the cgroup v2 mount; default /sys/fs/cgroup.
	Root string
	// DiskPath is the path whose filesystem's use is reported; default "/".
	DiskPath string

	lastUsage time.Duration
	lastAt    time.Time
}

// Sample measures now. The first call reports CPU unknown: a share needs two
// readings.
func (s *Sampler) Sample(now time.Time) Sample {
	root := s.Root
	if root == "" {
		root = "/sys/fs/cgroup"
	}
	out := Sample{CPU: -1, Memory: -1, Disk: -1, At: now}

	if usage, ok := cpuUsage(root); ok {
		if !s.lastAt.IsZero() {
			elapsed := now.Sub(s.lastAt)
			if elapsed > 0 {
				used := float64(usage-s.lastUsage) / float64(elapsed)
				out.CPU = clamp(used / cpuCapacity(root))
			}
		}
		s.lastUsage, s.lastAt = usage, now
	}
	if cur, ok := readInt(root + "/memory.current"); ok {
		if limit, ok := readInt(root + "/memory.max"); ok && limit > 0 {
			out.Memory = clamp(float64(cur) / float64(limit))
		}
	}
	path := s.DiskPath
	if path == "" {
		path = "/"
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(path, &fs); err == nil && fs.Blocks > 0 {
		out.Disk = clamp(float64(fs.Blocks-fs.Bfree) / float64(fs.Blocks))
	}
	return out
}

// cpuUsage is the cgroup's total CPU time (cpu.stat usage_usec).
func cpuUsage(root string) (time.Duration, bool) {
	b, err := os.ReadFile(root + "/cpu.stat")
	if err != nil {
		return 0, false
	}
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), " ")
		if ok && k == "usage_usec" {
			n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				return 0, false
			}
			return time.Duration(n) * time.Microsecond, true
		}
	}
	return 0, false
}

// cpuCapacity is how many CPUs the cgroup may use: its quota (cpu.max
// "<quota> <period>"), else the CPUs the runtime sees.
func cpuCapacity(root string) float64 {
	if b, err := os.ReadFile(root + "/cpu.max"); err == nil {
		f := strings.Fields(string(b))
		if len(f) == 2 && f[0] != "max" {
			q, err1 := strconv.ParseFloat(f[0], 64)
			p, err2 := strconv.ParseFloat(f[1], 64)
			if err1 == nil && err2 == nil && q > 0 && p > 0 {
				return q / p
			}
		}
	}
	return float64(runtime.NumCPU())
}

// readInt reads a cgroup file holding one integer; "max" is no limit.
func readInt(path string) (int64, bool) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	v := strings.TrimSpace(string(b))
	if v == "max" {
		return 0, false
	}
	n, err := strconv.ParseInt(v, 10, 64)
	return n, err == nil
}

func clamp(v float64) float64 {
	switch {
	case v < 0:
		return 0
	case v > 1:
		return 1
	}
	return v
}
