# Load vectors

What every SDK's load reporter writes, in data: a Go binary (`go/lib/loadstat`)
and a Python, TypeScript or Rust business tier report into the same NATS
key-value bucket, and the Go views read them all.

`vectors.json`:

- `env`, `bucket`, `ttl_seconds`, `interval_seconds`,
  `replica_lag_saturated_seconds`: the constants.
- `stream`: the bucket's JetStream stream, in the API's own field names —
  what nats.go's `CreateOrUpdateKeyValue` makes of loadstat's bucket. An SDK
  that reports first creates exactly this, so the Go binaries open and update
  it unchanged.
- `samples`: a sample (`at_unix_nano` is its time), its JSON as Go's
  `json.Marshal` writes it (compared byte for byte), its key
  (`<service>.<instance>`, one `_` per character a key does not allow) and its
  pressure.
- `decode`: JSON another binary may write (another zone's offset, another
  field order, an unknown field, no database fields) and the sample and
  pressure read from it.
- `sampler`: cgroup v2 files (`cpu.stat`, `cpu.max`, `memory.current`,
  `memory.max`) before (`first`) and at a reading `elapsed_ns` later, and the
  CPU and memory shares measured. `cpu_cpus` is the CPUs used when there is
  no quota: the share is that over the CPUs the process may run on, clamped
  to 1. Without `first` the reading is the first one, whose CPU is unknown
  (-1).

Go reads them in `go/lib/loadstat/vectors_test.go` (and checks `stream`
against the bucket an embedded NATS server reports); Python, TypeScript and
Rust in their own tests. A change of the encoding is a change here first.
