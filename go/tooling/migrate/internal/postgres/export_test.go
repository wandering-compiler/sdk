package postgres

import (
	"context"
	"time"
)

// SearchPathForTest reads the applier session's search_path, so a test can
// prove an operation left the session's settings as it found them.
func SearchPathForTest(ctx context.Context, a *Applier) (string, error) {
	var sp string
	err := a.conn.QueryRow(ctx, "SHOW search_path").Scan(&sp)
	return sp, err
}

// SetCheckLimitsForTest replaces the temp_file_limit and work_mem a check
// runs under, until the returned func restores them.
func SetCheckLimitsForTest(tempFileLimit, workMem string) func() {
	t, w := checkTempFileLimit, checkWorkMem
	checkTempFileLimit, checkWorkMem = tempFileLimit, workMem
	return func() { checkTempFileLimit, checkWorkMem = t, w }
}

// SplitStatementsForTest splits a skirt the way the applier does, so a test
// can run it the way an applier without the resume cursor (sdk af86452, the
// one released with the skirt flood) ran it: every statement, in order, in
// autocommit, recording nothing.
var SplitStatementsForTest = splitStatements

// SessionSettingForTest reads one server setting as the applier's session
// sees it (pg_settings.setting: raw units, e.g. ms for tcp_user_timeout).
func SessionSettingForTest(ctx context.Context, a *Applier, name string) (string, error) {
	var v string
	err := a.conn.QueryRow(ctx, "SELECT setting FROM pg_settings WHERE name = $1", name).Scan(&v)
	return v, err
}

// RunLockSeenThroughForTest returns the run lock rl, asked over other's
// connection: what a transaction-mode pooler does to the lock's session,
// which hands each statement to whichever server connection is free.
func RunLockSeenThroughForTest(rl interface{}, other *Applier) interface {
	Check(context.Context) error
} {
	l := rl.(*runLock)
	return &runLock{a: other, pid: l.pid}
}

// CompletesAPendingRowForTest is completesAPendingRow, so a test can feed it
// the served (decorated) shape of a skirt.
var CompletesAPendingRowForTest = completesAPendingRow

// SetSeedLockTimeoutForTest replaces the per-row lock wait a seed allows,
// until the returned func restores it.
func SetSeedLockTimeoutForTest(d time.Duration) func() {
	prev := seedLockTimeout
	seedLockTimeout = d
	return func() { seedLockTimeout = prev }
}
