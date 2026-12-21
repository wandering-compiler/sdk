package adaptive

import "time"

// DoneTook settles t as if the call had taken rtt: the tests decide what
// latency the limiter sees instead of measuring a sleep, which a loaded
// machine stretches past any tolerance.
func DoneTook(t *Token, rtt time.Duration, err error) {
	if t == nil || t.settled {
		return
	}
	t.settled = true
	t.l.done(rtt, err, t.inUse)
}
