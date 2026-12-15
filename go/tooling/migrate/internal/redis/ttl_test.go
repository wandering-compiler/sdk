package redis

import "testing"

// TestRestoreTTL pins the stored-millis → RESTORE TTL argument: non-positive
// means "no expiry" (0), positive passes through in milliseconds.
func TestRestoreTTL(t *testing.T) {
	cases := []struct {
		millis int64
		want   int64
	}{
		{0, 0},
		{-5, 0},
		{1, 1},
		{1500, 1500},
	}
	for _, c := range cases {
		if got := restoreTTL(c.millis); got != c.want {
			t.Errorf("restoreTTL(%d) = %d, want %d", c.millis, got, c.want)
		}
	}
}
