package eventbus

import (
	"strings"
	"testing"
)

// crc16 is Redis Cluster's key hash (CRC16-XMODEM), copied so the test does
// not depend on go-redis internals.
func crc16(b string) uint16 {
	var crc uint16
	for i := 0; i < len(b); i++ {
		crc ^= uint16(b[i]) << 8
		for j := 0; j < 8; j++ {
			if crc&0x8000 != 0 {
				crc = crc<<1 ^ 0x1021
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}

// clusterSlot is the slot Redis Cluster stores key in, hash tags included.
func clusterSlot(key string) uint16 {
	if s := strings.IndexByte(key, '{'); s >= 0 {
		if e := strings.IndexByte(key[s+1:], '}'); e > 0 {
			key = key[s+1 : s+1+e]
		}
	}
	return crc16(key) % 16384
}

// The mover's script reads the delayed set and writes the channel's stream
// in one call; on a cluster both keys must hash to one slot, or every move
// is refused with CROSSSLOT and no delayed event is ever delivered.
func TestRedisDelayedKey_SameSlotAsChannel(t *testing.T) {
	if got := clusterSlot("123456789"); got != 12739 {
		t.Fatalf("crc16 self-check: slot(123456789) = %d, want 12739", got)
	}
	for _, ch := range []string{"orders", "app-events", "billing_v2", "e2e-users", "x"} {
		if k, s := clusterSlot(redisDelayedKey(ch)), clusterSlot(ch); k != s {
			t.Errorf("delayed key %q hashes to slot %d, the channel %q to %d: the mover's script spans two slots", redisDelayedKey(ch), k, ch, s)
		}
	}
}
