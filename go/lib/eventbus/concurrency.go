package eventbus

import "context"

// channelConcurrency is how many deliveries a subscription of channel may run
// its handler for at once: the channel's ChannelConcurrency entry, or 1 —
// one after another, the behaviour before the option existed — when the entry
// is missing, zero, one or negative.
func channelConcurrency(m map[string]int, channel string) int {
	if n := m[channel]; n > 1 {
		return n
	}
	return 1
}

// acquireSlots takes between one and limit slots of sem: it waits for the first
// (or for ctx to end, returning 0) and then takes whatever else is free at
// once, up to limit. The caller gives back every slot it does not hand to a
// delivery.
func acquireSlots(ctx context.Context, sem chan struct{}, limit int) int {
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		return 0
	}
	n := 1
	for n < limit {
		select {
		case sem <- struct{}{}:
			n++
		default:
			return n
		}
	}
	return n
}

// releaseSlots gives back n slots of sem.
func releaseSlots(sem chan struct{}, n int) {
	for ; n > 0; n-- {
		<-sem
	}
}
