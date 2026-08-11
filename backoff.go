package mmt

import (
	"math/rand"
	"time"
)

// backoff provides exponential backoff with a maximum cap and jitter.
type backoff struct {
	current time.Duration
	initial time.Duration
	max     time.Duration
	rng     *rand.Rand
}

// newBackoff creates a new backoff with the given initial and max delays.
func newBackoff(initial, max time.Duration) *backoff {
	return &backoff{
		current: initial,
		initial: initial,
		max:     max,
		rng:     rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Next returns the current delay and advances the backoff for the next call.
// The returned delay includes jitter: the actual wait is in the range
// [delay/2, delay) to avoid thundering herd on reconnect.
func (b *backoff) Next() time.Duration {
	delay := b.current

	b.current *= 2
	if b.current > b.max {
		b.current = b.max
	}

	// Add jitter: wait between 50% and 100% of the delay.
	jittered := delay/2 + time.Duration(b.rng.Int63n(int64(delay/2)))
	if jittered < b.initial {
		jittered = b.initial
	}
	return jittered
}

// Reset restores the backoff to its initial delay.
// Call after a successful connection to reset for the next disconnect.
func (b *backoff) Reset() {
	b.current = b.initial
}

// Current returns the current delay without advancing.
func (b *backoff) Current() time.Duration {
	return b.current
}
