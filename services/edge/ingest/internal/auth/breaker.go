package auth

import (
	"sync"
	"time"
)

// Breaker is a minimal consecutive-failure circuit breaker.
//
// Its purpose here is not resilience in the usual sense — validation
// fails closed either way, so an open breaker rejects exactly the
// publishers a timeout would have rejected. What it buys is *speed of
// rejection*: with control down, every publish otherwise waits the full
// 200ms before being refused, and a reconnecting encoder retries in a
// tight loop. Open the circuit and the refusal is immediate.
type Breaker struct {
	// Now is injectable so tests do not sleep.
	Now func() time.Time

	threshold int
	cooldown  time.Duration

	mu       sync.Mutex
	failures int
	open     bool
	openedAt time.Time
}

// NewBreaker opens after threshold consecutive failures and stays open
// for cooldown.
func NewBreaker(threshold int, cooldown time.Duration) *Breaker {
	return &Breaker{
		Now:       time.Now,
		threshold: threshold,
		cooldown:  cooldown,
	}
}

// Allow reports whether a call may proceed. When the breaker is open and
// the cooldown has elapsed it allows exactly one probe and re-arms, so a
// crowd of reconnecting encoders does not all stampede a recovering
// control at once.
func (b *Breaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.open {
		return true
	}
	if b.Now().Sub(b.openedAt) < b.cooldown {
		return false
	}
	b.openedAt = b.Now()
	return true
}

// Success closes the breaker and clears the failure count.
func (b *Breaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
	b.open = false
}

// Failure records a failure, opening the breaker at the threshold.
func (b *Breaker) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	if b.failures >= b.threshold {
		b.open = true
		b.openedAt = b.Now()
	}
}
