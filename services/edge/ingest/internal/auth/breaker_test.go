package auth

import (
	"testing"
	"time"
)

func TestBreakerOpensAfterThreshold(t *testing.T) {
	b := NewBreaker(3, time.Minute)

	for i := 0; i < 2; i++ {
		b.Failure()
		if !b.Allow() {
			t.Fatalf("breaker opened after %d failures, threshold is 3", i+1)
		}
	}

	b.Failure()
	if b.Allow() {
		t.Fatal("breaker still closed after 3 failures")
	}
}

func TestBreakerResetsOnSuccess(t *testing.T) {
	b := NewBreaker(3, time.Minute)
	b.Failure()
	b.Failure()
	b.Success()
	b.Failure()
	b.Failure()

	if !b.Allow() {
		t.Fatal("a success did not reset the failure count")
	}
}

func TestBreakerHalfOpensAfterCooldown(t *testing.T) {
	now := time.Now()
	b := NewBreaker(1, 30*time.Second)
	b.Now = func() time.Time { return now }

	b.Failure()
	if b.Allow() {
		t.Fatal("breaker should be open")
	}

	now = now.Add(29 * time.Second)
	if b.Allow() {
		t.Fatal("breaker opened early")
	}

	now = now.Add(2 * time.Second)
	if !b.Allow() {
		t.Fatal("breaker did not half-open after the cooldown")
	}

	// Only one probe per cooldown: the half-open call re-arms the timer,
	// so a flood of publishers does not all get through at once.
	if b.Allow() {
		t.Fatal("breaker allowed a second probe in the same cooldown")
	}
}
