package resilience

import (
	"testing"
	"time"
)

func TestSlidingWindowAndHalfOpen(t *testing.T) {
	var b Breaker
	now := time.Now()
	for _, success := range []bool{false, true, false, true, false} {
		end, ok := b.Acquire()
		if !ok {
			t.Fatal("opened before threshold")
		}
		end(now, true, success)
	}
	if b.Available() || b.State() != 1 {
		t.Fatal("did not open")
	}
	now = now.Add(5 * time.Second)
	b.Probe(now, true)
	b.Probe(now.Add(time.Second), false)
	b.Probe(now.Add(2*time.Second), true)
	if b.Available() {
		t.Fatal("a failed health check must reset the probe streak")
	}
	b.Probe(now.Add(3*time.Second), true)
	a, ok := b.Acquire()
	if !ok {
		t.Fatal("first trial denied")
	}
	c, ok := b.Acquire()
	if !ok || b.Available() {
		t.Fatal("trial concurrency incorrect")
	}
	a(now, true, true)
	if b.Available() {
		t.Fatal("extra trial admitted")
	}
	c(now, true, true)
	if !b.Available() || b.State() != 0 {
		t.Fatal("did not close")
	}
}
