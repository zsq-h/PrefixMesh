package resilience

import (
	"sync"
	"time"
)

type bucket struct {
	second        int64
	total, failed int
}
type ticket struct {
	generation uint64
	trial      bool
}
type Breaker struct {
	mu                                      sync.Mutex
	buckets                                 [10]bucket
	consecutive, probes, pending, successes int
	state                                   int
	opened                                  time.Time
	generation                              uint64
}

func (b *Breaker) Probe(now time.Time, healthy bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state != 1 || now.Sub(b.opened) < 5*time.Second {
		return
	}
	if !healthy {
		b.probes = 0
		return
	}
	b.probes++
	if b.probes == 2 {
		b.state = 2
		b.pending = 0
		b.successes = 0
		b.generation++
	}
}

func (b *Breaker) Available() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == 0 || (b.state == 2 && b.pending+b.successes < 2)
}

func (b *Breaker) Acquire() (func(time.Time, bool, bool), bool) {
	b.mu.Lock()
	if b.state == 1 || (b.state == 2 && b.pending+b.successes >= 2) {
		b.mu.Unlock()
		return nil, false
	}
	t := ticket{b.generation, b.state == 2}
	if t.trial {
		b.pending++
	}
	b.mu.Unlock()
	return func(now time.Time, observed, success bool) { b.finish(t, now, observed, success) }, true
}

func (b *Breaker) open(now time.Time) {
	b.state = 1
	b.opened = now
	b.probes = 0
	b.generation++
}

func (b *Breaker) finish(t ticket, now time.Time, observed, success bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if t.generation != b.generation {
		return
	}
	if t.trial {
		b.pending--
		if !observed {
			return
		}
		if !success {
			b.open(now)
			return
		}
		b.successes++
		if b.successes == 2 {
			b.state = 0
			b.consecutive = 0
			b.buckets = [10]bucket{}
			b.generation++
		}
		return
	}
	if !observed {
		return
	}
	second := now.Unix()
	slot := &b.buckets[second%10]
	if slot.second != second {
		*slot = bucket{second: second}
	}
	slot.total++
	if success {
		b.consecutive = 0
	} else {
		slot.failed++
		b.consecutive++
	}
	total, failed := 0, 0
	for _, s := range b.buckets {
		if second-s.second >= 0 && second-s.second < 10 {
			total += s.total
			failed += s.failed
		}
	}
	if b.consecutive >= 3 || (total >= 5 && failed*2 >= total) {
		b.open(now)
	}
}

func (b *Breaker) State() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}
