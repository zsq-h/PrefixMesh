package cache

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"prefixmesh/internal/metrics"
	"prefixmesh/internal/proxy"
)

type Cache struct {
	Redis        *redis.Client
	Metrics      *metrics.Counters
	TTL, Timeout time.Duration
	mu           sync.Mutex
	active       map[string]*singleflight.Group
}
type answer struct {
	Result proxy.Result
	Cached bool
}

func (c *Cache) Fetch(ctx context.Context, key string, load func(context.Context) proxy.Result,
	transferReservation func(), settleOwner func(proxy.Result),
) (proxy.Result, error) {
	key = "prefixmesh:cache:" + key
	if r, ok := c.get(ctx, key); ok {
		c.Metrics.CacheHits.Add(1)
		return r, nil
	}
	c.mu.Lock()
	if c.active == nil {
		c.active = make(map[string]*singleflight.Group)
	}
	group, existing := c.active[key]
	if !existing {
		group = new(singleflight.Group)
		c.active[key] = group
		transferReservation()
	}
	ch := group.DoChan(key, func() (any, error) {
		defer func() {
			c.mu.Lock()
			delete(c.active, key)
			c.mu.Unlock()
		}()
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.Timeout)
		defer cancel()
		if r, ok := c.get(work, key); ok {
			settleOwner(proxy.Result{})
			return answer{Result: r, Cached: true}, nil
		}
		r := load(work)
		if r.Err == nil && r.Status == 200 && len(r.Body) <= 4<<20 {
			if data, e := json.Marshal(r); e == nil {
				ttl := c.TTL + time.Duration(float64(c.TTL)*(rand.Float64()*.2-.1))
				span, cancel := context.WithTimeout(work, 50*time.Millisecond)
				_ = c.Redis.Set(span, key, data, ttl).Err()
				cancel()
			}
		}
		settleOwner(r)
		return answer{Result: r}, nil
	})
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return proxy.Result{}, ctx.Err()
	case result := <-ch:
		if ctx.Err() != nil {
			return proxy.Result{}, ctx.Err()
		}
		value := result.Val.(answer)
		if value.Cached {
			c.Metrics.CacheHits.Add(1)
		}
		if existing && !value.Cached {
			c.Metrics.CacheShared.Add(1)
		}
		return value.Result, nil
	}
}

func (c *Cache) get(ctx context.Context, key string) (proxy.Result, bool) {
	span, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	value, e := c.Redis.Get(span, key).Bytes()
	var result proxy.Result
	if e != nil || json.Unmarshal(value, &result) != nil || result.Status != 200 {
		return proxy.Result{}, false
	}
	return result, true
}
