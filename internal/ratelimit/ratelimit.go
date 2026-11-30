package ratelimit

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"prefixmesh/internal/metrics"
	"prefixmesh/scripts/lua"
)

var reserve = redis.NewScript(lua.Reserve)
var settle = redis.NewScript(lua.Settle)

func Preload(ctx context.Context, client *redis.Client) {
	_, _ = reserve.Load(ctx, client).Result()
	_, _ = settle.Load(ctx, client).Result()
}

type bucket struct {
	rpm, tpm float64
	updated  time.Time
}

type Reservation struct {
	keys          []string
	debit         int
	tenant        string
	redisReserved bool
}

type Limiter struct {
	Redis    *redis.Client
	RPM, TPM int
	Metrics  *metrics.Counters
	mu       sync.Mutex
	local    map[string]bucket
	sweep    time.Time
}

func (l *Limiter) Reserve(ctx context.Context, tenant string, debit int) (Reservation, int, error) {
	r := Reservation{debit: debit, tenant: tenant}
	if err := ctx.Err(); err != nil {
		return r, 0, err
	}
	// One local reservation covers either path. A Redis timeout cannot reopen
	// a full local bucket while other requests are spending the Redis quota.
	if retry := l.reserveLocal(tenant, debit); retry > 0 {
		return r, retry, nil
	}
	hash := sha256.Sum256([]byte(tenant))
	base := fmt.Sprintf("prefixmesh:rl:{%x}", hash)
	r.keys = []string{base + ":bucket", base + ":" + rand.Text()}
	span, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	values, e := reserve.Run(span, l.Redis, r.keys, l.RPM, l.TPM, debit).Int64Slice()
	cancel()
	if e == nil && len(values) == 2 {
		r.redisReserved = values[0] == 1
		if !r.redisReserved {
			l.adjustLocal(r, 0, true)
		}
		return r, int(values[1]), nil
	}
	if ctx.Err() != nil {
		l.adjustLocal(r, 0, true)
		return r, 0, ctx.Err()
	}
	l.Metrics.RedisFallback.Add(1)
	return r, 0, nil
}

func (l *Limiter) reserveLocal(tenant string, debit int) int {
	if debit > l.TPM {
		return 60
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	if l.local == nil {
		l.local = make(map[string]bucket)
	}
	if now.After(l.sweep) {
		for key, b := range l.local {
			if now.Sub(b.updated) > 5*time.Minute {
				delete(l.local, key)
			}
		}
		l.sweep = now.Add(time.Minute)
	}
	if _, ok := l.local[tenant]; !ok && len(l.local) >= 10000 {
		return 60
	}
	b := l.refill(tenant, now)
	if b.rpm < 1 || b.tpm < float64(debit) {
		retry := max((1-b.rpm)/float64(l.RPM), (float64(debit)-b.tpm)/float64(l.TPM))
		return max(1, int(math.Ceil(retry*60)))
	}
	b.rpm--
	b.tpm -= float64(debit)
	l.local[tenant] = b
	return 0
}

func (l *Limiter) refill(tenant string, now time.Time) bucket {
	b, ok := l.local[tenant]
	if !ok {
		return bucket{float64(l.RPM), float64(l.TPM), now}
	}
	windows := now.Sub(b.updated).Minutes()
	return bucket{min(float64(l.RPM), b.rpm+windows*float64(l.RPM)), min(float64(l.TPM), b.tpm+windows*float64(l.TPM)), now}
}

func (l *Limiter) adjustLocal(r Reservation, actual int, refundRequest bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.refill(r.tenant, time.Now())
	if refundRequest {
		b.rpm = min(float64(l.RPM), b.rpm+1)
	}
	b.tpm = max(-0.1*float64(l.TPM), min(float64(l.TPM), b.tpm+float64(r.debit-actual)))
	l.local[r.tenant] = b
}

func (l *Limiter) Settle(ctx context.Context, r Reservation, actual int) error {
	l.adjustLocal(r, actual, false)
	if !r.redisReserved {
		return nil
	}
	span, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	return settle.Run(span, l.Redis, r.keys, l.RPM, l.TPM, actual).Err()
}
