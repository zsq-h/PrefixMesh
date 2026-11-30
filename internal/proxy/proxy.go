package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"prefixmesh/internal/metrics"
	"prefixmesh/internal/router"
)

var errTTFT = errors.New("upstream time to first token exceeded")

type Result struct {
	Body                            []byte
	ContentType                     string
	Status                          int
	Usage                           Usage
	Committed, Attempted, Retryable bool
	Err                             error
}

type Proxy struct {
	Scheduler *router.Scheduler
	Client    *http.Client
	Metrics   *metrics.Counters
	Optimized bool
}

func NewClient() *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 1024
	t.MaxIdleConnsPerHost = 256
	t.DisableCompression = true
	t.ForceAttemptHTTP2 = false
	return &http.Client{Transport: t, CheckRedirect: func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }}
}

func (p *Proxy) Forward(ctx context.Context, w http.ResponseWriter, r router.Request, policy, affinity, id string, blocks []uint64, ttft time.Duration) Result {
	last := -1
	result := Result{Status: 503, Err: errors.New("no healthy upstream")}
	for attempt := 0; attempt < 2; attempt++ {
		if ctx.Err() != nil {
			break
		}
		node := p.Scheduler.Choose(policy, affinity, blocks, last)
		if node == nil {
			break
		}
		finish, ok := node.Breaker.Acquire()
		if !ok {
			node = p.Scheduler.Choose(policy, affinity, blocks, node.ID)
			if node == nil || node.ID == last {
				break
			}
			finish, ok = node.Breaker.Acquire()
			if !ok {
				break
			}
		}
		if attempt > 0 {
			p.Metrics.Failovers.Add(1)
		}
		last = node.ID
		p.Metrics.Attempts.Add(1)
		node.Inflight.Add(1)
		node.PromptTokens.Add(int64(r.Estimate))
		result = p.attempt(ctx, w, node, r, id, ttft)
		node.Inflight.Add(-1)
		node.PromptTokens.Add(-int64(r.Estimate))
		observed := ctx.Err() == nil
		success := result.Err == nil && result.Status < 500
		finish(time.Now(), observed, success)
		if success && result.Status >= 200 && result.Status < 300 {
			p.Scheduler.Index.Add(node.ID, blocks, time.Now())
		}
		if result.Committed || !result.Retryable {
			break
		}
	}
	if !result.Committed && ctx.Err() != nil {
		result.Status = 504
		result.Err = ctx.Err()
	}
	return result
}

func (p *Proxy) attempt(parent context.Context, w http.ResponseWriter, node *router.Node, r router.Request, id string, deadline time.Duration) Result {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	started := time.Now()
	var state atomic.Int32
	timer := time.AfterFunc(deadline, func() {
		if state.CompareAndSwap(0, 2) {
			cancel(errTTFT)
		}
	})
	defer timer.Stop()
	accept := func() error {
		if !state.CompareAndSwap(0, 1) {
			return errTTFT
		}
		timer.Stop()
		return ctx.Err()
	}
	failed := func(e error, committed bool, u Usage) Result {
		code := http.StatusBadGateway
		if state.Load() == 2 || errors.Is(e, errTTFT) {
			e = errTTFT
			code = http.StatusGatewayTimeout
		}
		return Result{Status: code, Err: e, Usage: u, Committed: committed, Attempted: true, Retryable: !committed}
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, node.URL+"/v1/chat/completions", bytes.NewReader(r.Body))
	if e != nil {
		return failed(e, false, Usage{})
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", id)
	response, e := p.Client.Do(req)
	if e != nil {
		return failed(e, false, Usage{})
	}
	defer response.Body.Close()
	if response.StatusCode >= 500 {
		return failed(errors.New(response.Status), false, Usage{})
	}
	contentType := response.Header.Get("Content-Type")
	if !r.Stream || response.StatusCode != 200 {
		body, e := io.ReadAll(io.LimitReader(response.Body, (32<<20)+1))
		if e != nil {
			return failed(e, false, Usage{})
		}
		if len(body) > 32<<20 {
			return failed(errors.New("upstream response too large"), false, Usage{})
		}
		if e = accept(); e != nil {
			return failed(e, false, Usage{})
		}
		var payload struct {
			Usage Usage `json:"usage"`
		}
		_ = json.Unmarshal(body, &payload)
		return Result{Body: body, ContentType: contentType, Status: response.StatusCode, Usage: payload.Usage, Attempted: true}
	}
	if w == nil {
		return failed(errors.New("stream writer required"), false, Usage{})
	}
	usage, visible, e := stream(w, response.Body, p.Optimized, func(first bool) error {
		if e := accept(); e != nil {
			return e
		}
		if first {
			p.Metrics.FirstTokens.Add(1)
			p.Metrics.FirstTokenNS.Add(uint64(time.Since(started)))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		return nil
	})
	if e != nil {
		return failed(e, visible, usage)
	}
	return Result{Status: 200, Committed: visible, Attempted: true, Usage: usage}
}
