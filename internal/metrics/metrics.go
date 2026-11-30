package metrics

import (
	"fmt"
	"net/http"
	"runtime/metrics"
	"sync/atomic"

	"prefixmesh/internal/router"
)

type Counters struct {
	Requests, Attempts, Failovers, FirstTokens, FirstTokenNS, RedisFallback, CacheHits, CacheShared atomic.Uint64
}

func (c *Counters) Handler(s *router.Scheduler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		for _, v := range []struct {
			name  string
			value uint64
		}{
			{"requests_total", c.Requests.Load()}, {"upstream_attempts_total", c.Attempts.Load()},
			{"failovers_total", c.Failovers.Load()}, {"first_tokens_total", c.FirstTokens.Load()},
			{"first_token_seconds_sum_ns", c.FirstTokenNS.Load()}, {"redis_fallback_total", c.RedisFallback.Load()},
			{"cache_hits_total", c.CacheHits.Load()}, {"cache_shared_total", c.CacheShared.Load()},
		} {
			fmt.Fprintf(w, "prefixmesh_%s %d\n", v.name, v.value)
		}
		for _, node := range s.Nodes {
			fmt.Fprintf(w, "prefixmesh_inflight{node=%q} %d\nprefixmesh_inflight_prompt_tokens{node=%q} %d\nprefixmesh_breaker_state{node=%q} %d\n", node.URL, node.Inflight.Load(), node.URL, node.PromptTokens.Load(), node.URL, node.Breaker.State())
			if p := node.Telemetry.Load(); p != nil {
				fmt.Fprintf(w, "prefixmesh_upstream_running{node=%q} %d\nprefixmesh_upstream_waiting{node=%q} %d\nprefixmesh_upstream_kv_usage{node=%q} %g\n", node.URL, p.Running, node.URL, p.Waiting, node.URL, p.KV)
			}
		}
		samples := []metrics.Sample{{Name: "/sched/pauses/total/gc:seconds"}}
		metrics.Read(samples)
		if samples[0].Value.Kind() == metrics.KindFloat64Histogram {
			h := samples[0].Value.Float64Histogram()
			var total uint64
			for i, n := range h.Counts {
				total += n
				fmt.Fprintf(w, "prefixmesh_gc_pause_seconds_bucket{le=%q} %d\n", fmt.Sprint(h.Buckets[i+1]), total)
			}
			fmt.Fprintf(w, "prefixmesh_gc_pause_seconds_count %d\n", total)
		}
	}
}
