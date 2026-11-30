package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"prefixmesh/internal/agent"
	"prefixmesh/internal/cache"
	"prefixmesh/internal/config"
	"prefixmesh/internal/metrics"
	"prefixmesh/internal/proxy"
	"prefixmesh/internal/ratelimit"
	"prefixmesh/internal/router"
	"prefixmesh/internal/telemetry"
)

type gateway struct {
	cfg     config.Config
	proxy   *proxy.Proxy
	limiter *ratelimit.Limiter
	cache   *cache.Cache
	tokens  cache.Tokens
	agents  agent.Store
	redis   *redis.Client
}

var identity = regexp.MustCompile("^[A-Za-z0-9_.:/-]{1,128}$")
var uuid = regexp.MustCompile("^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

func main() {
	cfg, e := config.Load()
	if e != nil {
		log.Fatal(e)
	}
	if !router.ValidPolicy(cfg.Policy) {
		log.Fatal("invalid default router policy")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	db, e := pgxpool.New(ctx, cfg.Database)
	if e != nil {
		log.Fatal(e)
	}
	defer db.Close()
	client := redis.NewClient(&redis.Options{
		Addr: cfg.Redis, ContextTimeoutEnabled: true, MaxRetries: -1,
		DialTimeout: 50 * time.Millisecond, ReadTimeout: 50 * time.Millisecond, WriteTimeout: 50 * time.Millisecond,
		PoolSize: 128, MinIdleConns: 32, MaxActiveConns: 128,
	})
	defer client.Close()
	if os.Getenv("PREFIXMESH_PROFILE_MUTEX") == "1" {
		runtime.SetMutexProfileFraction(1)
	}
	preload, stopPreload := context.WithTimeout(ctx, 50*time.Millisecond)
	ratelimit.Preload(preload, client)
	stopPreload()
	counters := new(metrics.Counters)
	optimized := cfg.Path == "v1_optimized"
	index := router.NewIndex(cfg.IndexCapacity, cfg.IndexTTL, !optimized)
	schedule := router.NewScheduler(cfg.Nodes, index, cfg.Alpha, cfg.Beta, cfg.Gamma, cfg.Soft, cfg.Hard, cfg.OverloadGap)
	if e = telemetry.Start(ctx, schedule.Nodes, cfg.ScrapeInterval); e != nil {
		log.Fatal(e)
	}
	g := gateway{cfg: cfg, proxy: &proxy.Proxy{Scheduler: schedule, Client: proxy.NewClient(), Metrics: counters, Optimized: optimized},
		limiter: &ratelimit.Limiter{Redis: client, RPM: cfg.RPM, TPM: cfg.TPM, Metrics: counters},
		cache:   &cache.Cache{Redis: client, Metrics: counters, TTL: cfg.CacheTTL, Timeout: cfg.UpstreamTimeout},
		agents:  agent.Store{DB: db}, redis: client,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", g.chat)
	mux.HandleFunc("POST /v1/agent/runs", g.create)
	mux.HandleFunc("GET /v1/agent/runs/{id}", g.get)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	admin := http.NewServeMux()
	admin.HandleFunc("GET /metrics", counters.Handler(schedule))
	admin.HandleFunc("POST /admin/reset_index", func(w http.ResponseWriter, r *http.Request) {
		for _, n := range schedule.Nodes {
			index.Clear(n.ID)
		}
		w.WriteHeader(204)
	})
	admin.HandleFunc("GET /debug/pprof/", pprof.Index)
	admin.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	admin.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	admin.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	admin.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	servers := []*http.Server{
		{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 90 * time.Second},
		{Addr: cfg.Admin, Handler: admin, ReadHeaderTimeout: 5 * time.Second},
	}
	failures := make(chan error, len(servers))
	for _, s := range servers {
		go func() { failures <- s.ListenAndServe() }()
	}
	slog.Info("gateway ready", "listen", cfg.Listen, "admin", cfg.Admin, "routing", cfg.Policy, "proxy", cfg.Path)
	select {
	case <-ctx.Done():
	case e = <-failures:
		if !errors.Is(e, http.ErrServerClosed) {
			slog.Error("gateway listener failed", "error", e)
		}
	}
	grace, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, s := range servers {
		if s.Shutdown(grace) != nil {
			_ = s.Close()
		}
	}
	if e != nil && !errors.Is(e, http.ErrServerClosed) {
		os.Exit(1)
	}
}

func apiError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": message}})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func tenantOf(r *http.Request) string {
	if tenant := r.Header.Get("X-Tenant-ID"); tenant != "" {
		return tenant
	}
	return "default"
}
func (g *gateway) chat(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	id := r.Header.Get("X-Request-ID")
	if !identity.MatchString(id) {
		id = rand.Text()
	}
	w.Header().Set("X-Request-ID", id)
	g.proxy.Metrics.Requests.Add(1)
	tenant := tenantOf(r)
	if !identity.MatchString(tenant) {
		apiError(w, 400, "invalid tenant")
		return
	}
	policy := r.Header.Get("X-Router-Policy")
	if policy == "" {
		policy = g.cfg.Policy
	}
	if !router.ValidPolicy(policy) {
		apiError(w, 400, "invalid router policy")
		return
	}
	ttft := g.cfg.TTFT
	if value := r.Header.Get("X-TTFT-Timeout-Ms"); value != "" {
		ms, e := strconv.Atoi(value)
		if e != nil || ms < 1 || int64(ms) > g.cfg.UpstreamTimeout.Milliseconds() {
			apiError(w, 400, "invalid TTFT timeout")
			return
		}
		ttft = time.Duration(ms) * time.Millisecond
	}
	raw, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if e != nil {
		apiError(w, 413, "cannot read request body")
		return
	}
	request, e := router.Canonicalize(raw)
	if e != nil {
		apiError(w, 400, e.Error())
		return
	}
	requestTimeout := g.cfg.UpstreamTimeout
	if value := r.Header.Get("X-Request-Timeout-Ms"); value != "" {
		ms, err := strconv.ParseInt(value, 10, 64)
		if err != nil || ms < 1 || ms > requestTimeout.Milliseconds() {
			apiError(w, 400, "invalid request timeout")
			return
		}
		requestTimeout = time.Duration(ms) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	debit := request.Estimate + request.MaxTokens
	reservation, retry, e := g.limiter.Reserve(ctx, tenant, debit)
	if e != nil {
		apiError(w, 504, "request deadline exceeded")
		return
	}
	if retry > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retry))
		apiError(w, 429, "tenant RPM or TPM limit exceeded")
		return
	}
	actual := 0
	settle := func(tokens int) {
		settleCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 50*time.Millisecond)
		defer stop()
		if err := g.limiter.Settle(settleCtx, reservation, tokens); err != nil {
			slog.Warn("token settlement failed", "request_id", id, "error", err)
		}
	}
	ownsReservation := true
	defer func() {
		if ownsReservation {
			settle(actual)
		}
	}()
	var blocks []uint64
	if policy == "consistent_hash" || policy == "prefix_mesh" {
		if g.cfg.Hash == "exact_tokens" && policy == "prefix_mesh" {
			var ids []uint32
			ids, e = g.tokens.Fetch(ctx, router.CacheKey(tenant, request.Prefix), func(work context.Context) ([]uint32, error) {
				for _, node := range g.proxy.Scheduler.Nodes {
					if !node.Breaker.Available() {
						continue
					}
					span, stop := context.WithTimeout(work, 800*time.Millisecond)
					ids, e := router.Tokenize(span, g.proxy.Client, node.URL, request)
					stop()
					if e == nil {
						return ids, nil
					}
				}
				return nil, errors.New("no available chat tokenizer")
			})
			if e != nil {
				apiError(w, 503, e.Error())
				return
			}
			blocks = router.TokenBlocks(ids)
		} else {
			blocks = router.Blocks(request.Prefix, 64)
		}
	}
	affinity := r.Header.Get("X-Session-ID")
	if affinity != "" {
		affinity = tenant + "/" + affinity
	}
	w.Header().Set("Server-Timing", fmt.Sprintf("prefixmesh_ingress;dur=%.3f", float64(time.Since(start))/float64(time.Millisecond)))
	var result proxy.Result
	if request.Cacheable && r.Header.Get("X-Cache-Policy") == "enable" {
		key := router.CacheKey(tenant, request.Body)
		result, e = g.cache.Fetch(ctx, key, func(work context.Context) proxy.Result {
			return g.proxy.Forward(work, nil, request, policy, affinity, id, blocks, ttft)
		}, func() {
			ownsReservation = false
		}, func(origin proxy.Result) {
			settle(usedTokens(origin, debit))
		})
		if e != nil {
			apiError(w, 504, "cache waiter deadline exceeded")
			return
		}
	} else {
		result = g.proxy.Forward(ctx, w, request, policy, affinity, id, blocks, ttft)
		actual = usedTokens(result, debit)
	}
	if result.Err != nil {
		if ctx.Err() == nil {
			slog.Warn("upstream request failed", "request_id", id, "status", result.Status, "committed", result.Committed, "error", result.Err)
		}
		if !result.Committed {
			apiError(w, result.Status, result.Err.Error())
		}
		return
	}
	if result.Committed {
		return
	}
	contentType := result.ContentType
	if contentType == "" {
		contentType = "application/json"
	}
	w.Header().Set("Content-Type", contentType)
	w.WriteHeader(result.Status)
	_, _ = w.Write(result.Body)
}

func usedTokens(result proxy.Result, debit int) int {
	actual := max(0, result.Usage.Total, result.Usage.Prompt+result.Usage.Completion)
	if actual == 0 && result.Attempted && (result.Err != nil || result.Status == 200) {
		return debit
	}
	return actual
}

func (g *gateway) create(w http.ResponseWriter, r *http.Request) {
	tenant, key := tenantOf(r), r.Header.Get("Idempotency-Key")
	if !identity.MatchString(tenant) || !identity.MatchString(key) {
		apiError(w, 400, "valid tenant and Idempotency-Key required")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	d.DisallowUnknownFields()
	var in agent.RunRequest
	if d.Decode(&in) != nil || d.Decode(new(any)) != io.EOF || strings.TrimSpace(in.Model) == "" || len(in.Messages) == 0 {
		apiError(w, 400, "invalid agent request")
		return
	}
	for _, raw := range in.Messages {
		var m struct {
			Role string `json:"role"`
		}
		if json.Unmarshal(raw, &m) != nil || m.Role == "" {
			apiError(w, 400, "invalid message")
			return
		}
	}
	if in.MaxTurns == 0 {
		in.MaxTurns = 8
	}
	if in.MaxTokens == 0 {
		in.MaxTokens = 512
	}
	if in.MaxTurns < 1 || in.MaxTurns > 32 || in.MaxTokens < 1 || in.MaxTokens > 8192 {
		apiError(w, 400, "invalid turn or output limit")
		return
	}
	if !agent.ValidToolSequence(in.ToolSequence, in.MaxTurns) {
		apiError(w, 400, "invalid tool sequence or insufficient turns for final answer")
		return
	}
	data, e := json.Marshal(in)
	if e != nil {
		apiError(w, 400, "cannot serialize agent request")
		return
	}
	var normalized any
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber()
	if e = decoder.Decode(&normalized); e == nil {
		data, e = json.Marshal(normalized)
	}
	if e != nil {
		apiError(w, 400, "cannot canonicalize agent request")
		return
	}
	id, e := g.agents.Create(ctx, tenant, key, data)
	if errors.Is(e, agent.ErrConflict) {
		apiError(w, 409, e.Error())
		return
	}
	if e != nil {
		slog.Error("create agent run", "error", e)
		apiError(w, 503, "agent store unavailable")
		return
	}
	enqueue, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	_ = agent.Publish(enqueue, g.redis, id)
	stop()
	w.Header().Set("Location", "/v1/agent/runs/"+id)
	writeJSON(w, http.StatusAccepted, map[string]string{"run_id": id})
}

func (g *gateway) get(w http.ResponseWriter, r *http.Request) {
	id, tenant := r.PathValue("id"), tenantOf(r)
	if !uuid.MatchString(id) || !identity.MatchString(tenant) {
		apiError(w, 400, "invalid agent run ID or tenant")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	run, e := g.agents.Get(ctx, tenant, id)
	if errors.Is(e, pgx.ErrNoRows) {
		apiError(w, 404, "agent run not found")
		return
	}
	if e != nil {
		apiError(w, 503, "agent store unavailable")
		return
	}
	writeJSON(w, 200, run)
}
