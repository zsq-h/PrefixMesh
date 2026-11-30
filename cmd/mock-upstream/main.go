package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"prefixmesh/internal/agent"
)

type settings struct {
	Delay  int `json:"delay_ms"`
	Chunks int `json:"chunks"`
	Gap    int `json:"gap_ms"`
	Status int `json:"status"`
	Usage  int `json:"usage_tokens"`
}
type service struct {
	config                      atomic.Pointer[settings]
	attempted, active, canceled atomic.Int64
}

func main() {
	args := flag.String("listen", "127.0.0.1:18101", "HTTP listener")
	flag.Parse()
	var s service
	s.config.Store(&settings{Chunks: 4, Usage: 32})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("POST /admin/fault", s.update)
	mux.HandleFunc("POST /v1/chat/completions", s.complete)
	mux.HandleFunc("POST /reset_prefix_cache", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	server := &http.Server{Addr: *args, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() { <-signals; _ = server.Close() }()
	if e := server.ListenAndServe(); e != nil && e != http.ErrServerClosed {
		log.Fatal(e)
	}
}

func (s *service) update(w http.ResponseWriter, r *http.Request) {
	var f settings
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&f) != nil || f.Chunks < 0 || f.Chunks > 1000 || f.Delay < 0 || f.Gap < 0 || f.Usage < 0 || f.Status < 0 || (f.Status != 0 && f.Status < 400) || f.Status > 599 {
		http.Error(w, "invalid settings", 400)
		return
	}
	if f.Chunks == 0 {
		f.Chunks = 4
	}
	if f.Usage == 0 {
		f.Usage = 32
	}
	s.config.Store(&f)
	w.WriteHeader(204)
}

func (s *service) metrics(w http.ResponseWriter, r *http.Request) {
	fmt.Fprintf(w, "vllm:num_requests_running %d\nvllm:num_requests_waiting 0\nvllm:kv_cache_usage_perc 0\nvllm:prefix_cache_hits_total 0\nvllm:prefix_cache_queries_total 0\nmock_attempts_total %d\nmock_canceled_total %d\n", s.active.Load(), s.attempted.Load(), s.canceled.Load())
}

func wait(r *http.Request, ms int) bool {
	if ms == 0 {
		return r.Context().Err() == nil
	}
	t := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer t.Stop()
	select {
	case <-r.Context().Done():
		return false
	case <-t.C:
		return true
	}
}

func (s *service) complete(w http.ResponseWriter, r *http.Request) {
	s.attempted.Add(1)
	s.active.Add(1)
	defer func() {
		s.active.Add(-1)
		if r.Context().Err() != nil {
			s.canceled.Add(1)
		}
	}()
	var req struct {
		Stream   bool              `json:"stream"`
		Tools    []json.RawMessage `json:"tools"`
		Messages []struct {
			Role string `json:"role"`
		} `json:"messages"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 4<<20)).Decode(&req) != nil {
		http.Error(w, "bad input", 400)
		return
	}
	f := s.config.Load()
	if f.Status > 0 {
		http.Error(w, "injected upstream failure", f.Status)
		return
	}
	if !req.Stream {
		if !wait(r, f.Delay) {
			return
		}
		usage := map[string]int{"prompt_tokens": max(0, f.Usage-6), "completion_tokens": 6, "total_tokens": f.Usage}
		message := map[string]any{"role": "assistant", "content": "PrefixMesh mock completion"}
		if len(req.Tools) > 0 {
			turn := 0
			for _, m := range req.Messages {
				if m.Role == "tool" {
					turn++
				}
			}
			specs := []struct{ name, args string }{{"doc_lookup", `{"topic":"prefixmesh"}`}, {"sql_readonly_query", `{"dataset":"orders","id":"A100"}`}, {"policy_check", `{"operation":"read"}`}}
			if turn < len(specs) {
				var call agent.ToolCall
				call.ID = "call-" + strconv.Itoa(turn)
				call.Type = "function"
				call.Function.Name = specs[turn].name
				call.Function.Arguments = specs[turn].args
				message["tool_calls"] = []agent.ToolCall{call}
				message["content"] = nil
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": "mock", "choices": []any{map[string]any{"message": message}}, "usage": usage})
		return
	}
	ctrl := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
	if ctrl.Flush() != nil || !wait(r, f.Delay) {
		return
	}
	for i := 0; i < f.Chunks; i++ {
		if _, e := io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\" token\"}}]}\n\n"); e != nil {
			return
		}
		if ctrl.Flush() != nil || !wait(r, f.Gap) {
			return
		}
	}
	_, _ = fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d,\"total_tokens\":%d}}\n\ndata: [DONE]\n\n", max(0, f.Usage-f.Chunks), min(f.Usage, f.Chunks), f.Usage)
	_ = ctrl.Flush()
}
