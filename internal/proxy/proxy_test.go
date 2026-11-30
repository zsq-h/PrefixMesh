package proxy

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"prefixmesh/internal/metrics"
	"prefixmesh/internal/router"
)

const body = `{"model":"mock","stream":true,"messages":[{"role":"user","content":"show me"}]}`
const firstFrame = "data: {\"choices\":[{\"delta\":{\"content\":\"abc\"}}]}\n\n"
const done = "data: {\"choices\":[],\"usage\":{\"total_tokens\":42}}\n\ndata: [DONE]\n\n"

func testProxy(urls ...string) *Proxy {
	return &Proxy{Client: NewClient(), Metrics: new(metrics.Counters), Optimized: true, Scheduler: router.NewScheduler(urls, router.NewIndex(1024, time.Minute, false), 1, .65, .8, 16, 24, 8)}
}

func TestPreTokenTimeoutAndNoRetryAfterFlush(t *testing.T) {
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")
		http.NewResponseController(w).Flush()
		<-r.Context().Done()
	}))
	defer slow.Close()
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, firstFrame+done) }))
	defer good.Close()
	request, e := router.Canonicalize([]byte(body))
	if e != nil {
		t.Fatal(e)
	}
	front := httptest.NewRecorder()
	incoming := httptest.NewRequest(http.MethodPost, "/", nil)
	p := testProxy(slow.URL, good.URL)
	defer p.Client.CloseIdleConnections()
	res := p.Forward(incoming.Context(), front, request, "round_robin", "", "test", nil, 60*time.Millisecond)
	if res.Err != nil || res.Usage.Total != 42 || p.Metrics.Failovers.Load() != 1 || front.Body.String() != firstFrame+done {
		t.Fatalf("unexpected failover: %+v %s", res, front.Body.String())
	}
	incomplete := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, firstFrame) }))
	defer incomplete.Close()
	p = testProxy(incomplete.URL, good.URL)
	defer p.Client.CloseIdleConnections()
	front = httptest.NewRecorder()
	res = p.Forward(incoming.Context(), front, request, "round_robin", "", "test", nil, time.Second)
	if res.Err == nil || !res.Committed || p.Metrics.Failovers.Load() != 0 || front.Body.String() != firstFrame {
		t.Fatalf("stream was retried after output: %+v", res)
	}
}

func TestDisconnect1000Concurrent(t *testing.T) {
	baseline := runtime.NumGoroutine()
	var started, stopped atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		started.Add(1)
		io.WriteString(w, firstFrame)
		http.NewResponseController(w).Flush()
		select {
		case <-r.Context().Done():
			stopped.Add(1)
		case <-time.After(20 * time.Second):
		}
	}))
	request, e := router.Canonicalize([]byte(body))
	if e != nil {
		t.Fatal(e)
	}
	p := testProxy(upstream.URL)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		p.Forward(r.Context(), w, request, "prefix_mesh", "", "test", nil, 12*time.Second)
	}))
	client := &http.Client{Timeout: 18 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	var wg sync.WaitGroup
	allReady := make(chan struct{})
	var observed atomic.Int64
	for range 1000 {
		wg.Go(func() {
			res, e := client.Post(front.URL, "application/json", strings.NewReader(body))
			if e != nil {
				t.Error(e)
				return
			}
			payload := make([]byte, len(firstFrame))
			if _, e = io.ReadFull(res.Body, payload); e != nil || string(payload) != firstFrame {
				t.Errorf("stream handshake output %q %v", payload, e)
				res.Body.Close()
				return
			}
			if observed.Add(1) == 1000 {
				close(allReady)
			}
			select {
			case <-allReady:
			case <-time.After(15 * time.Second):
				t.Error("concurrent stream barrier timed out")
			}
			res.Body.Close()
		})
	}
	wg.Wait()
	until := time.Now().Add(4 * time.Second)
	for (stopped.Load() < 1000 || p.Scheduler.Nodes[0].Inflight.Load() != 0) && time.Now().Before(until) {
		time.Sleep(10 * time.Millisecond)
	}
	front.Close()
	p.Client.CloseIdleConnections()
	upstream.Close()
	client.CloseIdleConnections()
	until = time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(until) {
		time.Sleep(10 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	t.Logf("baseline=%d final=%d active=%d upstream_started=%d upstream_canceled=%d", baseline, after, p.Scheduler.Nodes[0].Inflight.Load(), started.Load(), stopped.Load())
	if after > baseline || started.Load() != 1000 || stopped.Load() != 1000 || p.Scheduler.Nodes[0].Inflight.Load() != 0 {
		t.Fatal("stream cancellation or goroutine leak check failed")
	}
}

type discardWriter struct{ header http.Header }

func (w discardWriter) Header() http.Header       { return w.header }
func (discardWriter) WriteHeader(int)             {}
func (discardWriter) Write(b []byte) (int, error) { return len(b), nil }
func (discardWriter) Flush()                      {}

func BenchmarkSSE(b *testing.B) {
	payload := []byte(strings.Repeat(firstFrame, 24) + done)
	for _, path := range []struct {
		name      string
		optimized bool
	}{{"v0_naive", false}, {"v1_optimized", true}} {
		b.Run(path.name, func(b *testing.B) {
			writer := discardWriter{}
			b.ReportAllocs()
			for b.Loop() {
				u, _, err := stream(writer, bytes.NewReader(payload), path.optimized, func(bool) error { return nil })
				if err != nil || u.Total != 42 {
					b.Fatal(err, u)
				}
			}
		})
	}
}

func TestParseToolOnlyFrames(t *testing.T) {
	for _, raw := range []string{`{"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`, `{"choices":[{"delta":{"reasoning_content":"x"}}]}`, `{"choices":[{"delta":{"content":"\""}}]}`} {
		for _, path := range []bool{false, true} {
			if ok, _, _ := parse([]byte(raw), path, true); !ok {
				t.Fatalf("expected delta in %s", raw)
			}
		}
	}
	for _, raw := range []string{`{"choices":[{"delta":{"role":"assistant","content":""}}]}`, `{"choices":[{"delta":{},"content":"outside delta"}]}`} {
		if ok, _, _ := parse([]byte(raw), true, true); ok {
			t.Fatalf("unexpected delta in %s", raw)
		}
	}
}
