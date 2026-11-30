package telemetry

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"prefixmesh/internal/router"
)

var required = []string{"vllm:num_requests_running", "vllm:num_requests_waiting", "vllm:kv_cache_usage_perc", "vllm:prefix_cache_hits_total", "vllm:prefix_cache_queries_total"}

func scrape(ctx context.Context, client *http.Client, url string) (*router.Snapshot, error) {
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, url+"/metrics", nil)
	if e != nil {
		return nil, e
	}
	response, e := client.Do(req)
	if e != nil {
		return nil, e
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("metrics status %d", response.StatusCode)
	}
	scanner := bufio.NewScanner(io.LimitReader(response.Body, 8<<20))
	values := map[string]float64{}
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		idx := strings.IndexAny(line, "{ \t")
		if idx < 0 {
			continue
		}
		name := line[:idx]
		for _, key := range required {
			if name != key {
				continue
			}
			body := line[idx:]
			if body[0] == '{' {
				end := strings.LastIndex(body, "}")
				if end < 0 {
					break
				}
				body = body[end+1:]
			}
			fields := strings.Fields(body)
			if len(fields) == 0 {
				break
			}
			value, err := strconv.ParseFloat(fields[0], 64)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", key, err)
			}
			if key == required[2] {
				values[key] = max(values[key], value)
			} else {
				values[key] += value
			}
			break
		}
	}
	if e = scanner.Err(); e != nil {
		return nil, e
	}
	for _, key := range required {
		if _, ok := values[key]; !ok {
			return nil, errors.New("missing metric " + key)
		}
	}
	return &router.Snapshot{Running: int(values[required[0]]), Waiting: int(values[required[1]]), KV: values[required[2]], Hits: values[required[3]], Queries: values[required[4]]}, nil
}

func Start(ctx context.Context, nodes []*router.Node, interval time.Duration) error {
	client := &http.Client{Timeout: 200 * time.Millisecond}
	for _, n := range nodes {
		sample, e := scrape(ctx, client, n.URL)
		if e != nil {
			return fmt.Errorf("metrics preflight at %s: %w", n.URL, e)
		}
		n.Telemetry.Store(sample)
	}
	for _, n := range nodes {
		go poll(ctx, client, n, interval)
	}
	return nil
}

func poll(ctx context.Context, client *http.Client, n *router.Node, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	health := time.NewTicker(time.Second)
	defer health.Stop()
	staleAt := time.Now().Add(4 * interval)
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if sample, e := scrape(ctx, client, n.URL); e == nil {
				n.Telemetry.Store(sample)
				staleAt = now.Add(4 * interval)
			} else if now.After(staleAt) {
				n.Telemetry.Store(nil)
			}
		case now := <-health.C:
			if n.Breaker.State() != 1 {
				continue
			}
			req, e := http.NewRequestWithContext(ctx, http.MethodGet, n.URL+"/health", nil)
			if e != nil {
				continue
			}
			res, e := client.Do(req)
			if e != nil {
				n.Breaker.Probe(now, false)
				continue
			}
			res.Body.Close()
			n.Breaker.Probe(now, res.StatusCode == 200)
		}
	}
}
