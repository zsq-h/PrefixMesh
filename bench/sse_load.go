package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type sample struct {
	Status  int      `json:"status"`
	Done    bool     `json:"done"`
	Elapsed float64  `json:"elapsed_s"`
	Ingress *float64 `json:"ingress_ms"`
	First   *float64 `json:"ttft_s"`
	Error   string   `json:"error,omitempty"`
}

func runOne(client *http.Client, base string, body []byte) (out sample) {
	start := time.Now()
	defer func() { out.Elapsed = time.Since(start).Seconds() }()
	response, err := client.Post(base+"/v1/chat/completions", "application/json", bytes.NewReader(body))
	if err != nil {
		out.Error = err.Error()
		return
	}
	defer response.Body.Close()
	out.Status = response.StatusCode
	if value := strings.TrimPrefix(response.Header.Get("Server-Timing"), "prefixmesh_ingress;dur="); value != "" {
		if parsed, err := strconv.ParseFloat(value, 64); err == nil {
			out.Ingress = &parsed
		}
	}
	scanner := bufio.NewScanner(response.Body)
	seenDelta := false
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 && seenDelta && out.First == nil {
			at := time.Since(start).Seconds()
			out.First = &at
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(line[len("data:"):])
		if bytes.Equal(payload, []byte("[DONE]")) {
			out.Done = true
		}
		if bytes.Contains(payload, []byte(`"content":`)) {
			seenDelta = true
		}
	}
	if err := scanner.Err(); err != nil {
		out.Error = err.Error()
		out.Done = false
	}
	return
}

func batch(client *http.Client, base string, body []byte, requests, concurrency int) []sample {
	output := make([]sample, requests)
	var wg sync.WaitGroup
	for worker := range concurrency {
		wg.Go(func() {
			for i := worker; i < requests; i += concurrency {
				output[i] = runOne(client, base, body)
			}
		})
	}
	wg.Wait()
	return output
}

func main() {
	base := flag.String("base", "", "base gateway or upstream URL")
	body := flag.String("body", "", "OpenAI chat request")
	requests := flag.Int("requests", 1200, "measured requests")
	concurrency := flag.Int("concurrency", 64, "simultaneous closed-loop clients")
	warmup := flag.Int("warmup", 64, "warm-up requests")
	flag.Parse()
	if *base == "" || *body == "" || *requests <= 0 || *concurrency <= 0 || *warmup < 0 {
		fmt.Fprintln(os.Stderr, "invalid load parameters")
		os.Exit(2)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableCompression = true
	transport.MaxIdleConns = *concurrency * 2
	transport.MaxIdleConnsPerHost = *concurrency
	client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
	defer client.CloseIdleConnections()
	batch(client, *base, []byte(*body), *warmup, *concurrency)
	start := time.Now()
	rows := batch(client, *base, []byte(*body), *requests, *concurrency)
	result := struct {
		Wall float64  `json:"wall_s"`
		Rows []sample `json:"rows"`
	}{time.Since(start).Seconds(), rows}
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
