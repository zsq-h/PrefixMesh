package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

var renew = redis.NewScript(`if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('PEXPIRE',KEYS[1],8000) end return 0`)
var release = redis.NewScript(`if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0`)
var errTerminal = errors.New("invalid or exhausted agent execution")

type Worker struct {
	Store            Store
	Redis            *redis.Client
	Client           *http.Client
	Gateway, ToolURL string
}

func (w Worker) Serve(ctx context.Context, consumer string) {
	cursor := "-"
	for ctx.Err() == nil {
		_, e := w.Redis.XGroupCreateMkStream(ctx, Stream, Group, "0").Result()
		if e == nil || redis.HasErrorPrefix(e, "BUSYGROUP") {
			break
		}
		if !pause(ctx, time.Second) {
			return
		}
	}
	for ctx.Err() == nil {
		msgs, next, e := w.claimPending(ctx, consumer, cursor)
		if e == nil {
			cursor = next
			for _, m := range msgs {
				w.handle(ctx, m, consumer)
			}
		}
		batches, e := w.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{Group: Group, Consumer: consumer, Streams: []string{Stream, ">"}, Count: 1, Block: 500 * time.Millisecond}).Result()
		if e != nil && !errors.Is(e, redis.Nil) {
			if !pause(ctx, 500*time.Millisecond) {
				return
			}
			continue
		}
		for _, batch := range batches {
			for _, m := range batch.Messages {
				w.handle(ctx, m, consumer)
			}
		}
	}
}

func (w Worker) claimPending(ctx context.Context, consumer, start string) ([]redis.XMessage, string, error) {
	const count = 32
	const minIdle = 9 * time.Second
	entries, err := w.Redis.XPendingExt(ctx, &redis.XPendingExtArgs{Stream: Stream, Group: Group, Start: start, End: "+", Count: count}).Result()
	if err != nil {
		return nil, start, err
	}
	next := "-"
	if len(entries) == count {
		stamp, seq, _ := strings.Cut(entries[count-1].ID, "-")
		value, parseErr := strconv.ParseUint(seq, 10, 64)
		if parseErr == nil && value < ^uint64(0) {
			next = stamp + "-" + strconv.FormatUint(value+1, 10)
		}
	}
	var ids []string
	for _, entry := range entries {
		if entry.Idle >= minIdle {
			ids = append(ids, entry.ID)
		}
	}
	if len(ids) == 0 {
		return nil, next, nil
	}
	messages, err := w.Redis.XClaim(ctx, &redis.XClaimArgs{Stream: Stream, Group: Group, Consumer: consumer, MinIdle: minIdle, Messages: ids}).Result()
	return messages, next, err
}

func pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (w Worker) handle(parent context.Context, message redis.XMessage, consumer string) {
	id, ok := message.Values["run_id"].(string)
	if !ok {
		w.Redis.XAck(parent, Stream, Group, message.ID)
		return
	}
	key := "prefixmesh:lease:" + id
	owner := consumer + ":" + ID()
	take, cancel := context.WithTimeout(parent, time.Second)
	acquired, e := w.Redis.SetNX(take, key, owner, 8*time.Second).Result()
	cancel()
	if e != nil || !acquired {
		return
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), time.Second)
		defer cancel()
		_ = release.Run(ctx, w.Redis, []string{key}, owner).Err()
	}()
	fence, tenant, raw, e := w.Store.Claim(parent, id)
	if errors.Is(e, pgx.ErrNoRows) {
		var status string
		e = w.Store.DB.QueryRow(parent, "SELECT status FROM agent_runs WHERE run_id=$1", id).Scan(&status)
		if errors.Is(e, pgx.ErrNoRows) || status == "FAILED" || status == "SUCCEEDED" {
			w.Redis.XAck(parent, Stream, Group, message.ID)
		}
		return
	}
	if e != nil {
		slog.Warn("claim run", "run_id", id, "error", e)
		return
	}
	ctx, stop := context.WithCancel(parent)
	defer stop()
	finished := make(chan struct{})
	go func() { defer close(finished); w.heartbeat(ctx, stop, id, key, owner, fence) }()
	e = w.execute(ctx, id, tenant, fence, raw)
	if errors.Is(e, errTerminal) && ctx.Err() == nil {
		e = w.Store.Fail(ctx, id, fence, e.Error())
	}
	stop()
	<-finished
	if e == nil {
		w.Redis.XAck(parent, Stream, Group, message.ID)
		return
	}
	if parent.Err() == nil {
		slog.Warn("agent attempt interrupted", "run_id", id, "error", e)
	}
}

func (w Worker) heartbeat(ctx context.Context, stop context.CancelFunc, id, key, owner string, fence int64) {
	timer := time.NewTicker(2500 * time.Millisecond)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			check, cancel := context.WithTimeout(ctx, time.Second)
			ok, e := renew.Run(check, w.Redis, []string{key}, owner).Int64()
			if e == nil && ok == 1 {
				e = w.Store.Renew(check, id, fence)
			}
			cancel()
			if e != nil || ok != 1 {
				stop()
				return
			}
		}
	}
}

type completion struct {
	Choices []struct {
		Message json.RawMessage `json:"message"`
	} `json:"choices"`
	Usage struct {
		Total int `json:"total_tokens"`
	} `json:"usage"`
}
type assistantMessage struct {
	Content *string    `json:"content"`
	Calls   []ToolCall `json:"tool_calls"`
}

func (w Worker) execute(ctx context.Context, id, tenant string, fence int64, raw []byte) error {
	var r RunRequest
	if e := json.Unmarshal(raw, &r); e != nil {
		return fmt.Errorf("%w: %v", errTerminal, e)
	}
	steps, e := w.Store.Steps(ctx, id)
	if e != nil {
		return e
	}
	turn := 0
	var pending []ToolCall
	for i, s := range steps {
		if s.Index != i {
			return fmt.Errorf("%w: step gap", errTerminal)
		}
		r.Messages = append(r.Messages, s.Output)
		if s.Kind == "llm" {
			turn++
			var m assistantMessage
			if e := json.Unmarshal(s.Output, &m); e != nil {
				return fmt.Errorf("%w: invalid stored assistant turn", errTerminal)
			}
			pending = m.Calls
		} else if len(pending) > 0 {
			pending = pending[1:]
		}
	}
	index := len(steps)
	for ctx.Err() == nil {
		for _, call := range pending {
			start := time.Now()
			args, e := canonicalArgs(call.Function.Arguments)
			if e != nil {
				return fmt.Errorf("%w: invalid tool arguments", errTerminal)
			}
			callID := id + ":" + call.ID
			toolBody, e := json.Marshal(map[string]any{"name": call.Function.Name, "arguments": json.RawMessage(args)})
			if e != nil {
				return e
			}
			result, e := w.post(ctx, w.ToolURL+"/tool", toolBody, map[string]string{"X-Tool-Call-ID": callID})
			if e != nil {
				return e
			}
			output, e := json.Marshal(map[string]any{"role": "tool", "tool_call_id": call.ID, "content": string(result)})
			if e != nil {
				return e
			}
			step := Step{Index: index, Kind: "tool", CallID: callID, ArgsHash: Digest(args), Output: output}
			if e = w.Store.Commit(ctx, id, fence, step, time.Since(start).Milliseconds(), 0, nil); e != nil {
				return e
			}
			r.Messages = append(r.Messages, output)
			index++
		}
		if turn >= r.MaxTurns {
			return fmt.Errorf("%w: max turns reached", errTerminal)
		}
		start := time.Now()
		chat := map[string]any{"model": r.Model, "messages": r.Messages, "max_tokens": r.MaxTokens, "tools": ToolSchema, "tool_choice": "auto", "temperature": 0}
		if len(r.ToolSequence) > 0 {
			chat["parallel_tool_calls"] = false
			if turn < len(r.ToolSequence) {
				chat["tool_choice"] = map[string]any{"type": "function", "function": map[string]string{"name": r.ToolSequence[turn]}}
			} else {
				chat["tool_choice"] = "none"
			}
		}
		body, e := json.Marshal(chat)
		if e != nil {
			return e
		}
		result, e := w.post(ctx, w.Gateway+"/v1/chat/completions", body, map[string]string{"X-Tenant-ID": tenant, "X-Session-ID": id, "X-Request-ID": fmt.Sprintf("%s:%d", id, turn), "X-TTFT-Timeout-Ms": "30000"})
		if e != nil {
			return e
		}
		var llm completion
		if e = json.Unmarshal(result, &llm); e != nil || len(llm.Choices) == 0 {
			return fmt.Errorf("%w: no valid assistant completion", errTerminal)
		}
		var assistant assistantMessage
		output := llm.Choices[0].Message
		if e = json.Unmarshal(output, &assistant); e != nil {
			return fmt.Errorf("%w: invalid assistant completion", errTerminal)
		}
		var answer *string
		pending = assistant.Calls
		if len(r.ToolSequence) > 0 {
			if turn < len(r.ToolSequence) {
				if len(pending) != 1 || pending[0].Function.Name != r.ToolSequence[turn] {
					return fmt.Errorf("%w: expected exactly one %s tool call", errTerminal, r.ToolSequence[turn])
				}
			} else if len(pending) != 0 {
				return fmt.Errorf("%w: expected a final answer after the tool sequence", errTerminal)
			}
		}
		for i := range pending {
			if pending[i].ID == "" {
				return fmt.Errorf("%w: missing tool call ID", errTerminal)
			}
		}
		if len(pending) == 0 {
			if assistant.Content == nil {
				return fmt.Errorf("%w: missing final answer", errTerminal)
			}
			answer = assistant.Content
		}
		if e = w.Store.Commit(ctx, id, fence, Step{Index: index, Kind: "llm", Output: output}, time.Since(start).Milliseconds(), llm.Usage.Total, answer); e != nil {
			return e
		}
		if answer != nil {
			return nil
		}
		r.Messages = append(r.Messages, output)
		index++
		turn++
	}
	return ctx.Err()
}

func canonicalArgs(value string) ([]byte, error) {
	decoder := json.NewDecoder(bytes.NewBufferString(value))
	decoder.UseNumber()
	var fields map[string]any
	if e := decoder.Decode(&fields); e != nil || fields == nil {
		return nil, errors.New("expected argument object")
	}
	if decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("expected one argument object")
	}
	return json.Marshal(fields)
}

func (w Worker) post(ctx context.Context, url string, body []byte, headers map[string]string) ([]byte, error) {
	var last error
	for i := 0; i < 3; i++ {
		data, e := w.call(ctx, url, body, headers)
		if e == nil || errors.Is(e, errTerminal) {
			return data, e
		}
		last = e
		if !pause(ctx, time.Duration(i+1)*200*time.Millisecond) {
			return nil, ctx.Err()
		}
	}
	return nil, fmt.Errorf("%w: downstream retries exhausted: %v", errTerminal, last)
}

func (w Worker) call(ctx context.Context, url string, body []byte, headers map[string]string) ([]byte, error) {
	request, e := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if e != nil {
		return nil, e
	}
	request.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, e := w.Client.Do(request)
	if e != nil {
		return nil, e
	}
	defer response.Body.Close()
	data, e := io.ReadAll(io.LimitReader(response.Body, (8<<20)+1))
	if e != nil {
		return nil, e
	}
	if len(data) > 8<<20 {
		return nil, fmt.Errorf("%w: response exceeds 8 MiB", errTerminal)
	}
	if response.StatusCode >= 400 && response.StatusCode < 500 && response.StatusCode != 429 {
		return nil, fmt.Errorf("%w: downstream HTTP %d", errTerminal, response.StatusCode)
	}
	if response.StatusCode != 200 {
		return nil, fmt.Errorf("downstream HTTP %d", response.StatusCode)
	}
	return data, nil
}
