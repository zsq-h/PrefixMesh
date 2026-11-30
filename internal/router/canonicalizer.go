package router

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"unicode/utf8"
)

type Request struct {
	Fields              map[string]json.RawMessage
	Body, Prefix        []byte
	Model               string
	Stream, Cacheable   bool
	Estimate, MaxTokens int
}

func Canonicalize(raw []byte) (Request, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var object map[string]any
	if err := d.Decode(&object); err != nil || object == nil {
		return Request{}, errors.New("expected JSON object")
	}
	if d.Decode(new(any)) != io.EOF {
		return Request{}, errors.New("expected one JSON object")
	}
	model, _ := object["model"].(string)
	messages, ok := object["messages"].([]any)
	if model == "" || !ok || len(messages) == 0 {
		return Request{}, errors.New("model and messages required")
	}
	stream := false
	if raw, ok := object["stream"]; ok {
		stream, ok = raw.(bool)
		if !ok {
			return Request{}, errors.New("stream must be boolean")
		}
	}
	if stream {
		opts, _ := object["stream_options"].(map[string]any)
		if opts == nil {
			opts = map[string]any{}
		}
		opts["include_usage"] = true
		object["stream_options"] = opts
	}
	max := 1024
	for _, key := range []string{"max_tokens", "max_completion_tokens"} {
		if value, has := object[key]; has && value != nil {
			n, ok := value.(json.Number)
			if !ok {
				return Request{}, errors.New("invalid max tokens")
			}
			parsed, e := n.Int64()
			if e != nil || parsed < 1 || parsed > 10_000_000 {
				return Request{}, errors.New("invalid max tokens")
			}
			max = int(parsed)
		}
	}
	generationCount := 1
	if value, has := object["n"]; has && value != nil {
		n, ok := value.(json.Number)
		if !ok {
			return Request{}, errors.New("invalid n")
		}
		count, e := n.Int64()
		if e != nil || count < 1 || count > 128 {
			return Request{}, errors.New("invalid n")
		}
		generationCount = int(count)
	}
	body, e := json.Marshal(object)
	if e != nil {
		return Request{}, e
	}
	fields := map[string]json.RawMessage{}
	if e = json.Unmarshal(body, &fields); e != nil {
		return Request{}, e
	}
	var prefix bytes.Buffer
	// The model and prompt-affecting switches precede the messages.
	for _, key := range []string{"model", "tools", "tool_choice", "chat_template", "chat_template_kwargs", "add_generation_prompt", "continue_final_message", "documents", "cache_salt", "mm_processor_kwargs"} {
		prefix.Write(fields[key])
		prefix.WriteByte(0)
	}
	// Preserve common leading messages across appended turns.
	for _, message := range messages {
		v, _ := json.Marshal(message)
		prefix.Write(v)
		prefix.WriteByte(0)
	}
	temp, tempOK := object["temperature"].(json.Number)
	zero, e := temp.Float64()
	return Request{fields, body, prefix.Bytes(), model, stream, !stream && tempOK && e == nil && zero == 0, Estimate(promptBytes(fields)), max * generationCount}, nil
}

func promptBytes(fields map[string]json.RawMessage) []byte {
	var buf bytes.Buffer
	for _, key := range []string{"messages", "tools", "documents", "chat_template", "chat_template_kwargs"} {
		buf.Write(fields[key])
	}
	return buf.Bytes()
}

func Estimate(data []byte) int {
	var ascii, other int
	for len(data) > 0 {
		r, size := utf8.DecodeRune(data)
		if r < 128 {
			ascii++
		} else {
			other++
		}
		data = data[size:]
	}
	return (ascii+3)/4 + (3*other+1)/2
}

func CacheKey(tenant string, body []byte) string {
	h := sha256.New()
	fmt.Fprintf(h, "%d:%s:", len(tenant), tenant)
	h.Write(body)
	return fmt.Sprintf("%x", h.Sum(nil))
}

func Tokenize(ctx context.Context, client *http.Client, base string, r Request) ([]uint32, error) {
	fields := map[string]json.RawMessage{}
	for _, key := range []string{"model", "messages", "tools", "chat_template", "chat_template_kwargs", "add_generation_prompt", "continue_final_message"} {
		if v := r.Fields[key]; len(v) > 0 {
			fields[key] = v
		}
	}
	data, e := json.Marshal(fields)
	if e != nil {
		return nil, e
	}
	req, e := http.NewRequestWithContext(ctx, http.MethodPost, base+"/tokenize", bytes.NewReader(data))
	if e != nil {
		return nil, e
	}
	req.Header.Set("Content-Type", "application/json")
	res, e := client.Do(req)
	if e != nil {
		return nil, e
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return nil, errors.New("tokenize status " + strconv.Itoa(res.StatusCode))
	}
	var result struct{ Tokens []uint32 }
	e = json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(&result)
	if e == nil && len(result.Tokens) == 0 {
		e = errors.New("empty tokenize result")
	}
	return result.Tokens, e
}
