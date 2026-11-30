package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
)

type Usage struct {
	Prompt     int `json:"prompt_tokens"`
	Completion int `json:"completion_tokens"`
	Total      int `json:"total_tokens"`
}

type delta struct {
	Content          string            `json:"content"`
	Reasoning        string            `json:"reasoning"`
	ReasoningContent string            `json:"reasoning_content"`
	ToolCalls        []json.RawMessage `json:"tool_calls"`
	FunctionCall     json.RawMessage   `json:"function_call"`
}

type Frame struct {
	Usage   *Usage `json:"usage"`
	Choices []struct {
		Delta delta `json:"delta"`
	} `json:"choices"`
}

var readers = sync.Pool{New: func() any { return bufio.NewReaderSize(nil, 32<<10) }}
var before = sync.Pool{New: func() any { return new(bytes.Buffer) }}
var dataPrefix = []byte("data:")
var doneFrame = []byte("[DONE]")
var usageKey = []byte(`"usage"`)
var errFrame = errors.New("SSE frame exceeds 1 MiB")

func stream(w http.ResponseWriter, upstream io.Reader, optimized bool, commit func(bool) error) (Usage, bool, error) {
	var reader *bufio.Reader
	buffer := new(bytes.Buffer)
	if optimized {
		reader = readers.Get().(*bufio.Reader)
		reader.Reset(upstream)
		defer func() { reader.Reset(nil); readers.Put(reader) }()
		buffer = before.Get().(*bytes.Buffer)
		buffer.Reset()
		defer func() {
			if buffer.Cap() <= 64<<10 {
				before.Put(buffer)
			}
		}()
	} else {
		reader = bufio.NewReaderSize(upstream, 32<<10)
	}
	var usage Usage
	var visible, pendingDone bool
	var first bool
	var large []byte
	controller := http.NewResponseController(w)
	for {
		line, e := reader.ReadSlice('\n')
		if e == bufio.ErrBufferFull {
			if len(large)+len(line) > 1<<20 {
				return usage, visible, errFrame
			}
			large = append(large, line...)
			continue
		}
		if len(large) > 0 {
			if len(large)+len(line) > 1<<20 {
				return usage, visible, errFrame
			}
			line = append(large, line...)
			large = large[:0]
		}
		if len(line) == 0 && e != nil {
			if e == io.EOF {
				e = io.ErrUnexpectedEOF
			}
			return usage, visible, e
		}
		clean := bytes.TrimSpace(bytes.TrimPrefix(line, dataPrefix))
		if bytes.HasPrefix(line, dataPrefix) {
			meaningful, done, u := parse(clean, optimized, !visible)
			if u != nil {
				usage = *u
			}
			first = first || meaningful
			pendingDone = pendingDone || done
		}
		eventEnd := len(bytes.TrimSpace(line)) == 0
		if !visible {
			if buffer.Len()+len(line) > 1<<20 {
				return usage, false, errFrame
			}
			buffer.Write(line)
			if eventEnd && (first || pendingDone) {
				if e := commit(first); e != nil {
					return usage, false, e
				}
				visible = true
				if _, e := w.Write(buffer.Bytes()); e != nil {
					return usage, true, e
				}
				buffer.Reset()
			}
		} else if _, err := w.Write(line); err != nil {
			return usage, true, err
		}
		if visible && eventEnd {
			if err := controller.Flush(); err != nil {
				return usage, true, err
			}
			if pendingDone {
				return usage, true, nil
			}
		}
		if e != nil {
			if e == io.EOF {
				e = io.ErrUnexpectedEOF
			}
			return usage, visible, e
		}
	}
}

func parse(data []byte, optimized, lookingForFirst bool) (bool, bool, *Usage) {
	if bytes.Equal(data, doneFrame) {
		return false, true, nil
	}
	if !optimized {
		return naiveFrame(data, lookingForFirst)
	}
	var usage *Usage
	if bytes.Contains(data, usageKey) {
		var frame struct {
			Usage *Usage `json:"usage"`
		}
		if json.Unmarshal(data, &frame) == nil {
			usage = frame.Usage
		}
	}
	if !lookingForFirst {
		return false, false, usage
	}
	return firstDelta(data), false, usage
}

// The optimized path skips string values and whitespace without materializing a JSON tree.
// It inspects only immediate properties of a delta object, including tool-only deltas.
func firstDelta(data []byte) bool {
	depth, deltaDepth := 0, 0
	for i := 0; i < len(data); i++ {
		switch data[i] {
		case '{', '[':
			depth++
		case '}', ']':
			if depth == deltaDepth {
				deltaDepth = 0
			}
			depth--
		case '"':
			end := i + 1
			for end < len(data) && data[end] != '"' {
				if data[end] == '\\' {
					end++
				}
				end++
			}
			if end >= len(data) {
				return false
			}
			key := data[i+1 : end]
			i = end
			pos := skipSpace(data, end+1)
			if pos == len(data) || data[pos] != ':' {
				continue
			}
			pos = skipSpace(data, pos+1)
			if pos == len(data) {
				return false
			}
			if bytes.Equal(key, []byte("delta")) && data[pos] == '{' && depth == 3 {
				deltaDepth = depth + 1
			}
			if deltaDepth == 0 || depth != deltaDepth {
				continue
			}
			switch string(key) {
			case "content", "reasoning", "reasoning_content":
				if data[pos] == '"' && pos+1 < len(data) && data[pos+1] != '"' {
					return true
				}
			case "tool_calls", "function_call":
				if data[pos] == '[' || data[pos] == '{' {
					pos = skipSpace(data, pos+1)
					if pos < len(data) && data[pos] != ']' && data[pos] != '}' {
						return true
					}
				}
			}
		}
	}
	return false
}

func skipSpace(data []byte, i int) int {
	for i < len(data) {
		switch data[i] {
		case ' ', '\n', '\r', '\t':
			i++
		default:
			return i
		}
	}
	return i
}
