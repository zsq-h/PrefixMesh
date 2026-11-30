package agent

import "encoding/json"

type RunRequest struct {
	Model        string            `json:"model"`
	Messages     []json.RawMessage `json:"messages"`
	MaxTurns     int               `json:"max_turns,omitempty"`
	MaxTokens    int               `json:"max_tokens,omitempty"`
	ToolSequence []string          `json:"tool_sequence,omitempty"`
}

type ToolCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

var ToolSchema = json.RawMessage(`[
 {"type":"function","function":{"name":"doc_lookup","description":"Look up a technical document by topic.","parameters":{"type":"object","properties":{"topic":{"type":"string"}},"required":["topic"],"additionalProperties":false}}},
 {"type":"function","function":{"name":"sql_readonly_query","description":"Read a predefined order or metric for a given ID.","parameters":{"type":"object","properties":{"dataset":{"type":"string","enum":["orders","metrics"]},"id":{"type":"string"}},"required":["dataset","id"],"additionalProperties":false}}},
 {"type":"function","function":{"name":"policy_check","description":"Check whether an operation is allowed under the sample business rules.","parameters":{"type":"object","properties":{"operation":{"type":"string"}},"required":["operation"],"additionalProperties":false}}}
]`)

func ValidToolSequence(sequence []string, maxTurns int) bool {
	if len(sequence) == 0 {
		return true
	}
	if len(sequence) >= maxTurns {
		return false
	}
	var tools []struct {
		Function struct{ Name string }
	}
	if json.Unmarshal(ToolSchema, &tools) != nil {
		return false
	}
	allowed := make(map[string]bool, len(tools))
	for _, tool := range tools {
		allowed[tool.Function.Name] = true
	}
	for _, step := range sequence {
		if !allowed[step] {
			return false
		}
	}
	return true
}
