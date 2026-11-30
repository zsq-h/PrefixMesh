package proxy

import "encoding/json"

func naiveFrame(data []byte, lookingForFirst bool) (bool, bool, *Usage) {
	var fields map[string]any
	if json.Unmarshal(data, &fields) != nil {
		return false, false, nil
	}
	var usage *Usage
	if u, ok := fields["usage"].(map[string]any); ok {
		number := func(name string) int { n, _ := u[name].(float64); return int(n) }
		usage = &Usage{number("prompt_tokens"), number("completion_tokens"), number("total_tokens")}
	}
	if !lookingForFirst {
		return false, false, usage
	}
	choices, _ := fields["choices"].([]any)
	for _, raw := range choices {
		choice, _ := raw.(map[string]any)
		delta, _ := choice["delta"].(map[string]any)
		for _, name := range []string{"content", "reasoning", "reasoning_content"} {
			if value, _ := delta[name].(string); value != "" {
				return true, false, usage
			}
		}
		calls, _ := delta["tool_calls"].([]any)
		function, _ := delta["function_call"].(map[string]any)
		if len(calls) > 0 || len(function) > 0 {
			return true, false, usage
		}
	}
	return false, false, usage
}
