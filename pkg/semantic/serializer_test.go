package semantic

import (
	"encoding/json"
	"strings"
	"testing"
)

func serializeToolCallForTest(t *testing.T, seg *ToolCallSegment) map[string]interface{} {
	t.Helper()
	out := NewSerializer().SerializeSegment(seg)
	encoded := string(out)
	if !strings.HasPrefix(encoded, "data: ") {
		t.Fatalf("expected SSE data frame, got %q", encoded)
	}
	var chunk map[string]interface{}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(encoded, "data: ")), &chunk); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	return chunk
}

func firstToolCallEntry(t *testing.T, chunk map[string]interface{}) map[string]interface{} {
	t.Helper()
	choices, ok := chunk["choices"].([]interface{})
	if !ok || len(choices) == 0 {
		t.Fatalf("missing choices")
	}
	delta := choices[0].(map[string]interface{})["delta"].(map[string]interface{})
	tcs, ok := delta["tool_calls"].([]interface{})
	if !ok || len(tcs) == 0 {
		t.Fatalf("missing tool_calls in delta")
	}
	return tcs[0].(map[string]interface{})
}

func TestSerializeToolCallContinuationOmitsEmptyName(t *testing.T) {
	seg := &ToolCallSegment{
		ChoiceIndex: 0,
		Order:       []int{0},
		Calls: map[int]*ToolCallAccumulator{
			0: {Index: 0, Arguments: "42}"},
		},
	}
	tc := firstToolCallEntry(t, serializeToolCallForTest(t, seg))
	fn := tc["function"].(map[string]interface{})
	if _, present := fn["name"]; present {
		t.Fatalf("continuation delta must not carry an empty name key: %v", fn)
	}
	if fn["arguments"] != "42}" {
		t.Fatalf("arguments mismatch: %v", fn)
	}
}

func TestSerializeToolCallFirstDeltaKeepsName(t *testing.T) {
	seg := &ToolCallSegment{
		ChoiceIndex: 0,
		Order:       []int{0},
		Calls: map[int]*ToolCallAccumulator{
			0: {Index: 0, ID: "call_0", Type: "function", FunctionName: "fn0"},
		},
	}
	tc := firstToolCallEntry(t, serializeToolCallForTest(t, seg))
	fn := tc["function"].(map[string]interface{})
	if fn["name"] != "fn0" {
		t.Fatalf("name mismatch: %v", fn)
	}
	if _, present := fn["arguments"]; !present {
		t.Fatalf("first delta must keep explicit empty arguments: %v", fn)
	}
	if tc["id"] != "call_0" || tc["type"] != "function" {
		t.Fatalf("id/type mismatch: %v", tc)
	}
}

func TestSerializeToolCallIDOnlyDeltaOmitsFunction(t *testing.T) {
	seg := &ToolCallSegment{
		ChoiceIndex: 0,
		Order:       []int{0},
		Calls: map[int]*ToolCallAccumulator{
			0: {Index: 0, ID: "call_0", Type: "function"},
		},
	}
	tc := firstToolCallEntry(t, serializeToolCallForTest(t, seg))
	if _, present := tc["function"]; present {
		t.Fatalf("id-only delta must not fabricate a function object: %v", tc)
	}
	if tc["id"] != "call_0" {
		t.Fatalf("id mismatch: %v", tc)
	}
}
