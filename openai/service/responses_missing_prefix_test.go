package service

import (
	"encoding/json"
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

func TestResponsesToolMissingPrefix(t *testing.T) {
	var got [3]strings.Builder
	d := newResponsesDecoder("test", func(ch *mgv1.CanonicalStreamChunk) error {
		if ch.GetArgumentsJsonDelta() != "" {
			got[ch.GetBlockIndex()].WriteString(ch.GetArgumentsJsonDelta())
		}
		return nil
	})
	push := func(name string, idx int, m map[string]any) {
		m["type"] = "response." + name
		m["output_index"] = idx
		raw, _ := json.Marshal(m)
		if err := d.ProcessEvent("", raw); err != nil {
			t.Fatal(err)
		}
	}
	full := `{"prompt":"read input.txt"}`
	for _, v := range []string{"read ", `input.txt"}`} {
		push("function_call_arguments.delta", 0, map[string]any{"name": "Agent", "delta": v})
	}
	push("function_call_arguments.delta", 1, map[string]any{"name": "Read", "delta": `{"path":`})
	push("custom_tool_call_input.delta", 2, map[string]any{"name": "patch", "delta": "text"})
	if got[0].Len() != 0 || got[1].String() != `{"path":` || got[2].String() != "text" {
		t.Fatalf("unexpected initial deltas: %q %q %q", got[0].String(), got[1].String(), got[2].String())
	}
	push("function_call_arguments.done", 0, map[string]any{"name": "Agent", "arguments": full})
	push("output_item.done", 0, map[string]any{"item": map[string]any{"type": "function_call", "arguments": full, "name": "Agent"}})
	push("function_call_arguments.done", 1, map[string]any{"name": "Read", "arguments": `{"path":"a"}`})
	if got[0].String() != full || got[1].String() != `{"path":"a"}` {
		t.Fatalf("recovery: %q %q", got[0].String(), got[1].String())
	}
}

func TestResponsesToolMissingPrefixNeedsValidFinalObject(t *testing.T) {
	d := newResponsesDecoder("test", func(ch *mgv1.CanonicalStreamChunk) error {
		if ch.GetArgumentsJsonDelta() != "" {
			t.Fatal("sent broken arguments")
		}
		return nil
	})
	for _, event := range []string{
		`{"type":"response.function_call_arguments.delta","output_index":0,"name":"Agent","delta":"tail"}`,
		`{"type":"response.function_call_arguments.done","output_index":0,"arguments":"[]"}`,
	} {
		if err := d.ProcessEvent("", []byte(event)); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.ProcessEvent("", []byte(`{"type":"response.completed","response":{"status":"completed","usage":{"input_tokens":12,"output_tokens":5}}}`)); err == nil || !strings.Contains(err.Error(), "完整 JSON") {
		t.Fatalf("missing failure: %v", err)
	}
}
