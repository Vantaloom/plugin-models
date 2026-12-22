package service

import (
	"encoding/json"
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// Codex sends parallel calls as separate items: [fc A, fc B, out A, out B].
const parallelCallsRequest = `{
  "model": "m",
  "input": [
    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "read both"}]},
    {"type": "reasoning", "id": "rs_1", "summary": [{"type": "summary_text", "text": "read a and b"}]},
    {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Reading."}]},
    {"type": "function_call", "call_id": "call_A", "name": "read", "arguments": "{\"p\":\"a\"}"},
    {"type": "function_call", "call_id": "call_B", "name": "read", "arguments": "{\"p\":\"b\"}"},
    {"type": "function_call_output", "call_id": "call_A", "output": "content of a"},
    {"type": "function_call_output", "call_id": "call_B", "output": "content of b"}
  ],
  "tools": [{"type": "function", "name": "read", "parameters": {"type": "object", "properties": {"p": {"type": "string"}}}}]
}`

// L76 §4 #4 / #5 (§6-3): parallel calls stay one assistant turn with both real results; before, the second call
// "interrupted" the first and the first's real result was replaced by "Tool execution interrupted".
func TestParallelCallsStayOneTurnForChat(t *testing.T) {
	body := chatBodyFor(t, parallelCallsRequest, &mgv1.DialectUpstreamTarget{BaseUrl: "https://relay.example.com/v1"}, "m")
	raw, _ := json.Marshal(body["messages"])
	if strings.Contains(string(raw), "interrupted") {
		t.Fatalf("a synthetic interrupted result was added: %s", raw)
	}
	msgs := body["messages"].([]any)
	var roles []string
	for _, m := range msgs {
		roles = append(roles, m.(map[string]any)["role"].(string))
	}
	if got := strings.Join(roles, ","); got != "user,assistant,tool,tool" {
		t.Fatalf("roles = %s (%s)", got, raw)
	}
	asst := msgs[1].(map[string]any)
	if asst["content"] != "Reading." || len(asst["tool_calls"].([]any)) != 2 {
		t.Fatalf("assistant turn = %v", asst)
	}
	if msgs[2].(map[string]any)["content"] != "content of a" || msgs[3].(map[string]any)["content"] != "content of b" {
		t.Fatalf("real results lost: %s", raw)
	}
}

// A Responses upstream gets the items back in their order, still without a synthetic result.
func TestParallelCallsKeepItemOrderForResponses(t *testing.T) {
	canon, _, err := decodeResponsesInbound([]byte(parallelCallsRequest))
	if err != nil {
		t.Fatal(err)
	}
	target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://api.openai.com/v1"}
	body, err := buildResponsesPayload(canon, target, "gpt-5.4", VendorOpenAI, llmwire.LearnedQuirks{}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, it := range body["input"].([]map[string]any) {
		k, _ := it["type"].(string)
		if k == "message" {
			k += ":" + it["role"].(string)
		}
		kinds = append(kinds, k)
	}
	want := "message:user,message:assistant,function_call,function_call,function_call_output,function_call_output"
	if got := strings.Join(kinds, ","); got != want {
		t.Fatalf("items = %s\nwant  %s", got, want)
	}
	raw, _ := json.Marshal(body["input"])
	if strings.Contains(string(raw), "interrupted") {
		t.Fatalf("synthetic result: %s", raw)
	}
}
