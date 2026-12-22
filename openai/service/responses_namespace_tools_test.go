package service

import (
	"encoding/json"
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// Codex sends its multi-agent tools as one Responses `namespace` tool. Upstreams without namespaces (chat
// completions, e.g. DeepSeek) must still see spawn_agent & co. as functions — before, the namespace fell through to an
// MCP-kind tool that the chat builder dropped, so Codex on the gateway had no sub-agents. A Responses upstream gets the
// namespace as it was, and history calls keep their namespace both ways.
const codexNamespaceRequest = `{
  "model": "ch_1::deepseek",
  "stream": true,
  "input": [
    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "spawn one"}]},
    {"type": "function_call", "call_id": "call_1", "name": "spawn_agent", "namespace": "multi_agent_v1", "arguments": "{\"message\":\"hi\"}"},
    {"type": "function_call_output", "call_id": "call_1", "output": "{\"agent_id\":\"a1\"}"}
  ],
  "tools": [
    {"type": "function", "name": "exec_command", "description": "Run a command.", "parameters": {"type": "object", "properties": {}}},
    {"type": "namespace", "name": "multi_agent_v1", "description": "Tools for spawning and managing sub-agents.", "tools": [
      {"type": "function", "name": "spawn_agent", "description": "Spawn a sub-agent.", "strict": false, "parameters": {"type": "object", "properties": {"message": {"type": "string"}}}},
      {"type": "function", "name": "wait_agent", "description": "Wait for agents.", "strict": false, "parameters": {"type": "object", "properties": {"targets": {"type": "array", "items": {"type": "string"}}}}}
    ]}
  ]
}`

func TestResponsesNamespaceToolsReachEveryDialect(t *testing.T) {
	canon, _, err := decodeResponsesInbound([]byte(codexNamespaceRequest))
	if err != nil {
		t.Fatal(err)
	}
	var kinds []string
	for _, td := range canon.GetTools() {
		kinds = append(kinds, td.GetKind().String()+":"+td.GetName()+"@"+td.GetNamespace())
	}
	want := "CANONICAL_TOOL_KIND_FUNCTION:exec_command@ CANONICAL_TOOL_KIND_NAMESPACE:multi_agent_v1@ CANONICAL_TOOL_KIND_FUNCTION:spawn_agent@multi_agent_v1 CANONICAL_TOOL_KIND_FUNCTION:wait_agent@multi_agent_v1"
	if got := strings.Join(kinds, " "); got != want {
		t.Fatalf("decoded tools:\n got %s\nwant %s", got, want)
	}
	var histNS string
	for _, m := range canon.GetMessages() {
		for _, b := range m.GetBlocks() {
			if b.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE {
				histNS = b.GetToolNamespace()
			}
		}
	}
	if histNS != "multi_agent_v1" {
		t.Fatalf("history call namespace = %q", histNS)
	}

	// Chat completions: every function on its own as `ns__name` (L76 §4 #17), no namespace object.
	target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://example.invalid/v1"}
	raw, err := buildChatV1Payload(canon, target, "deepseek", VendorDeepSeek, llmwire.LearnedQuirks{})
	if err != nil {
		t.Fatal(err)
	}
	var chat struct {
		Tools []struct {
			Type     string `json:"type"`
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(raw, &chat); err != nil {
		t.Fatal(err)
	}
	var chatNames []string
	for _, tl := range chat.Tools {
		chatNames = append(chatNames, tl.Type+":"+tl.Function.Name)
	}
	if got := strings.Join(chatNames, " "); got != "function:exec_command function:multi_agent_v1__spawn_agent function:multi_agent_v1__wait_agent" {
		t.Fatalf("chat tools = %s", got)
	}
	if !strings.Contains(string(raw), `"arguments":"{\"message\":\"hi\"}","name":"multi_agent_v1__spawn_agent"`) {
		t.Fatalf("the history call must use the same flattened name: %s", raw)
	}

	// Responses upstream: the namespace as it came, its functions not repeated; the history call keeps its namespace.
	body, err := buildResponsesPayload(canon, target, "gpt", VendorOpenAI, llmwire.LearnedQuirks{}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	enc, _ := json.Marshal(body)
	var resp struct {
		Tools []struct {
			Type string `json:"type"`
			Name string `json:"name"`
		} `json:"tools"`
		Input []map[string]any `json:"input"`
	}
	if err := json.Unmarshal(enc, &resp); err != nil {
		t.Fatal(err)
	}
	var respNames []string
	for _, tl := range resp.Tools {
		respNames = append(respNames, tl.Type+":"+tl.Name)
	}
	if got := strings.Join(respNames, " "); got != "function:exec_command namespace:multi_agent_v1" {
		t.Fatalf("responses tools = %s", got)
	}
	var fcNS any
	for _, it := range resp.Input {
		if it["type"] == "function_call" {
			fcNS = it["namespace"]
		}
	}
	if fcNS != "multi_agent_v1" {
		t.Fatalf("responses history function_call namespace = %v", fcNS)
	}

	// The XML downgrade lists the functions, not the namespace.
	if xml := llmwire.RenderXMLToolSystemPrompt(canon.GetTools()); strings.Contains(xml, "`multi_agent_v1`") || !strings.Contains(xml, "`spawn_agent`") {
		t.Fatalf("xml tool prompt:\n%s", xml)
	}
}

// A call the gateway marked with its namespace reaches the Responses client with `namespace` on the function_call
// item, streamed and not.
func TestResponsesEncoderGivesCallsTheirNamespace(t *testing.T) {
	chunks := []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "m1", Model: "ch_1::deepseek"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 0, ToolCallId: "call_9", ToolName: "spawn_agent", ToolNamespace: "multi_agent_v1"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 0, ToolCallId: "call_9", ArgumentsJsonDelta: `{"message":"hi"}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE},
	}
	for _, stream := range []bool{false, true} {
		res, err := encodeResponsesInbound(&mgv1.EncodeInboundStreamRequest{Stream: stream, RequestedModel: "ch_1::deepseek", Chunks: chunks})
		if err != nil {
			t.Fatal(err)
		}
		out := string(res.GetPayload())
		if !strings.Contains(out, `"namespace":"multi_agent_v1"`) || !strings.Contains(out, `"name":"spawn_agent"`) {
			t.Fatalf("stream=%v: function_call without its namespace:\n%s", stream, out)
		}
	}
}
