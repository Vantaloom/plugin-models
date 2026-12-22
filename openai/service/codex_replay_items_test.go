package service

import (
	"encoding/json"
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func chatPayloadErr(t *testing.T, raw string) (map[string]any, error) {
	t.Helper()
	canon, _, err := decodeResponsesInbound([]byte(raw))
	if err != nil {
		return nil, err
	}
	target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://relay.example.com/v1"}
	payload, err := buildChatV1Payload(canon, target, "m", detectVendor(target, "m"), llmwire.LearnedQuirks{})
	if err != nil {
		return nil, err
	}
	var body map[string]any
	_ = json.Unmarshal(payload, &body)
	return body, nil
}

// L76 §4 #13 / #17b (§6-6): Codex's freeform apply_patch and its namespaced custom `exec` reach a chat upstream as
// {"input"} functions (grammar in the description) — before, they were dropped. A history custom call goes the same way.
func TestCustomToolsAreWrappedForChat(t *testing.T) {
	body, err := chatPayloadErr(t, `{
	  "model": "m",
	  "input": [
	    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "patch it"}]},
	    {"type": "custom_tool_call", "call_id": "c1", "name": "apply_patch", "input": "*** Begin Patch\n*** End Patch"},
	    {"type": "custom_tool_call_output", "call_id": "c1", "output": "Done!"},
	    {"type": "custom_tool_call", "call_id": "c2", "name": "exec", "namespace": "shell", "input": "ls"},
	    {"type": "custom_tool_call_output", "call_id": "c2", "output": "a.txt"}
	  ],
	  "tools": [
	    {"type": "custom", "name": "apply_patch", "description": "Edit files.", "format": {"type": "grammar", "syntax": "lark", "definition": "start: begin_patch"}},
	    {"type": "namespace", "name": "shell", "description": "Shell.", "tools": [
	      {"type": "custom", "name": "exec", "description": "Run a command.", "format": {"type": "text"}}
	    ]}
	  ]
	}`)
	if err != nil {
		t.Fatal(err)
	}
	tools := body["tools"].([]any)
	if len(tools) != 2 {
		t.Fatalf("tools = %v", tools)
	}
	ap := tools[0].(map[string]any)["function"].(map[string]any)
	if ap["name"] != "apply_patch" || !strings.Contains(ap["description"].(string), "start: begin_patch") {
		t.Fatalf("apply_patch wrapper = %v", ap)
	}
	if params, _ := json.Marshal(ap["parameters"]); !strings.Contains(string(params), `"required":["input"]`) {
		t.Fatalf("wrapper schema = %s", params)
	}
	if ex := tools[1].(map[string]any)["function"].(map[string]any); ex["name"] != "shell__exec" {
		t.Fatalf("namespaced custom = %v", ex)
	}
	raw, _ := json.Marshal(body["messages"])
	if !strings.Contains(string(raw), `"arguments":"{\"input\":\"*** Begin Patch\\n*** End Patch\"}","name":"apply_patch"`) ||
		!strings.Contains(string(raw), `"arguments":"{\"input\":\"ls\"}","name":"shell__exec"`) {
		t.Fatalf("history custom calls = %s", raw)
	}
}

// L76 §4 #17c / #17d / #17e / #17f / #18 (§6-3b): Codex's other replay items.
func TestCodexReplayItems(t *testing.T) {
	canon, _, err := decodeResponsesInbound([]byte(`{
	  "model": "m",
	  "tool_choice": {"type": "function", "name": "exec_command"},
	  "input": [
	    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "start"}]},
	    {"type": "additional_tools", "role": "developer", "tools": [{"type": "function", "name": "late_tool", "parameters": {"type": "object"}}]},
	    {"type": "agent_message", "author": "worker-1", "recipient": "main", "content": [{"type": "input_text", "text": "found it"}]},
	    {"type": "function_call_output", "output": "heartbeat: still running"}
	  ],
	  "tools": [{"type": "function", "name": "exec_command", "parameters": {"type": "object"}}]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, td := range canon.GetTools() {
		names = append(names, td.GetName())
	}
	if strings.Join(names, ",") != "late_tool,exec_command" {
		t.Fatalf("additional_tools must reach the tool list: %v", names)
	}
	if canon.GetToolChoiceMode() != mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NAMED || canon.GetToolChoiceName() != "exec_command" {
		t.Fatalf("tool_choice = %v %q", canon.GetToolChoiceMode(), canon.GetToolChoiceName())
	}
	target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://relay.example.com/v1"}
	payload, err := buildChatV1Payload(canon, target, "m", VendorGeneric, llmwire.LearnedQuirks{})
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	_ = json.Unmarshal(payload, &body)
	msgs := body["messages"].([]any)
	if len(msgs) != 1 {
		t.Fatalf("messages = %v", msgs)
	}
	user, _ := json.Marshal(msgs[0])
	for _, want := range []string{"start", "[agent message from worker-1 to main]", "found it", "heartbeat: still running"} {
		if !strings.Contains(string(user), want) {
			t.Fatalf("user turn lost %q: %s", want, user)
		}
	}
	if tc, _ := json.Marshal(body["tool_choice"]); !strings.Contains(string(tc), `"name":"exec_command"`) {
		t.Fatalf("tool_choice not passed on: %s", tc)
	}

	// The agent_message goes back to a Responses upstream as the item it was.
	resp, err := buildResponsesPayload(canon, &mgv1.DialectUpstreamTarget{BaseUrl: "https://api.openai.com/v1"}, "gpt-5.4", VendorOpenAI, llmwire.LearnedQuirks{}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	items, _ := json.Marshal(resp["input"])
	if !strings.Contains(string(items), `"type":"agent_message"`) || !strings.Contains(string(items), `"author":"worker-1"`) {
		t.Fatalf("responses replay of agent_message: %s", items)
	}

	// A numeric effort is a readable 400, not a body that fails to decode.
	_, _, err = decodeResponsesInbound([]byte(`{"model":"m","input":"hi","reasoning":{"effort":3}}`))
	if err == nil || !strings.Contains(err.Error(), "reasoning.effort") {
		t.Fatalf("numeric effort: %v", err)
	}
}

func TestToolConversionErrorsAreReported(t *testing.T) {
	// A hosted tool chat has no counterpart for is named, not dropped (L76 §4 #14 / §6-5).
	_, err := chatPayloadErr(t, `{"model":"m","input":"hi","tools":[{"type":"local_shell"}]}`)
	if err == nil || !strings.Contains(err.Error(), "local_shell") || !strings.Contains(err.Error(), "OpenAI Chat Completions") {
		t.Fatalf("local_shell: %v", err)
	}
	// A namespace member flattened onto an existing tool name is a collision, reported (L76 §4 #17).
	_, err = chatPayloadErr(t, `{"model":"m","input":"hi","tools":[
	  {"type":"function","name":"ns__run","parameters":{"type":"object"}},
	  {"type":"namespace","name":"ns","tools":[{"type":"function","name":"run","parameters":{"type":"object"}}]}]}`)
	if err == nil || !strings.Contains(err.Error(), "ns__run") {
		t.Fatalf("collision: %v", err)
	}
	// Remote compaction is a Responses-only feature.
	_, err = chatPayloadErr(t, `{"model":"m","input":[{"type":"message","role":"user","content":"hi"},{"type":"compaction_trigger"}]}`)
	if err == nil || !strings.Contains(err.Error(), "compaction_trigger") {
		t.Fatalf("compaction_trigger: %v", err)
	}
	// tool_search is rewritten away (chat sends every tool), not an error.
	if _, err := chatPayloadErr(t, `{"model":"m","input":"hi","tools":[{"type":"tool_search"},{"type":"function","name":"f","parameters":{"type":"object"}}]}`); err != nil {
		t.Fatalf("tool_search: %v", err)
	}
}

// L76 §4 #15 (§6-5): an Anthropic server tool reaches a Responses upstream rewritten, never as its raw JSON; one with
// no Responses counterpart is reported.
func TestAnthropicServerToolsOnAResponsesUpstream(t *testing.T) {
	canon := &mgv1.CanonicalGenerateRequest{
		Model: "m",
		Tools: []*mgv1.CanonicalToolDefinition{
			{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH, Name: "web_search", RawToolJson: `{"type":"web_search_20250305","name":"web_search","max_uses":5}`, SourceDialectId: "anthropic-v1"},
		},
		Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}}},
	}
	target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://api.openai.com/v1"}
	body, err := buildResponsesPayload(canon, target, "gpt-5.4", VendorOpenAI, llmwire.LearnedQuirks{}, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(body["tools"])
	if string(raw) != `[{"type":"web_search"}]` {
		t.Fatalf("tools = %s", raw)
	}
	canon.Tools = append(canon.Tools, &mgv1.CanonicalToolDefinition{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_FETCH, Name: "web_fetch", RawToolJson: `{"type":"web_fetch_20250910","name":"web_fetch"}`, SourceDialectId: "anthropic-v1"})
	if _, err := buildResponsesPayload(canon, target, "gpt-5.4", VendorOpenAI, llmwire.LearnedQuirks{}, false, false, false); err == nil || !strings.Contains(err.Error(), "web_fetch") {
		t.Fatalf("web_fetch must be reported: %v", err)
	}
}

// L76 §4 #30 (§6-7): a chat upstream keeps no responses — previous_response_id is a readable 400, not silently ignored.
func TestPreviousResponseIDOnAStatelessUpstream(t *testing.T) {
	_, err := chatPayloadErr(t, `{"model":"m","previous_response_id":"resp_prev","input":[{"type":"message","role":"user","content":"and then?"}]}`)
	if err == nil || !strings.Contains(err.Error(), "previous_response_id") || !strings.Contains(err.Error(), "resp_prev") {
		t.Fatalf("previous_response_id on chat: %v", err)
	}
}
