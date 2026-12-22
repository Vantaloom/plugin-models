package service

import (
	"encoding/json"
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// codexShapedRequest is how Codex (main 8b691145) sends a turn: no top-level instructions, the base prompt and the
// permission / AGENTS.md notes as leading developer messages, OpenAI-only fields on top, and a developer note that
// arrives after the first reply.
const codexShapedRequest = `{
  "model": "ch_1::swe-2-flash",
  "stream": true,
  "store": false,
  "prompt_cache_key": "019b-session",
  "client_metadata": {"x-codex-installation-id": "abc"},
  "service_tier": "priority",
  "safety_identifier": "user-1",
  "prompt_cache_retention": "24h",
  "metadata": {"k": "v"},
  "text": {"verbosity": "low"},
  "include": ["reasoning.encrypted_content"],
  "reasoning": {"effort": "medium", "summary": "auto"},
  "tool_choice": "auto",
  "parallel_tool_calls": true,
  "input": [
    {"type": "message", "role": "developer", "content": [{"type": "input_text", "text": "You are Codex, a coding agent."}]},
    {"type": "message", "role": "developer", "content": [{"type": "input_text", "text": "<permissions>workspace-write</permissions>"}]},
    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "<environment_context>cwd</environment_context>"}]},
    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "fix the bug"}]},
    {"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "Looking."}]},
    {"type": "message", "role": "developer", "content": [{"type": "input_text", "text": "Approval mode changed."}]},
    {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "go on"}]}
  ],
  "tools": [{"type": "function", "name": "exec_command", "description": "Run.", "strict": false, "parameters": {"type": "object", "properties": {}}}]
}`

func chatBodyFor(t *testing.T, raw string, target *mgv1.DialectUpstreamTarget, model string) map[string]any {
	t.Helper()
	canon, _, err := decodeResponsesInbound([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := buildChatV1Payload(canon, target, model, detectVendor(target, model), llmwire.LearnedQuirks{})
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(payload, &body); err != nil {
		t.Fatal(err)
	}
	return body
}

// L76 §4 #1 / #2 / #3 / #20 (§6-1): an upstream we do not recognise is not OpenAI.
func TestGenericUpstreamGetsNoDeveloperRoleAndNoOpenAIFields(t *testing.T) {
	target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://relay.example.com/v1"}
	if v := detectVendor(target, "swe-2-flash"); v != VendorGeneric {
		t.Fatalf("unknown relay detected as %s", v)
	}
	if v := detectVendor(target, "gpt-5.4"); v != VendorGeneric {
		t.Fatalf("a relay serving gpt-* is not OpenAI: %s", v)
	}
	body := chatBodyFor(t, codexShapedRequest, target, "swe-2-flash")
	msgs := body["messages"].([]any)
	var roles []string
	for _, m := range msgs {
		roles = append(roles, m.(map[string]any)["role"].(string))
	}
	if got := strings.Join(roles, ","); got != "system,user,assistant,user" {
		t.Fatalf("roles = %s", got)
	}
	sys := msgs[0].(map[string]any)["content"].(string)
	if !strings.Contains(sys, "You are Codex") || !strings.Contains(sys, "<permissions>") {
		t.Fatalf("leading developer messages must join the one system message: %q", sys)
	}
	last := msgs[3].(map[string]any)["content"].(string)
	if !strings.HasPrefix(last, llmwire.SystemReminderOpen+"Approval mode changed.") || !strings.Contains(last, "go on") {
		t.Fatalf("a developer note after the first reply stays in place as a <system-reminder>: %q", last)
	}
	for _, k := range []string{"store", "prompt_cache_key", "prompt_cache_retention", "metadata", "service_tier", "safety_identifier", "verbosity", "web_search_options"} {
		if _, ok := body[k]; ok {
			t.Fatalf("%s must not go to a generic upstream: %v", k, body[k])
		}
	}
	if body["reasoning_effort"] != "medium" {
		t.Fatalf("requested effort is sent: %v", body["reasoning_effort"])
	}
	fn := body["tools"].([]any)[0].(map[string]any)["function"].(map[string]any)
	if _, ok := fn["strict"]; ok {
		t.Fatalf("strict:false is not sent to a generic upstream: %v", fn)
	}

	// OpenAI's own API keeps the developer role and its fields.
	oa := chatBodyFor(t, codexShapedRequest, &mgv1.DialectUpstreamTarget{BaseUrl: "https://api.openai.com/v1"}, "gpt-5.4")
	oaMsgs := oa["messages"].([]any)
	if oaMsgs[0].(map[string]any)["role"] != "developer" || oa["prompt_cache_key"] != "019b-session" || oa["store"] != false {
		t.Fatalf("OpenAI endpoint changed: %v", oa)
	}
}

// The Anthropic upstream lays out system turns the same way (tested in llm-anthropic); the helper itself:
func TestPlaceSystemTurnsLeavesTheOpeningAlone(t *testing.T) {
	text := func(s string) []*mgv1.CanonicalContentBlock {
		return []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: s}}
	}
	in := []*mgv1.CanonicalMessage{
		{Role: mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER, Blocks: text("base")},
		{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: text("q")},
		{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: text("a")},
		{Role: mgv1.CanonicalRole_CANONICAL_ROLE_SYSTEM, Blocks: text("later")},
	}
	sys, out := llmwire.PlaceSystemTurns(text("top"), in)
	if len(sys) != 2 || sys[0].GetText() != "top" || sys[1].GetText() != "base" {
		t.Fatalf("system = %v", sys)
	}
	if len(out) != 3 || out[2].GetRole() != mgv1.CanonicalRole_CANONICAL_ROLE_USER || !strings.Contains(out[2].GetBlocks()[0].GetText(), "later") {
		t.Fatalf("messages = %v", out)
	}
	if in[0].GetRole() != mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER {
		t.Fatal("input must not be modified")
	}
}

// L76 §4 #10: an empty tool result goes to a non-OpenAI chat upstream as a placeholder (some reject `content: ""`);
// OpenAI's own API gets it as it was.
func TestEmptyToolResultPlaceholder(t *testing.T) {
	req := `{"model":"m","input":[
	  {"type":"message","role":"user","content":"go"},
	  {"type":"function_call","call_id":"c1","name":"f","arguments":"{}"},
	  {"type":"function_call_output","call_id":"c1","output":""}],
	 "tools":[{"type":"function","name":"f","parameters":{"type":"object"}}]}`
	toolContent := func(body map[string]any) any {
		for _, m := range body["messages"].([]any) {
			if mm := m.(map[string]any); mm["role"] == "tool" {
				return mm["content"]
			}
		}
		return nil
	}
	if got := toolContent(chatBodyFor(t, req, &mgv1.DialectUpstreamTarget{BaseUrl: "https://relay.example.com/v1"}, "m")); got != "(no output)" {
		t.Fatalf("generic: %v", got)
	}
	if got := toolContent(chatBodyFor(t, req, &mgv1.DialectUpstreamTarget{BaseUrl: "https://api.openai.com/v1"}, "gpt-5.4")); got != "" {
		t.Fatalf("openai: %v", got)
	}
}
