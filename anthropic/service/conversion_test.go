package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func textBlocks(s string) []*mgv1.CanonicalContentBlock {
	return []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: s}}
}

// anthropicBody builds the Messages body for canon against an official Anthropic target.
func anthropicBody(t *testing.T, canon *mgv1.CanonicalGenerateRequest, baseURL, model string) map[string]any {
	t.Helper()
	target := &mgv1.DialectUpstreamTarget{BaseUrl: baseURL}
	raw, _, err := buildAnthropicPayload(canon, target, model, detectAnthropicVendor(target, model), llmwire.LearnedQuirks{}, false)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatal(err)
	}
	return body
}

// L76 §4 #4 (§6-3): Responses-style separate assistant items [text, call A, call B] reach Anthropic as one assistant
// turn with both tool_use blocks, and both real tool_result blocks follow — no synthetic "interrupted" result.
func TestAnthropicGetsParallelCallsAsOneTurn(t *testing.T) {
	asst := func(b *mgv1.CanonicalContentBlock) *mgv1.CanonicalMessage {
		return &mgv1.CanonicalMessage{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{b}}
	}
	result := func(id, text string) *mgv1.CanonicalMessage {
		return &mgv1.CanonicalMessage{Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL, Blocks: []*mgv1.CanonicalContentBlock{
			{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: id, Text: text}}}
	}
	canon := &mgv1.CanonicalGenerateRequest{
		Model: "claude-x",
		Messages: []*mgv1.CanonicalMessage{
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: textBlocks("read both")},
			asst(&mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "Reading."}),
			asst(&mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "call_A", ToolName: "read", ArgumentsJson: `{"p":"a"}`}),
			asst(&mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "call_B", ToolName: "read", ArgumentsJson: `{"p":"b"}`}),
			result("call_A", "content of a"),
			result("call_B", "content of b"),
		},
	}
	body := anthropicBody(t, canon, "https://api.anthropic.com", "claude-sonnet-4-5")
	raw, _ := json.Marshal(body["messages"])
	if strings.Contains(string(raw), "interrupted") {
		t.Fatalf("synthetic interrupted result: %s", raw)
	}
	msgs := body["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("messages = %s", raw)
	}
	var kinds []string
	for _, b := range msgs[1].(map[string]any)["content"].([]any) {
		kinds = append(kinds, b.(map[string]any)["type"].(string))
	}
	if strings.Join(kinds, ",") != "text,tool_use,tool_use" {
		t.Fatalf("assistant blocks = %v", kinds)
	}
	results := msgs[2].(map[string]any)["content"].([]any)
	if len(results) != 2 || results[0].(map[string]any)["content"] != "content of a" || results[1].(map[string]any)["content"] != "content of b" {
		t.Fatalf("tool results = %s", raw)
	}
}

// L76 §4 #13 / #15 / #17 (§6-5, §6-6): tools from a Responses client on an Anthropic upstream. A freeform tool and a
// namespace member become plain tools (`{input}` wrapper, `ns__name`), the history calls follow; a Responses
// web_search is rewritten to Anthropic's, a Responses local_shell is reported instead of being sent as raw JSON.
func TestAnthropicGetsResponsesToolsInItsOwnShape(t *testing.T) {
	responses := "openai-responses"
	tools := []*mgv1.CanonicalToolDefinition{
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM, Name: "apply_patch", Description: "Edit files.", CustomFormatJson: `{"type":"grammar","syntax":"lark","definition":"start: x"}`, RawToolJson: `{"type":"custom","name":"apply_patch"}`, SourceDialectId: responses},
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_NAMESPACE, Name: "multi_agent_v1", RawToolJson: `{"type":"namespace"}`, SourceDialectId: responses},
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION, Name: "spawn_agent", Namespace: "multi_agent_v1", InputSchemaJson: `{"type":"object"}`, SourceDialectId: responses},
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH, Name: "web_search", RawToolJson: `{"type":"web_search","external_web_access":false}`, SourceDialectId: responses},
	}
	canon := &mgv1.CanonicalGenerateRequest{
		Model: "claude-x",
		Tools: tools,
		Messages: []*mgv1.CanonicalMessage{
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: textBlocks("go")},
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{
				{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING, RedactedData: "gAAAA-openai-encrypted", SourceDialectId: responses},
				{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "c1", ToolName: "apply_patch", ArgumentsJson: "*** Begin Patch", IsCustomFreeform: true},
				{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "c2", ToolName: "spawn_agent", ToolNamespace: "multi_agent_v1", ArgumentsJson: `{"message":"hi"}`},
			}},
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL, Blocks: []*mgv1.CanonicalContentBlock{
				{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "c1", Text: "Done", IsCustomFreeform: true},
				{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "c2", Text: "a1"},
			}},
		},
	}
	body := anthropicBody(t, canon, "https://api.anthropic.com", "claude-sonnet-4-5")
	raw, _ := json.Marshal(body)
	var names []string
	for _, tl := range body["tools"].([]any) {
		m := tl.(map[string]any)
		names = append(names, fmt.Sprint(m["type"])+":"+fmt.Sprint(m["name"]))
	}
	if got := strings.Join(names, " "); got != "<nil>:apply_patch <nil>:multi_agent_v1__spawn_agent web_search_20260318:web_search" {
		t.Fatalf("tools = %s", got)
	}
	if strings.Contains(string(raw), "gAAAA-openai-encrypted") || strings.Contains(string(raw), "external_web_access") {
		t.Fatalf("Responses-only content reached Anthropic: %s", raw)
	}
	if !strings.Contains(string(raw), `"input":{"input":"*** Begin Patch"}`) || !strings.Contains(string(raw), `"name":"multi_agent_v1__spawn_agent","type":"tool_use"`) {
		t.Fatalf("history calls: %s", raw)
	}

	canon.Tools = append(canon.Tools, &mgv1.CanonicalToolDefinition{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_MCP, Name: "local_shell", RawToolJson: `{"type":"local_shell"}`, SourceDialectId: responses})
	target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://api.anthropic.com"}
	_, _, err := buildAnthropicPayload(canon, target, "claude-sonnet-4-5", detectAnthropicVendor(target, "claude-sonnet-4-5"), llmwire.LearnedQuirks{}, false)
	if err == nil || !strings.Contains(err.Error(), "local_shell") || !strings.Contains(err.Error(), "Anthropic Messages") {
		t.Fatalf("local_shell must be reported: %v", err)
	}
}

// L76 §4 #22 / #23 (§6-4): thinking restored from a sealed reasoning envelope (source anthropic-v1) goes to Anthropic
// with its original signature, ahead of the tool_use; a "signature" from another provider is not sent as one, and an
// OpenAI encrypted_content never becomes a redacted_thinking block.
func TestAnthropicGetsTheSealedThinkingBack(t *testing.T) {
	turn := func(src string) *mgv1.CanonicalGenerateRequest {
		return &mgv1.CanonicalGenerateRequest{
			Model:    "claude-x",
			Thinking: &mgv1.CanonicalThinkingConfig{Enabled: true, BudgetTokens: 4096, Mode: mgv1.ThinkingMode_THINKING_MODE_ENABLED},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: textBlocks("read a")},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING, Thinking: "I should read the file.", Signature: "EqQBCkYIBxgCKkDsig==", SourceDialectId: src},
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING, RedactedData: "gAAAA-openai", SourceDialectId: "openai-responses"},
				}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "toolu_01", ToolName: "read", ArgumentsJson: `{"p":"a"}`},
				}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "toolu_01", Text: "contents"},
				}},
			},
		}
	}
	body := anthropicBody(t, turn("anthropic-v1"), "https://api.anthropic.com", "claude-sonnet-4-5")
	asst := body["messages"].([]any)[1].(map[string]any)["content"].([]any)
	if len(asst) != 2 {
		t.Fatalf("assistant = %v", asst)
	}
	th := asst[0].(map[string]any)
	if th["type"] != "thinking" || th["signature"] != "EqQBCkYIBxgCKkDsig==" || th["thinking"] != "I should read the file." || asst[1].(map[string]any)["type"] != "tool_use" {
		t.Fatalf("assistant = %v", asst)
	}
	raw, _ := json.Marshal(body)
	if strings.Contains(string(raw), "gAAAA-openai") || strings.Contains(string(raw), "redacted_thinking") {
		t.Fatalf("OpenAI encrypted reasoning reached Anthropic: %s", raw)
	}

	// The same block with another origin carries no usable signature: dropped for the official API.
	other := anthropicBody(t, turn("openai-v1"), "https://api.anthropic.com", "claude-sonnet-4-5")
	if raw, _ := json.Marshal(other); strings.Contains(string(raw), "EqQBCkYIBxgCKkDsig==") {
		t.Fatalf("a foreign signature was sent: %s", raw)
	}
}

// L76 §4 #3: developer / system turns before the first reply join the system prompt; a later one stays in place as a
// <system-reminder> instead of being hoisted into the system prompt (which rewrote the opening and broke the cache).
func TestAnthropicKeepsLaterSystemTurnsInPlace(t *testing.T) {
	canon := &mgv1.CanonicalGenerateRequest{
		Model: "claude-x",
		Messages: []*mgv1.CanonicalMessage{
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER, Blocks: textBlocks("base prompt")},
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: textBlocks("q1")},
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: textBlocks("a1")},
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER, Blocks: textBlocks("mode changed")},
			{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: textBlocks("q2")},
		},
	}
	body := anthropicBody(t, canon, "https://api.anthropic.com", "claude-sonnet-4-5")
	sys := body["system"].([]any)
	if len(sys) != 1 || sys[0].(map[string]any)["text"] != "base prompt" {
		t.Fatalf("system = %v", sys)
	}
	msgs := body["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("messages = %v", msgs)
	}
	parts := msgs[2].(map[string]any)["content"].([]any)
	first, _ := parts[0].(map[string]any)["text"].(string)
	if !strings.HasPrefix(first, "<system-reminder>") || !strings.Contains(first, "mode changed") || parts[1].(map[string]any)["text"] != "q2" {
		t.Fatalf("later developer note must stay in place: %v", parts)
	}
}

// L76 §4 #40 (§6-8): canonical usage is uncached input + cache apart + whole prompt; Claude Code gets Anthropic's
// meaning (input_tokens without the cache), so an OpenAI upstream's cache is no longer counted twice.
func TestAnthropicUsageDoesNotCountTheCacheTwice(t *testing.T) {
	usage := &mgv1.CanonicalUsage{InputTokens: 200, PromptTokens: 1000, CacheReadTokens: 800, OutputTokens: 5}
	res, err := encodeNonStreamAnthropicInbound(&mgv1.EncodeInboundStreamRequest{Chunks: []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "m"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "ok"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: usage},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP},
	}}, "m")
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Usage map[string]float64 `json:"usage"`
	}
	_ = json.Unmarshal(res.Msg.GetPayload(), &body)
	if body.Usage["input_tokens"] != 200 || body.Usage["cache_read_input_tokens"] != 800 {
		t.Fatalf("usage = %v", body.Usage)
	}
}
