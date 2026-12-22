package service

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// anthropicThinkingThenTool is what an Anthropic upstream streams (stamped by the gateway with its origin): a signed
// thinking block, then a tool call.
func anthropicThinkingThenTool() []*mgv1.CanonicalStreamChunk {
	src := func(ch *mgv1.CanonicalStreamChunk) *mgv1.CanonicalStreamChunk {
		ch.SourceDialectId, ch.SourceRouteId = "anthropic-v1", "r-claude"
		return ch
	}
	return []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "msg_01abc", Model: "claude-x"},
		src(&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, ThinkingDelta: "I should read "}),
		src(&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, ThinkingDelta: "the file."}),
		src(&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, SignatureDelta: "EqQBCkYIBxgCKkDsig=="}),
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 1, ToolCallId: "toolu_01", ToolName: "read"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 1, ToolCallId: "toolu_01", ArgumentsJsonDelta: `{"p":"a"}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE},
	}
}

// L76 §4 #22 / #23 (§6-4): an Anthropic thinking block reaches Codex sealed in the reasoning item's encrypted_content,
// and Codex's replay of that item comes back as the same thinking text with its signature and origin — ahead of the
// call in one assistant turn — so the next turn can send it to Anthropic. (llm-anthropic's tests take it from there.)
func TestAnthropicSignatureSurvivesTheResponsesRoundTrip(t *testing.T) {
	for _, stream := range []bool{false, true} {
		res, err := encodeResponsesInbound(&mgv1.EncodeInboundStreamRequest{Stream: stream, RequestedModel: "m", Chunks: anthropicThinkingThenTool()})
		if err != nil {
			t.Fatal(err)
		}
		enc := reasoningEncryptedContent(t, string(res.GetPayload()), stream)
		if !strings.HasPrefix(enc, llmwire.ReasoningEnvelopePrefix) {
			t.Fatalf("stream=%v: reasoning item not sealed: %q", stream, enc)
		}

		replay := `{"model":"m","input":[
		  {"type":"message","role":"user","content":[{"type":"input_text","text":"read a"}]},
		  {"type":"reasoning","id":"rs_x","summary":[{"type":"summary_text","text":"I should read the file."}],"encrypted_content":` + jsonString(enc) + `},
		  {"type":"function_call","call_id":"toolu_01","name":"read","arguments":"{\"p\":\"a\"}"},
		  {"type":"function_call_output","call_id":"toolu_01","output":"contents"}]}`
		canon, _, err := decodeResponsesInbound([]byte(replay))
		if err != nil {
			t.Fatal(err)
		}
		merged := llmwire.SanitizeCanonicalTranscript(canon.GetMessages(), llmwire.SanitizeOptions{ToolIDPrefix: "toolu_", MergeAdjacentAssistantTurns: true})
		var asst *mgv1.CanonicalMessage
		for _, m := range merged {
			if m.GetRole() == mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT {
				asst = m
			}
		}
		if asst == nil || len(asst.GetBlocks()) != 2 {
			t.Fatalf("stream=%v: assistant turn = %v", stream, asst)
		}
		th, tu := asst.GetBlocks()[0], asst.GetBlocks()[1]
		if th.GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING || th.GetThinking() != "I should read the file." ||
			th.GetSignature() != "EqQBCkYIBxgCKkDsig==" || th.GetSourceDialectId() != "anthropic-v1" || th.GetSourceRouteId() != "r-claude" {
			t.Fatalf("stream=%v: thinking block = %+v", stream, th)
		}
		if tu.GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE {
			t.Fatalf("stream=%v: the call must follow the thinking: %+v", stream, tu)
		}
	}
}

// A real OpenAI encrypted_content stays as it is, marked as Responses-only.
func TestOpenAIEncryptedReasoningIsNotSealed(t *testing.T) {
	chunks := []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, ResponseId: "resp_1"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING, RedactedData: "gAAAAopenai", SourceDialectId: DialectOpenAIResponses},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "hi"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP},
	}
	res, err := encodeResponsesInbound(&mgv1.EncodeInboundStreamRequest{Stream: false, Chunks: chunks})
	if err != nil {
		t.Fatal(err)
	}
	if enc := reasoningEncryptedContent(t, string(res.GetPayload()), false); enc != "gAAAAopenai" {
		t.Fatalf("encrypted_content = %q", enc)
	}
	blocks := decodeReasoningItem("rs_1", "gAAAAopenai", nil)
	if len(blocks) != 1 || blocks[0].GetSourceDialectId() != DialectOpenAIResponses || blocks[0].GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING {
		t.Fatalf("decoded = %+v", blocks)
	}
	// A summary alone comes back as thinking text (reasoning_content for DeepSeek / Kimi tool loops, L76 §4 #24).
	if s := decodeReasoningItem("rs_2", "", []string{"thought"}); len(s) != 1 || s[0].GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING || s[0].GetThinking() != "thought" {
		t.Fatalf("summary-only = %+v", s)
	}
}

// L76 §4 #42 / #43 (§6-10): two text segments and two reasoning segments in one response get distinct item ids, the
// stream carries in_progress / content_part / reasoning_summary_part events, and the non-streamed answer uses the
// same ids.
func TestResponsesStreamItemIDsAndEvents(t *testing.T) {
	chunks := []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "chatcmpl-9"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, ThinkingDelta: "first thought"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "one"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolCallId: "c1", ToolName: "f"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, ThinkingDelta: "second thought"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "two"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP},
	}
	res, err := encodeResponsesInbound(&mgv1.EncodeInboundStreamRequest{Stream: true, Chunks: chunks})
	if err != nil {
		t.Fatal(err)
	}
	sse := string(res.GetPayload())
	for _, ev := range []string{"response.created", "response.in_progress", "response.content_part.added", "response.content_part.done",
		"response.reasoning_summary_part.added", "response.reasoning_summary_part.done", "response.completed"} {
		if !strings.Contains(sse, "event: "+ev+"\n") {
			t.Fatalf("missing %s:\n%s", ev, sse)
		}
	}
	if strings.Index(sse, "event: response.created") > strings.Index(sse, "event: response.in_progress") {
		t.Fatal("in_progress must follow created")
	}
	streamIDs := doneItemIDs(t, sse)
	if len(streamIDs) != 5 {
		t.Fatalf("items = %v", streamIDs)
	}
	seen := map[string]bool{}
	for _, id := range streamIDs {
		if seen[id] {
			t.Fatalf("duplicate item id %q in %v", id, streamIDs)
		}
		seen[id] = true
	}
	nonStream, err := encodeResponsesInbound(&mgv1.EncodeInboundStreamRequest{Stream: false, Chunks: chunks})
	if err != nil {
		t.Fatal(err)
	}
	var obj struct {
		Output []struct {
			ID string `json:"id"`
		} `json:"output"`
	}
	_ = json.Unmarshal(nonStream.GetPayload(), &obj)
	var nonStreamIDs []string
	for _, it := range obj.Output {
		nonStreamIDs = append(nonStreamIDs, it.ID)
	}
	sort.Strings(nonStreamIDs)
	sort.Strings(streamIDs)
	if strings.Join(nonStreamIDs, ",") != strings.Join(streamIDs, ",") {
		t.Fatalf("ids differ:\n stream    %v\n nonstream %v", streamIDs, nonStreamIDs)
	}
}

func jsonString(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

// reasoningEncryptedContent finds the first reasoning item's encrypted_content in an encoded answer.
func reasoningEncryptedContent(t *testing.T, payload string, stream bool) string {
	t.Helper()
	var items []map[string]any
	if stream {
		for _, frame := range strings.Split(payload, "\n\n") {
			if !strings.Contains(frame, "event: response.output_item.done") {
				continue
			}
			var ev struct {
				Item map[string]any `json:"item"`
			}
			_ = json.Unmarshal([]byte(frame[strings.Index(frame, "data: ")+6:]), &ev)
			items = append(items, ev.Item)
		}
	} else {
		var obj struct {
			Output []map[string]any `json:"output"`
		}
		_ = json.Unmarshal([]byte(payload), &obj)
		items = obj.Output
	}
	for _, it := range items {
		if it["type"] == "reasoning" {
			s, _ := it["encrypted_content"].(string)
			return s
		}
	}
	t.Fatalf("no reasoning item in %s", payload)
	return ""
}

func doneItemIDs(t *testing.T, sse string) []string {
	t.Helper()
	var ids []string
	for _, frame := range strings.Split(sse, "\n\n") {
		if !strings.Contains(frame, "event: response.output_item.done") {
			continue
		}
		var ev struct {
			Item struct {
				ID string `json:"id"`
			} `json:"item"`
		}
		_ = json.Unmarshal([]byte(frame[strings.Index(frame, "data: ")+6:]), &ev)
		ids = append(ids, ev.Item.ID)
	}
	return ids
}

func TestResponsesUsageIsTheWholePrompt(t *testing.T) {
	u := buildResponsesUsageMap(&mgv1.CanonicalUsage{InputTokens: 200, PromptTokens: 1000, CacheReadTokens: 800, OutputTokens: 5})
	if u["input_tokens"] != uint64(1000) || u["input_tokens_details"].(map[string]any)["cached_tokens"] != uint64(800) {
		t.Fatalf("usage = %v", u)
	}
}
