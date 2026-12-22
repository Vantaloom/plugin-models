package service_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	"vantaloom.dev/plugins/models/anthropic/service"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
)

func newAnthropicClient(t *testing.T) (model_gatewayv1connect.LlmDialectServiceClient, func()) {
	t.Helper()
	svc := service.NewHandler(nil)
	mux := http.NewServeMux()
	path, h := model_gatewayv1connect.NewLlmDialectServiceHandler(svc)
	mux.Handle(path, h)
	srv := httptest.NewServer(mux)
	cl := model_gatewayv1connect.NewLlmDialectServiceClient(srv.Client(), srv.URL)
	return cl, srv.Close
}

func TestAnthropicClaude47And55AdaptiveBetweenToolsCacheAndStreamCut(t *testing.T) {
	cl, cleanup := newAnthropicClient(t)
	defer cleanup()

	var mu sync.Mutex
	captured := make(map[string]map[string]any)
	var proxyAdaptiveRejects atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		model, _ := body["model"].(string)

		if r.URL.Path == "/v1/messages/count_tokens" {
			if body["max_tokens"] != nil || body["stream"] != nil || body["temperature"] != nil {
				t.Errorf("/count_tokens must strip max_tokens/stream/temperature: %s", string(raw))
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"input_tokens":1420}`))
			return
		}

		// Simulate an unknown 3rd-party Claude proxy that rejects `adaptive` on first try -> self-heals to `enabled`!
		if model == "claude-opus-4-6-proxy" {
			if th, ok := body["thinking"].(map[string]any); ok && th["type"] == "adaptive" {
				proxyAdaptiveRejects.Add(1)
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"type":"error","error":{"type":"invalid_request_error","message":"thinking.type: Input should be 'enabled' or 'disabled', got 'adaptive'"}}`))
				return
			}
		}

		mu.Lock()
		captured[r.URL.Path+"::"+model] = body
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		if model == "cut-mid-stream" {
			// Cut stream BEFORE `message_stop`!
			_, _ = w.Write([]byte("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m_cut\",\"model\":\"cut-mid-stream\",\"usage\":{\"input_tokens\":50,\"output_tokens\":1}}}\n\n" +
				"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"write\",\"input\":{}}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"half\\\":\"}}\n\n"))
			return
		}

		// Standard full stream with `ping`, `thinking_delta`, `signature_delta`, `redacted_thinking`, `citations_delta`, Bedrock-style partial `message_delta.usage`, `1h`+`5m` cache creation!
		_, _ = w.Write([]byte(
			"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_01\",\"model\":\"" + model + "\",\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":500,\"cache_creation_input_tokens\":300,\"cache_creation\":{\"ephemeral_5m_input_tokens\":100,\"ephemeral_1h_input_tokens\":200},\"output_tokens\":1}}}\n\n" +
				"event: ping\ndata: {\"type\":\"ping\"}\n\n" +
				"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\",\"signature\":\"\"}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Adaptive CoT\"}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_valid_99\"}}\n\n" +
				"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n" +
				"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"redacted_thinking\",\"data\":\"EmwK_redacted\"}}\n\n" +
				"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n" +
				"event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"text_delta\",\"text\":\"Answer with citation\"}}\n\n" +
				"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"citations_delta\",\"citation\":{\"type\":\"page_location\",\"cited_text\":\"spec\",\"document_index\":0,\"start_page_number\":1,\"end_page_number\":2}}}\n\n" +
				"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":2}\n\n" +
				"event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"pause_turn\"},\"usage\":{\"output_tokens\":88,\"output_tokens_details\":{\"thinking_tokens\":60}}}\n\n" +
				"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
		))
	}))
	defer srv.Close()

	tempOne := 1.0
	// 1. `claude-opus-4-7`: upgrades legacy `enabled+budget` -> `adaptive+summarized` + `output_config.{effort,format}`, strips `temperature: 1.0`, enforces `1h`-before-`5m` cache TTL, orders `tool_result` before `text`, and heals trailing assistant prefill!
	st, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: srv.URL, ApiKey: "sk-ant"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:              "claude-opus-4-7",
			Temperature:        &tempOne,
			ResponseJsonSchema: `{"type":"object","properties":{"ok":{"type":"boolean"}},"additionalProperties":false}`,
			Thinking: &mgv1.CanonicalThinkingConfig{
				Enabled:      true,
				Mode:         mgv1.ThinkingMode_THINKING_MODE_ENABLED,
				BudgetTokens: 16000,
			},
			System: []*mgv1.CanonicalContentBlock{{
				Kind:         mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
				Text:         "System prompt",
				CacheControl: mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL,
				CacheTtl:     mgv1.CacheTtl_CACHE_TTL_1H,
			}},
			Messages: []*mgv1.CanonicalMessage{
				{
					Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER,
					Blocks: []*mgv1.CanonicalContentBlock{
						{
							Kind:             mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT,
							MediaType:        "application/pdf",
							MediaBytes:       []byte("%PDF-1.7"),
							Title:            "Spec",
							CitationsEnabled: true,
							CacheControl:     mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL,
							CacheTtl:         mgv1.CacheTtl_CACHE_TTL_5M,
						},
						{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "Read spec"},
					},
				},
				{
					Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
					Blocks: []*mgv1.CanonicalContentBlock{
						{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING, RedactedData: "EmwK_prev"},
						{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "toolu_a", ToolName: "check", ArgumentsJson: `{}`},
					},
				},
				{
					Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER,
					Blocks: []*mgv1.CanonicalContentBlock{
						// Intentionally put TEXT before TOOL_RESULT — builder must reorder TOOL_RESULT first AND clamp 1h->5m after 5m!
						{
							Kind:         mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
							Text:         "Follow-up note",
							CacheControl: mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL,
							CacheTtl:     mgv1.CacheTtl_CACHE_TTL_1H,
						},
						{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "toolu_a", Text: "checked"},
					},
				},
				{
					// Trailing assistant prefill — forbidden on Claude 4.6+ -> must be followed by synthetic USER reminder!
					Role:    mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
					Prefill: true,
					Blocks:  []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: `{"ok":`}},
				},
			},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}

	var gotThink, gotSig, gotRedacted, gotText, gotCitation string
	var gotUsage *mgv1.CanonicalUsage
	var gotStop mgv1.CanonicalStopReason
	for st.Receive() {
		ch := st.Msg().GetChunk()
		if ch == nil {
			continue
		}
		gotThink += ch.GetThinkingDelta()
		gotSig += ch.GetSignatureDelta()
		if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING {
			gotRedacted = ch.GetRedactedData()
		}
		gotText += ch.GetTextDelta()
		if ch.GetAnnotationJson() != "" {
			gotCitation = ch.GetAnnotationJson()
		}
		if ch.GetUsage() != nil {
			gotUsage = ch.GetUsage()
		}
		if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP {
			gotStop = ch.GetStopReason()
		}
	}
	if err := st.Err(); err != nil {
		t.Fatal(err)
	}

	b47 := captured["/v1/messages::claude-opus-4-7"]
	if b47["temperature"] != nil {
		t.Fatalf("claude-opus-4-7 must strip temperature even at 1.0: %+v", b47)
	}
	thMap := b47["thinking"].(map[string]any)
	if thMap["type"] != "adaptive" || thMap["display"] != "summarized" || thMap["budget_tokens"] != nil {
		t.Fatalf("claude-opus-4-7 adaptive thinking conversion failed: %+v", thMap)
	}
	outCfg := b47["output_config"].(map[string]any)
	if outCfg["effort"] != "high" || outCfg["format"] == nil {
		t.Fatalf("claude-opus-4-7 output_config failed: %+v", outCfg)
	}
	msgs47 := b47["messages"].([]any)
	// Verify `tool_result` ordered BEFORE `text` in user turn #2!
	user2Content := msgs47[2].(map[string]any)["content"].([]any)
	if user2Content[0].(map[string]any)["type"] != "tool_result" {
		t.Fatalf("expected tool_result ordered first in user message, got: %+v", user2Content)
	}
	// Verify `1h` after `5m` was automatically clamped to non-`1h` so Anthropic doesn't 400!
	if ccAfter5m, _ := user2Content[1].(map[string]any)["cache_control"].(map[string]any); ccAfter5m["ttl"] == "1h" {
		t.Fatalf("1h cache_control after 5m breakpoint violates Anthropic TTL monotonicity: %+v", ccAfter5m)
	}
	// Verify trailing assistant prefill was healed with trailing user continuation message!
	if msgs47[len(msgs47)-1].(map[string]any)["role"] != "user" {
		t.Fatalf("expected trailing assistant prefill healed to end with user role, got: %+v", msgs47[len(msgs47)-1])
	}
	if gotThink != "Adaptive CoT" || gotSig != "sig_valid_99" || gotRedacted != "EmwK_redacted" || gotText != "Answer with citation" || !strings.Contains(gotCitation, "page_location") {
		t.Fatalf("streamed blocks mismatch: think=%q sig=%q red=%q text=%q cit=%q", gotThink, gotSig, gotRedacted, gotText, gotCitation)
	}
	if gotStop != mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_PAUSE_TURN {
		t.Fatalf("expected PAUSE_TURN stop reason, got %v", gotStop)
	}
	// Verify Bedrock-style retained `input_tokens` + `1h`/`5m` cache creation + `thinking_tokens`!
	if gotUsage.GetInputTokens() != 100 || gotUsage.GetCacheReadTokens() != 500 || gotUsage.GetCacheWrite_1HTokens() != 200 || gotUsage.GetReasoningTokens() != 60 {
		t.Fatalf("usage accounting mismatch: %+v", gotUsage)
	}

	// 2. `claude-sonnet-5-5` (`disabled -> between_tools` + `xhigh -> high` cap) & `claude-opus-5-5` (`disabled -> adaptive + effort:low`)
	for _, tc := range []struct {
		model      string
		wantThType string
		wantEffort string
	}{
		{"claude-sonnet-5-5", "between_tools", "high"},
		{"claude-opus-5-5", "adaptive", "low"},
	} {
		st55, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
			Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: srv.URL, ApiKey: "sk"},
			Request: &mgv1.CanonicalGenerateRequest{
				Model: tc.model,
				Thinking: &mgv1.CanonicalThinkingConfig{
					Mode:   mgv1.ThinkingMode_THINKING_MODE_DISABLED,
					Effort: mgv1.ReasoningEffort_REASONING_EFFORT_XHIGH,
				},
				Messages: []*mgv1.CanonicalMessage{{
					Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
					Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
				}},
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		for st55.Receive() {
		}
		b55 := captured["/v1/messages::"+tc.model]
		if b55["thinking"].(map[string]any)["type"] != tc.wantThType || b55["output_config"].(map[string]any)["effort"] != tc.wantEffort {
			t.Fatalf("%s thinking/effort rule failed: thinking=%+v output_config=%+v", tc.model, b55["thinking"], b55["output_config"])
		}
	}

	// 3. GLM `/api/paas/v4` misconfiguration auto-healed to `/api/anthropic/v1/messages` + `adaptive -> enabled` downgrade & `1h` TTL strip!
	stGLM, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{
			DialectId:  service.DialectAnthropicV1,
			BaseUrl:    srv.URL + "/api/paas/v4",
			VendorHint: "glm",
			ApiKey:     "glm-key",
		},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:        "glm-4.7",
			Thinking:     &mgv1.CanonicalThinkingConfig{Mode: mgv1.ThinkingMode_THINKING_MODE_ADAPTIVE},
			CacheControl: mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL,
			CacheTtl:     mgv1.CacheTtl_CACHE_TTL_1H,
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
			}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	for stGLM.Receive() {
	}
	bGLM := captured["/api/anthropic/v1/messages::glm-4.7"]
	if bGLM == nil || bGLM["thinking"].(map[string]any)["type"] != "enabled" || bGLM["cache_control"].(map[string]any)["ttl"] != nil {
		t.Fatalf("GLM URL healing / adaptive->enabled downgrade / TTL strip failed: %+v", bGLM)
	}

	// 4. Runtime HTTP 400 `adaptive -> enabled` self-healing on unknown Claude proxy!
	stProxy, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: srv.URL, ApiKey: "sk"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "claude-opus-4-6-proxy",
			Thinking: &mgv1.CanonicalThinkingConfig{Mode: mgv1.ThinkingMode_THINKING_MODE_ADAPTIVE},
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
			}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	for stProxy.Receive() {
	}
	if proxyAdaptiveRejects.Load() != 1 || captured["/v1/messages::claude-opus-4-6-proxy"]["thinking"].(map[string]any)["type"] != "enabled" {
		t.Fatalf("proxy runtime adaptive->enabled self-healing failed: rejects=%d body=%+v", proxyAdaptiveRejects.Load(), captured["/v1/messages::claude-opus-4-6-proxy"])
	}

	// 5. `/v1/messages/count_tokens`
	cntRes, err := cl.CountUpstreamTokens(context.Background(), connect.NewRequest(&mgv1.CountUpstreamTokensRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: srv.URL, ApiKey: "sk"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:           "claude-opus-4-7",
			MaxOutputTokens: 8192,
			Temperature:     &tempOne,
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "count me"}},
			}},
		},
	}))
	if err != nil || cntRes.Msg.GetInputTokens() != 1420 || cntRes.Msg.GetEstimatedLocally() {
		t.Fatalf("count_tokens failed: %+v err=%v", cntRes, err)
	}

	// 6. Stream-Cut EOF Guard: upstream cuts off before `message_stop` -> MUST return non-nil error!
	stCut, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: srv.URL, ApiKey: "sk"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "cut-mid-stream",
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "cut"}},
			}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	for stCut.Receive() {
	}
	if stCut.Err() == nil || !strings.Contains(stCut.Err().Error(), "before message_stop") {
		t.Fatalf("expected stream-cut EOF error before message_stop, got: %v", stCut.Err())
	}
}

func TestAnthropicParallelToolsExtraBodyNativeItemsAndFailFastModels(t *testing.T) {
	cl, cleanup := newAnthropicClient(t)
	defer cleanup()
	ctx := context.Background()

	// 1. Interleaved parallel tool calls + SummaryTextDelta + ANNOTATION + NATIVE_ITEM + REFUSAL in both non-streaming & streaming inbound encoders!
	chunks := []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "msg_par", Model: "claude-opus-4-7"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, SummaryTextDelta: "Reasoning summary"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM, ItemId: "srvtu_1", NativeItemType: "server_tool_use", NativeItemJson: `{"type":"server_tool_use","id":"srvtu_1","name":"web_search","input":{"query":"vantaloom"}}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "Found docs."},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION, AnnotationJson: `{"type":"web_search_result_location","cited_text":"vantaloom","url":"https://vantaloom.dev"}`},
		// Interleaved parallel tool starts followed by interleaved deltas!
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 10, ToolCallId: "toolu_p1", ToolName: "read_file"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 11, ToolCallId: "toolu_p2", ToolName: "write_file"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 10, ToolCallId: "toolu_p1", ArgumentsJsonDelta: `{"path":`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 11, ToolCallId: "toolu_p2", ArgumentsJsonDelta: `{"path":"b.go",`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 10, ToolCallId: "toolu_p1", ArgumentsJsonDelta: `"a.go"}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 11, ToolCallId: "toolu_p2", ArgumentsJsonDelta: `"content":"ok"}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE},
	}

	nonStreamRes, err := cl.EncodeInboundStream(ctx, connect.NewRequest(&mgv1.EncodeInboundStreamRequest{
		DialectId:      service.DialectAnthropicV1,
		Stream:         false,
		RequestedModel: "claude-opus-4-7",
		Chunks:         chunks,
	}))
	if err != nil {
		t.Fatalf("EncodeInboundStream non-stream: %v", err)
	}
	var nsMsg struct {
		Content []map[string]any `json:"content"`
	}
	if err := json.Unmarshal(nonStreamRes.Msg.GetPayload(), &nsMsg); err != nil {
		t.Fatalf("unmarshal non-stream message: %v", err)
	}
	if len(nsMsg.Content) != 5 {
		t.Fatalf("expected 5 blocks (thinking, server_tool_use, text+citations, tool_use#1, tool_use#2), got %d: %+v", len(nsMsg.Content), nsMsg.Content)
	}
	if nsMsg.Content[0]["thinking"] != "Reasoning summary" {
		t.Fatalf("expected SummaryTextDelta preserved in thinking block, got %+v", nsMsg.Content[0])
	}
	if nsMsg.Content[1]["type"] != "server_tool_use" {
		t.Fatalf("expected NATIVE_ITEM preserved, got %+v", nsMsg.Content[1])
	}
	if nsMsg.Content[2]["citations"] == nil {
		t.Fatalf("expected ANNOTATION citations preserved on text block, got %+v", nsMsg.Content[2])
	}
	t1In := nsMsg.Content[3]["input"].(map[string]any)
	t2In := nsMsg.Content[4]["input"].(map[string]any)
	if t1In["path"] != "a.go" || t2In["path"] != "b.go" || t2In["content"] != "ok" {
		t.Fatalf("parallel tool calls corrupted! t1=%+v t2=%+v", nsMsg.Content[3], nsMsg.Content[4])
	}

	streamRes, err := cl.EncodeInboundStream(ctx, connect.NewRequest(&mgv1.EncodeInboundStreamRequest{
		DialectId:      service.DialectAnthropicV1,
		Stream:         true,
		RequestedModel: "claude-opus-4-7",
		Chunks:         chunks,
	}))
	if err != nil {
		t.Fatalf("EncodeInboundStream stream: %v", err)
	}
	sseStr := string(streamRes.Msg.GetPayload())
	if !strings.Contains(sseStr, `"citations_delta"`) || !strings.Contains(sseStr, `"server_tool_use"`) {
		t.Fatalf("expected citations_delta and server_tool_use in SSE output:\n%s", sseStr)
	}
	// Tool 1 is opened at index 3, Tool 2 at index 4; deltas must route to index 3 and index 4 respectively!
	if !strings.Contains(sseStr, `{"delta":{"partial_json":"\"a.go\"}","type":"input_json_delta"},"index":3`) ||
		!strings.Contains(sseStr, `{"delta":{"partial_json":"\"content\":\"ok\"}","type":"input_json_delta"},"index":4`) {
		t.Fatalf("streaming parallel tool deltas routed to wrong block index!\n%s", sseStr)
	}

	// 2. Malformed ExtraBodyJson must fail fast; valid ExtraBodyJson must merge into /v1/messages!
	var gotCustomField any
	mockSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" || r.URL.Path == "/v1/messages/count_tokens" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"invalid x-api-key"}}`))
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		gotCustomField = m["custom_vendor_flag"]
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"m1","type":"message","model":"claude-sonnet-4-6","stop_reason":"end_turn","content":[{"type":"text","text":"ok"}],"usage":{"input_tokens":5,"output_tokens":2}}`))
	}))
	defer mockSrv.Close()

	badExtraSt, err := cl.StreamUpstream(ctx, connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: mockSrv.URL, ApiKey: "sk"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:         "claude-sonnet-4-6",
			ExtraBodyJson: `{"broken_json":`,
			Messages:      []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}}},
		},
	}))
	if err == nil {
		for badExtraSt.Receive() {
		}
		if badExtraSt.Err() == nil {
			t.Fatalf("expected malformed ExtraBodyJson to fail fast with error")
		}
	}

	goodExtraSt, err := cl.StreamUpstream(ctx, connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: mockSrv.URL, ApiKey: "sk", DisableStreaming: true},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:         "claude-sonnet-4-6",
			ExtraBodyJson: `{"custom_vendor_flag":"enabled_123"}`,
			Messages:      []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	for goodExtraSt.Receive() {
	}
	if err := goodExtraSt.Err(); err != nil || gotCustomField != "enabled_123" {
		t.Fatalf("expected ExtraBodyJson merged into /v1/messages, got=%v err=%v", gotCustomField, err)
	}

	// 3. ListDialectModels and CountUpstreamTokens must propagate HTTP 401 instead of swallowing!
	if _, err := cl.ListDialectModels(ctx, connect.NewRequest(&mgv1.ListDialectModelsRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: mockSrv.URL, ApiKey: "bad"},
	})); err == nil {
		t.Fatalf("expected ListDialectModels to propagate HTTP 401 error")
	}
	if _, err := cl.CountUpstreamTokens(ctx, connect.NewRequest(&mgv1.CountUpstreamTokensRequest{
		Target:  &mgv1.DialectUpstreamTarget{DialectId: service.DialectAnthropicV1, BaseUrl: mockSrv.URL, ApiKey: "bad"},
		Request: &mgv1.CanonicalGenerateRequest{Model: "claude-sonnet-4-6"},
	})); err == nil {
		t.Fatalf("expected CountUpstreamTokens to propagate HTTP 401 error instead of len/4 estimate")
	}
}
