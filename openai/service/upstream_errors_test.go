package service_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	"vantaloom.dev/plugins/models/openai/service"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// streamOnce sends one request to the dialect and gathers what came back.
func streamOnce(t *testing.T, target *mgv1.DialectUpstreamTarget, req *mgv1.CanonicalGenerateRequest) ([]*mgv1.CanonicalStreamChunk, *mgv1.DialectUpstreamError) {
	t.Helper()
	cl, cleanup := newTestClient(t)
	defer cleanup()
	st, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{Target: target, Request: req}))
	if err != nil {
		t.Fatal(err)
	}
	var chunks []*mgv1.CanonicalStreamChunk
	var upErr *mgv1.DialectUpstreamError
	for st.Receive() {
		if e := st.Msg().GetUpstreamError(); e != nil {
			upErr = e
			continue
		}
		chunks = append(chunks, st.Msg().GetChunk())
	}
	return chunks, upErr
}

func hiRequest() *mgv1.CanonicalGenerateRequest {
	return &mgv1.CanonicalGenerateRequest{
		Model: "m",
		Messages: []*mgv1.CanonicalMessage{{
			Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
			Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
		}},
	}
}

// L76 §4 #36 (§6-2): the 12-17 2capi shape — HTTP 200 with the error in an SSE frame or a JSON body — is classified by
// its type, keeps the upstream's words, says it came in the body, and is no longer stamped 502 for every type.
func TestChatInBodyErrorsAreClassifiedAndReadable(t *testing.T) {
	cases := []struct {
		name, contentType, body string
		wantStatus              uint32
		wantRetryable           bool
		wantText                string
	}{
		{"sse api_error", "text/event-stream", "data: {\"error\":{\"type\":\"api_error\",\"message\":\"The upstream request failed\"}}\n\n", 502, true, "The upstream request failed"},
		{"json api_error", "application/json", `{"error":{"type":"api_error","message":"The upstream request failed"}}`, 502, true, "The upstream request failed"},
		{"json invalid request", "application/json", `{"error":{"type":"invalid_request_error","message":"tools[3].function: missing field"}}`, 400, false, "missing field"},
		{"sse rate limit", "text/event-stream", "data: {\"error\":{\"code\":\"rate_limit_exceeded\",\"message\":\"slow down\"}}\n\n", 429, true, "slow down"},
		{"sse context overflow", "text/event-stream", "data: {\"error\":{\"type\":\"invalid_request_error\",\"code\":\"context_length_exceeded\",\"message\":\"maximum context length is 8192\"}}\n\n", 400, false, "maximum context length"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer up.Close()
			_, upErr := streamOnce(t, &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: up.URL + "/v1", ApiKey: "sk"}, hiRequest())
			if upErr == nil {
				t.Fatal("expected an upstream error")
			}
			if upErr.GetHttpStatus() != tc.wantStatus || upErr.GetRetryable() != tc.wantRetryable || !upErr.GetInBody() {
				t.Fatalf("status/retryable/in_body = %d/%v/%v, want %d/%v/true", upErr.GetHttpStatus(), upErr.GetRetryable(), upErr.GetInBody(), tc.wantStatus, tc.wantRetryable)
			}
			if !strings.HasPrefix(upErr.GetMessage(), llmwire.InBodyFailurePrefix) || !strings.Contains(upErr.GetMessage(), tc.wantText) {
				t.Fatalf("message = %q", upErr.GetMessage())
			}
		})
	}
}

// L76 §4 #48 (§6-2b): a non-streaming openai-responses answer is read by what the body holds. Before, any body that
// was not a bare Response object came out as an empty "success" (`resp_stream`, no output, zero usage).
func TestResponsesUpstreamBodiesAreReadByContent(t *testing.T) {
	const sse = "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_s\",\"model\":\"m\"}}\n\n" +
		"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n" +
		"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_s\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n"
	const plain = `{"id":"resp_j","object":"response","status":"completed","model":"m","output":[{"type":"message","id":"msg_1","role":"assistant","content":[{"type":"output_text","text":"hi there","annotations":[]}]}],"usage":{"input_tokens":5,"output_tokens":2}}`
	cases := []struct {
		name, contentType, body string
		wantText                string
		wantErr                 string
	}{
		{"sse labelled json", "application/json", sse, "hello", ""},
		{"wrapped object", "application/json", `{"data":` + plain + `}`, "", "不是 Response 对象"},
		{"plain text", "application/json", "upstream says no", "", "既不是 JSON 也不是 SSE"},
		{"normal response", "application/json", plain, "hi there", ""},
		{"completed but empty", "application/json", `{"id":"resp_e","object":"response","status":"completed","output":[]}`, "", "空的 Response"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer up.Close()
			target := &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIResponses, BaseUrl: up.URL + "/v1", ApiKey: "sk", DisableStreaming: true}
			chunks, upErr := streamOnce(t, target, hiRequest())
			if tc.wantErr != "" {
				if upErr == nil || !strings.Contains(upErr.GetMessage(), tc.wantErr) {
					t.Fatalf("want error %q, got %+v (chunks %d)", tc.wantErr, upErr, len(chunks))
				}
				for _, ch := range chunks {
					if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP {
						t.Fatalf("an unreadable answer must not end as a success")
					}
				}
				return
			}
			if upErr != nil {
				t.Fatalf("unexpected error: %+v", upErr)
			}
			var text strings.Builder
			sawUsage := false
			for _, ch := range chunks {
				text.WriteString(ch.GetTextDelta())
				if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE && ch.GetUsage().GetOutputTokens() > 0 {
					sawUsage = true
				}
			}
			if text.String() != tc.wantText || !sawUsage {
				t.Fatalf("text %q usage %v", text.String(), sawUsage)
			}
		})
	}
}

// L76 §4 #49: previous_response_not_found is reported, not retried without previous_response_id.
func TestResponsesPreviousResponseNotFoundIsSurfaced(t *testing.T) {
	var hits atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"type":"invalid_request_error","code":"previous_response_not_found","message":"Previous response with id 'resp_old' not found."}}`))
	}))
	defer up.Close()
	req := hiRequest()
	req.PreviousResponseId = "resp_old"
	_, upErr := streamOnce(t, &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIResponses, BaseUrl: up.URL + "/v1", ApiKey: "sk"}, req)
	if upErr == nil || upErr.GetHttpStatus() != 400 || upErr.GetCode() != "previous_response_not_found" || !strings.Contains(upErr.GetMessage(), "resp_old") {
		t.Fatalf("want a surfaced previous_response_not_found, got %+v", upErr)
	}
	if hits.Load() != 1 {
		t.Fatalf("the request must not be silently retried without previous_response_id: hits=%d", hits.Load())
	}
}

// L76 §4 #40 (§6-8): an OpenAI-style usage (prompt_tokens include cached ones) becomes canonical uncached input +
// cache + whole prompt; a Responses / Chat client still gets the whole prompt with cached_tokens inside it.
func TestOpenAIUsageIsSplitOnce(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"c\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":5,\"prompt_tokens_details\":{\"cached_tokens\":800}}}\n\ndata: [DONE]\n\n"))
	}))
	defer up.Close()
	chunks, upErr := streamOnce(t, &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: up.URL + "/v1", ApiKey: "sk"}, hiRequest())
	if upErr != nil {
		t.Fatal(upErr)
	}
	var usage *mgv1.CanonicalUsage
	for _, ch := range chunks {
		if ch.GetUsage() != nil {
			usage = ch.GetUsage()
		}
	}
	if usage.GetInputTokens() != 200 || usage.GetPromptTokens() != 1000 || usage.GetCacheReadTokens() != 800 {
		t.Fatalf("usage = %+v", usage)
	}
}

// L76 §4 #33 (§6-11): two calls that both come with index 0 but different ids are two calls, not one call with the
// arguments glued together.
func TestChatCallsSharingAnIndexStayApart(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		frames := []string{
			`{"id":"c","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"read","arguments":"{\"p\":"}}]}}]}`,
			`{"id":"c","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"a\"}"}}]}}]}`,
			`{"id":"c","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_b","type":"function","function":{"name":"read","arguments":"{\"p\":\"b\"}"}}]}}]}`,
			`{"id":"c","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		}
		for _, f := range frames {
			_, _ = w.Write([]byte("data: " + f + "\n\n"))
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer up.Close()
	chunks, upErr := streamOnce(t, &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: up.URL + "/v1", ApiKey: "sk"}, hiRequest())
	if upErr != nil {
		t.Fatal(upErr)
	}
	args := map[string]string{}
	var order []string
	idByBlock := map[uint32]string{}
	for _, ch := range chunks {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			order = append(order, ch.GetToolCallId())
			idByBlock[ch.GetBlockIndex()] = ch.GetToolCallId()
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			args[idByBlock[ch.GetBlockIndex()]] += ch.GetArgumentsJsonDelta()
		}
	}
	if strings.Join(order, ",") != "call_a,call_b" || args["call_a"] != `{"p":"a"}` || args["call_b"] != `{"p":"b"}` {
		t.Fatalf("calls %v args %v", order, args)
	}
}
