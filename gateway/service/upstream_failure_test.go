package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/llmwire"
)

// failingGateway is a gateway whose only route ("flaky", one target) answers with upErr every time (or with text
// once `failures` attempts have failed, when failures > 0).
func failingGateway(t *testing.T, dialectID, inboundPath string, upErr func() *mgv1.DialectUpstreamError, failures int32) (*Handler, *httptest.Server, *atomic.Int32) {
	t.Helper()
	hits := &atomic.Int32{}
	d := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   dialectID,
		inboundPath: inboundPath,
		onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			n := hits.Add(1)
			if failures > 0 && n > failures {
				_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "resp_ok"}})
				_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "ok"}})
				return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP}})
			}
			return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: upErr()})
		},
	})
	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{dialectID: d},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	_, _ = gw.UpsertRoute(context.Background(), connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "r-flaky",
			ModelPattern: "flaky",
			Enabled:      true,
			Targets:      []*mgv1.RouteTarget{{TargetId: "t1", DialectId: dialectID, UpstreamModel: "flaky", Enabled: true}},
		},
	}))
	mux := http.NewServeMux()
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return gw, srv, hits
}

func postProxy(t *testing.T, srv *httptest.Server, path, body string) (int, map[string]any, string) {
	t.Helper()
	resp, err := srv.Client().Post(srv.URL+"/v3/llm-proxy"+path, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var parsed map[string]any
	_ = json.Unmarshal(raw, &parsed)
	return resp.StatusCode, parsed, string(raw)
}

// L76 §6-2: the 12-17 case. An upstream that answers 200 with `api_error` in the body reaches Codex as a retryable 502
// whose message says the upstream put the error in the body — on every attempt, never rewritten to 424, and the
// single-target route keeps taking requests.
func TestInBodyUpstreamErrorReachesTheAgentReadably(t *testing.T) {
	_, srv, hits := failingGateway(t, "openai-responses", "/v1/responses", func() *mgv1.DialectUpstreamError {
		return llmwire.InBodyUpstreamError("api_error", "", "The upstream request failed", false)
	}, 0)
	for i := 1; i <= 4; i++ {
		status, body, raw := postProxy(t, srv, "/v1/responses", `{"model":"flaky","input":"hi","stream":true}`)
		if status != http.StatusBadGateway {
			t.Fatalf("attempt %d: status %d, want 502 (never 424): %s", i, status, raw)
		}
		errObj, _ := body["error"].(map[string]any)
		msg, _ := errObj["message"].(string)
		if errObj["code"] != "server_error" || !strings.Contains(msg, "上游返回 HTTP 200") || !strings.Contains(msg, "The upstream request failed") {
			t.Fatalf("attempt %d: error body %s", i, raw)
		}
	}
	if hits.Load() != 4 {
		t.Fatalf("every attempt must reach the upstream: hits=%d", hits.Load())
	}
}

// L76 §6-9 / §4 #39: a context overflow reaches each client the way it compacts on.
func TestContextOverflowSpeaksEachClientsLanguage(t *testing.T) {
	overflow := func() *mgv1.DialectUpstreamError {
		return llmwire.HTTPErrorUpstreamError(400, `{"error":{"type":"invalid_request_error","code":"context_length_exceeded","message":"This model's maximum context length is 8192 tokens."}}`, 0)
	}
	for _, tc := range []struct{ dialect, path, body string }{
		{"openai-responses", "/v1/responses", `{"model":"flaky","input":"hi","stream":true}`},
		{"openai-v1", "/v1/chat/completions", `{"model":"flaky","prompt":"hi","stream":true}`},
		{"anthropic-v1", "/v1/messages", `{"model":"flaky","prompt":"hi","stream":true}`},
	} {
		_, srv, _ := failingGateway(t, tc.dialect, tc.path, overflow, 0)
		status, body, raw := postProxy(t, srv, tc.path, tc.body)
		if status != http.StatusBadRequest {
			t.Fatalf("%s: status %d: %s", tc.dialect, status, raw)
		}
		errObj, _ := body["error"].(map[string]any)
		if tc.dialect == "anthropic-v1" {
			msg, _ := errObj["message"].(string)
			if body["type"] != "error" || errObj["type"] != "invalid_request_error" || !strings.HasPrefix(msg, "prompt is too long") {
				t.Fatalf("anthropic: %s", raw)
			}
			continue
		}
		if errObj["code"] != "context_length_exceeded" || errObj["type"] != "invalid_request_error" {
			t.Fatalf("%s: %s", tc.dialect, raw)
		}
	}
}

// L76 §6-9: after output started, a Responses client gets a full response.failed (id, status, code by class).
func TestMidStreamFailureIsAResponsesFailedFrame(t *testing.T) {
	d := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "openai-responses",
		inboundPath: "/v1/responses",
		onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "resp_abc"}})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "part"}})
			return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: llmwire.InBodyUpstreamError("", "rate_limit_exceeded", "slow down", true)})
		},
	})
	gw, err := NewHandler(t.TempDir(), Options{DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-responses": d}})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	_, _ = gw.UpsertRoute(context.Background(), connect.NewRequest(&mgv1.UpsertRouteRequest{Route: &mgv1.ModelRoute{
		RouteId: "r", ModelPattern: "m", Enabled: true,
		Targets: []*mgv1.RouteTarget{{TargetId: "t", DialectId: "openai-responses", UpstreamModel: "m", Enabled: true}},
	}}))
	mux := http.NewServeMux()
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	_, _, raw := postProxy(t, srv, "/v1/responses", `{"model":"m","input":"hi","stream":true}`)
	if !strings.Contains(raw, "event: response.failed") || !strings.Contains(raw, `"id":"resp_abc"`) ||
		!strings.Contains(raw, `"status":"failed"`) || !strings.Contains(raw, `"code":"rate_limit_exceeded"`) {
		t.Fatalf("mid-stream failure frame:\n%s", raw)
	}
}

// L79 seam: the failure policy alone decides same-target retries, and the final error counts the attempts.
func TestFailurePolicyRetriesAndCountsAttempts(t *testing.T) {
	serverErr := func() *mgv1.DialectUpstreamError {
		return llmwire.InBodyUpstreamError("server_error", "", "try again", false)
	}
	// Default policy: one attempt, no gateway retry (the agent retries on its own).
	gw, _, hits := failingGateway(t, "openai-v1", "/v1/chat/completions", serverErr, 0)
	_, err := gw.Generate(context.Background(), connect.NewRequest(&mgv1.GenerateRequest{Request: &mgv1.CanonicalGenerateRequest{
		Model: "flaky", Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "x"}}}},
	}}))
	if err == nil || hits.Load() != 1 || strings.Contains(err.Error(), "共尝试") {
		t.Fatalf("default policy: err=%v hits=%d", err, hits.Load())
	}

	// Two same-target retries: the third attempt succeeds.
	gw2, _, hits2 := failingGateway(t, "openai-v1", "/v1/chat/completions", serverErr, 2)
	setGlobalRetry(t, gw2, fastRetries(2))
	res, err := gw2.Generate(context.Background(), connect.NewRequest(&mgv1.GenerateRequest{Request: &mgv1.CanonicalGenerateRequest{
		Model: "flaky", Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "x"}}}},
	}}))
	if err != nil || hits2.Load() != 3 || res.Msg.GetMessage().GetBlocks()[0].GetText() != "ok" {
		t.Fatalf("retry policy: res=%v err=%v hits=%d", res, err, hits2.Load())
	}

	// Always failing with retries: the error says how many attempts there were.
	gw3, _, hits3 := failingGateway(t, "openai-v1", "/v1/chat/completions", serverErr, 0)
	setGlobalRetry(t, gw3, fastRetries(2))
	_, err = gw3.Generate(context.Background(), connect.NewRequest(&mgv1.GenerateRequest{Request: &mgv1.CanonicalGenerateRequest{
		Model: "flaky", Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "x"}}}},
	}}))
	if err == nil || hits3.Load() != 3 || !strings.Contains(err.Error(), "共尝试 3 次，重试 2 次 / 3 attempts, 2 retries") || !strings.Contains(err.Error(), "try again") {
		t.Fatalf("attempt count: err=%v hits=%d", err, hits3.Load())
	}

	// An invalid request is never retried, whatever the policy.
	gw4, _, hits4 := failingGateway(t, "openai-v1", "/v1/chat/completions", func() *mgv1.DialectUpstreamError {
		return llmwire.InBodyUpstreamError("invalid_request_error", "", "bad tools", false)
	}, 0)
	setGlobalRetry(t, gw4, fastRetries(2))
	_, err = gw4.Generate(context.Background(), connect.NewRequest(&mgv1.GenerateRequest{Request: &mgv1.CanonicalGenerateRequest{
		Model: "flaky", Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "x"}}}},
	}}))
	if err == nil || hits4.Load() != 1 || connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("invalid request: err=%v hits=%d", err, hits4.Load())
	}
}

// A switched-off protocol plugin is named, not retried and not held against the target, on the way in and on the way out.
func TestProtocolPluginOff(t *testing.T) {
	kernel := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = connect.NewErrorWriter().Write(w, r, connect.NewError(connect.CodeUnavailable, errors.New("capability provider unavailable: "+r.Header.Get("X-Vantaloom-Capability"))))
	}))
	defer kernel.Close()
	codex := startDialectTestClient(t, &syntheticDialectServer{dialectID: "openai-responses", inboundPath: "/v1/responses"})
	gw, err := NewHandler(t.TempDir(), Options{KernelURL: kernel.URL, HTTPClient: kernel.Client(), DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-responses": codex}})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	_, _ = gw.UpsertRoute(context.Background(), connect.NewRequest(&mgv1.UpsertRouteRequest{Route: &mgv1.ModelRoute{
		RouteId: "r", ModelPattern: "m", Enabled: true,
		Targets: []*mgv1.RouteTarget{{TargetId: "t", DialectId: "anthropic-v1", UpstreamModel: "m", Enabled: true}},
	}}))
	mux := http.NewServeMux()
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	for path, want := range map[string]int{"/v1/responses": http.StatusFailedDependency, "/v1/messages": http.StatusNotFound} {
		status, _, raw := postProxy(t, srv, path, `{"model":"m","input":"hi","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`)
		if status != want || !strings.Contains(raw, dialectOffPhrase) {
			t.Errorf("%s: status %d: %s", path, status, raw)
		}
	}
	if snap := gw.trackerFor("r", "t").snapshot("t", 0); snap.GetConsecutiveFailures() != 0 {
		t.Fatalf("counted against the target: %+v", snap)
	}
}

// A request the dialect cannot express for its upstream (tool with no counterpart, previous_response_id on a stateless
// upstream) is the client's 400: not retried, not counted against the target.
func TestDialectBuildErrorIsTheRequestsFault(t *testing.T) {
	var hits atomic.Int32
	d := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "openai-responses",
		inboundPath: "/v1/responses",
		onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, _ *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			hits.Add(1)
			return connect.NewError(connect.CodeInvalidArgument, errors.New("工具 `local_shell` 在 OpenAI Chat Completions 里没有对应"))
		},
	})
	gw, err := NewHandler(t.TempDir(), Options{DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-responses": d}})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	_, _ = gw.UpsertRoute(context.Background(), connect.NewRequest(&mgv1.UpsertRouteRequest{Route: &mgv1.ModelRoute{
		RouteId: "r", ModelPattern: "m", Enabled: true,
		Targets: []*mgv1.RouteTarget{{TargetId: "t", DialectId: "openai-responses", UpstreamModel: "m", Enabled: true}},
	}}))
	mux := http.NewServeMux()
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	status, body, raw := postProxy(t, srv, "/v1/responses", `{"model":"m","input":"hi","stream":true}`)
	errObj, _ := body["error"].(map[string]any)
	if status != http.StatusBadRequest || errObj["code"] != "invalid_prompt" || !strings.Contains(raw, "local_shell") {
		t.Fatalf("status %d: %s", status, raw)
	}
	if snap := gw.trackerFor("r", "t").snapshot("t", 0); snap.GetConsecutiveFailures() != 0 || hits.Load() != 1 {
		t.Fatalf("a request error must not count against the target: %+v hits=%d", snap, hits.Load())
	}
}
