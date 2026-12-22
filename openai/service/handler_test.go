package service_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"github.com/gorilla/websocket"

	"vantaloom.dev/plugins/models/openai/service"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
)

func newTestClient(t *testing.T) (model_gatewayv1connect.LlmDialectServiceClient, func()) {
	t.Helper()
	svc := service.NewHandler(nil)
	mux := http.NewServeMux()
	path, h := model_gatewayv1connect.NewLlmDialectServiceHandler(svc)
	mux.Handle(path, h)
	srv := httptest.NewServer(mux)
	cl := model_gatewayv1connect.NewLlmDialectServiceClient(srv.Client(), srv.URL)
	return cl, func() {
		svc.Close()
		srv.Close()
	}
}

func TestResponsesWebSocketMultiplexingNullOutputAndFallback(t *testing.T) {
	cl, cleanup := newTestClient(t)
	defer cleanup()

	var wsHandshakes atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}

	wsUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/responses":
			if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
				if r.Header.Get("OpenAI-Beta") != "responses_websockets=2026-02-06" {
					t.Errorf("missing OpenAI-Beta ws header: %q", r.Header.Get("OpenAI-Beta"))
				}
				wsHandshakes.Add(1)
				respHdr := make(http.Header)
				respHdr.Set("x-codex-turn-state", "ts-handshake-1")
				conn, err := upgrader.Upgrade(w, r, respHdr)
				if err != nil {
					return
				}
				defer conn.Close()

				var writeMu sync.Mutex
				sendJSON := func(v map[string]any) {
					writeMu.Lock()
					_ = conn.WriteJSON(v)
					writeMu.Unlock()
				}

				for {
					_, raw, err := conn.ReadMessage()
					if err != nil {
						return
					}
					var req map[string]any
					if json.Unmarshal(raw, &req) != nil {
						return
					}
					if req["type"] != "response.create" {
						t.Errorf("expected type=response.create, got %v", req["type"])
					}
					lane, _ := req["stream_id"].(string)
					go func(streamID string) {
						sendJSON(map[string]any{
							"type":      "response.metadata",
							"stream_id": streamID,
							"headers":   map[string]any{"x-codex-turn-state": "ts-frame-" + streamID},
						})
						sendJSON(map[string]any{
							"type":      "response.created",
							"stream_id": streamID,
							"response":  map[string]any{"id": "resp_" + streamID, "model": "gpt-5.4"},
						})
						sendJSON(map[string]any{
							"type":         "response.output_item.added",
							"stream_id":    streamID,
							"output_index": 0,
							"item": map[string]any{
								"id":      "fc_" + streamID,
								"type":    "function_call",
								"call_id": "call_" + streamID,
								"name":    "exec_cmd",
							},
						})
						sendJSON(map[string]any{
							"type":         "response.function_call_arguments.delta",
							"stream_id":    streamID,
							"output_index": 0,
							"item_id":      "fc_" + streamID,
							"call_id":      "call_" + streamID,
							"delta":        `{"lane":"`,
						})
						sendJSON(map[string]any{
							"type":         "response.function_call_arguments.done",
							"stream_id":    streamID,
							"output_index": 0,
							"item_id":      "fc_" + streamID,
							"call_id":      "call_" + streamID,
							"name":         "exec_cmd",
							"arguments":    fmt.Sprintf(`{"lane":%q}`, streamID),
						})
						sendJSON(map[string]any{
							"type":         "response.output_item.done",
							"stream_id":    streamID,
							"output_index": 0,
							"item": map[string]any{
								"id":        "fc_" + streamID,
								"type":      "function_call",
								"call_id":   "call_" + streamID,
								"name":      "exec_cmd",
								"arguments": fmt.Sprintf(`{"lane":%q}`, streamID),
							},
						})
						sendJSON(map[string]any{
							"type":         "response.output_item.done",
							"stream_id":    streamID,
							"output_index": 1,
							"item": map[string]any{
								"id":                "rs_" + streamID,
								"type":              "reasoning",
								"encrypted_content": "enc_" + streamID,
							},
						})
						// Terminal WS event intentionally omits `output` (`null`) — decoder must reconstruct from `output_item.done`!
						sendJSON(map[string]any{
							"type":      "response.completed",
							"stream_id": streamID,
							"response": map[string]any{
								"id":     "resp_" + streamID,
								"model":  "gpt-5.4",
								"status": "completed",
								"output": nil,
								"usage": map[string]any{
									"input_tokens":          120,
									"output_tokens":         30,
									"input_tokens_details":  map[string]any{"cached_tokens": 100, "cache_write_tokens": 20},
									"output_tokens_details": map[string]any{"reasoning_tokens": 15},
								},
							},
						})
					}(lane)
				}
			}
		case "/v1/responses/input_tokens":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"object":"response.input_tokens","input_tokens":777}`))
		case "/v1/responses/compact":
			raw, _ := io.ReadAll(r.Body)
			if strings.Contains(string(raw), `"stream"`) || strings.Contains(string(raw), `"store"`) {
				t.Errorf("compact request must strip stream & store: %s", string(raw))
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"resp_c1","object":"response.compaction","output":[{"id":"msg_0","type":"message","role":"user","content":[{"type":"input_text","text":"goal"}]},{"id":"cmp_1","type":"compaction","encrypted_content":"gAAAA_compacted"}],"usage":{"input_tokens":500,"output_tokens":50}}`))
		}
	}))
	defer wsUpstream.Close()

	// Run 2 concurrent `stream_id` lanes over ONE pooled WebSocket connection!
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, lane := range []string{"lane-A", "lane-B"} {
		wg.Add(1)
		go func(laneID string) {
			defer wg.Done()
			st, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
				Target: &mgv1.DialectUpstreamTarget{
					DialectId:     service.DialectOpenAIResponses,
					BaseUrl:       wsUpstream.URL,
					UpstreamModel: "gpt-5.4",
					ApiKey:        "sk-ws-test",
					TransportMode: mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET,
					CodexMode:     true,
				},
				Request: &mgv1.CanonicalGenerateRequest{
					Model:    "gpt-5.4",
					StreamId: laneID,
					Messages: []*mgv1.CanonicalMessage{{
						Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
						Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
					}},
					Tools: []*mgv1.CanonicalToolDefinition{{
						Name:            "exec_cmd",
						InputSchemaJson: `{"type":"object","properties":{"lane":{"type":"string"}}}`,
					}},
				},
			}))
			if err != nil {
				errs <- err
				return
			}
			var argsAcc strings.Builder
			var gotEncrypted, gotTurnState string
			var stopReason mgv1.CanonicalStopReason
			for st.Receive() {
				ch := st.Msg().GetChunk()
				if ch == nil {
					continue
				}
				switch ch.GetKind() {
				case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA:
					if ch.GetTurnStateToken() != "" {
						gotTurnState = ch.GetTurnStateToken()
					}
				case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
					argsAcc.WriteString(ch.GetArgumentsJsonDelta())
				case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
					gotEncrypted = ch.GetRedactedData()
				case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
					stopReason = ch.GetStopReason()
				}
			}
			if err := st.Err(); err != nil {
				errs <- err
				return
			}
			wantArgs := fmt.Sprintf(`{"lane":%q}`, laneID)
			if argsAcc.String() != wantArgs {
				errs <- fmt.Errorf("lane %s args mismatch (check CompleteAt replace!): got %q want %q", laneID, argsAcc.String(), wantArgs)
				return
			}
			if gotEncrypted != "enc_"+laneID {
				errs <- fmt.Errorf("lane %s missing encrypted reasoning from output_item.done: %q", laneID, gotEncrypted)
				return
			}
			if gotTurnState != "ts-frame-"+laneID {
				errs <- fmt.Errorf("lane %s turn state mismatch: %q", laneID, gotTurnState)
				return
			}
			if stopReason != mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE {
				errs <- fmt.Errorf("lane %s expected TOOL_USE stop reason, got %v", laneID, stopReason)
			}
		}(lane)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	// Verify connection reuse: 2 sequential/concurrent requests use at most 2 dials initially and reuse 1 socket on subsequent turn!
	before := wsHandshakes.Load()
	stReuse, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{
			DialectId:     service.DialectOpenAIResponses,
			BaseUrl:       wsUpstream.URL,
			UpstreamModel: "gpt-5.4",
			ApiKey:        "sk-ws-test",
			TransportMode: mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET,
			CodexMode:     true,
		},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "gpt-5.4",
			StreamId: "lane-reuse",
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "again"}},
			}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	for stReuse.Receive() {
	}
	if wsHandshakes.Load() != before {
		t.Fatalf("expected pooled WebSocket reuse with zero extra handshakes (before=%d after=%d)", before, wsHandshakes.Load())
	}

	// Verify `/v1/responses/input_tokens` & `/v1/responses/compact`
	cntRes, err := cl.CountUpstreamTokens(context.Background(), connect.NewRequest(&mgv1.CountUpstreamTokensRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIResponses, BaseUrl: wsUpstream.URL, ApiKey: "sk"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hello"}},
			}},
		},
	}))
	if err != nil || cntRes.Msg.GetInputTokens() != 777 || cntRes.Msg.GetEstimatedLocally() {
		t.Fatalf("unexpected input_tokens response: %+v err=%v", cntRes, err)
	}

	cmpRes, err := cl.CompactUpstreamContext(context.Background(), connect.NewRequest(&mgv1.CompactUpstreamContextRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIResponses, BaseUrl: wsUpstream.URL, ApiKey: "sk"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "long"}},
			}},
		},
	}))
	if err != nil || len(cmpRes.Msg.GetCompactedMessages()) != 2 || cmpRes.Msg.GetCompactedMessages()[1].GetBlocks()[0].GetRedactedData() != "gAAAA_compacted" {
		t.Fatalf("unexpected compact response: %+v err=%v", cmpRes, err)
	}

	// Verify Fail-Fast WebSocket error (ZERO silent fallback to HTTP SSE!) when `TransportMode == WEBSOCKET` fails handshake!
	var wsRejectHits, httpFallbackHits atomic.Int32
	fallbackSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
			wsRejectHits.Add(1)
			http.Error(w, "websocket unsupported here", http.StatusUpgradeRequired) // 426
			return
		}
		httpFallbackHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r_http\",\"model\":\"gpt-5.4\"}}\n\n"))
	}))
	defer fallbackSrv.Close()

	stFb, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{
			DialectId:     service.DialectOpenAIResponses,
			BaseUrl:       fallbackSrv.URL,
			UpstreamModel: "gpt-5.4",
			ApiKey:        "sk",
			TransportMode: mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET,
		},
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "test"}},
			}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	var gotWSUpErr *mgv1.DialectUpstreamError
	for stFb.Receive() {
		if stFb.Msg().GetUpstreamError() != nil {
			gotWSUpErr = stFb.Msg().GetUpstreamError()
		}
	}
	if gotWSUpErr == nil || gotWSUpErr.GetHttpStatus() != http.StatusUpgradeRequired {
		t.Fatalf("expected fail-fast WS 426 upstream error, got: %+v", gotWSUpErr)
	}
	if wsRejectHits.Load() != 1 || httpFallbackHits.Load() != 0 {
		t.Fatalf("expected 1 WS attempt and ZERO silent HTTP SSE fallback hits; got ws=%d http=%d", wsRejectHits.Load(), httpFallbackHits.Load())
	}
}

func TestOpenAIWSProxyIsolationParallelToolsExtraBodyNativeItemsAndFailFast(t *testing.T) {
	cl, cleanup := newTestClient(t)
	defer cleanup()
	ctx := context.Background()

	// 1. WebSocket Proxy Pool Key Isolation & Dialer Proxy Routing (plus malformed proxy fail-fast!)
	var proxyConnects atomic.Int32
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	wsTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, raw, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var req map[string]any
			if json.Unmarshal(raw, &req) != nil {
				return
			}
			_ = conn.WriteJSON(map[string]any{
				"type":     "response.created",
				"response": map[string]any{"id": "resp_px", "model": "gpt-5.4"},
			})
			_ = conn.WriteJSON(map[string]any{
				"type":  "response.output_text.delta",
				"delta": fmt.Sprintf("custom_flag=%v", req["custom_ws_flag"]),
			})
			_ = conn.WriteJSON(map[string]any{
				"type":     "response.completed",
				"response": map[string]any{"id": "resp_px", "model": "gpt-5.4", "status": "completed", "output": []any{}},
			})
		}
	}))
	defer wsTarget.Close()

	httpProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Plain HTTP `ws://` upgrade through HTTP proxy uses GET with full target URL!
		proxyConnects.Add(1)
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", 500)
			return
		}
		upHost := strings.TrimPrefix(wsTarget.URL, "http://")
		upConn, err := (&net.Dialer{}).DialContext(r.Context(), "tcp", upHost)
		if err != nil {
			http.Error(w, err.Error(), 502)
			return
		}
		clientConn, buf, err := hj.Hijack()
		if err != nil {
			upConn.Close()
			return
		}
		if r.Method == http.MethodConnect {
			_, _ = clientConn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		} else {
			r.RequestURI = ""
			_ = r.Write(upConn)
		}
		go func() {
			defer upConn.Close()
			defer clientConn.Close()
			if buf.Reader.Buffered() > 0 {
				b, _ := buf.Peek(buf.Reader.Buffered())
				_, _ = upConn.Write(b)
			}
			_, _ = io.Copy(upConn, clientConn)
		}()
		_, _ = io.Copy(clientConn, upConn)
	}))
	defer httpProxy.Close()

	// Direct WS call (empty OutboundProxyUrl -> 0 proxy hits), followed by Proxied WS call (must NOT reuse direct pooled socket -> 1 proxy hit!) + ExtraBodyJson!
	for _, proxyURL := range []string{"", httpProxy.URL} {
		st, err := cl.StreamUpstream(ctx, connect.NewRequest(&mgv1.StreamUpstreamRequest{
			Target: &mgv1.DialectUpstreamTarget{
				DialectId:        service.DialectOpenAIResponses,
				BaseUrl:          wsTarget.URL,
				UpstreamModel:    "gpt-5.4",
				ApiKey:           "sk-same-key",
				OutboundProxyUrl: proxyURL,
				TransportMode:    mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET,
			},
			Request: &mgv1.CanonicalGenerateRequest{
				Model:         "gpt-5.4",
				ExtraBodyJson: `{"custom_ws_flag":"ok_extra"}`,
				Messages: []*mgv1.CanonicalMessage{{
					Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
					Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
				}},
			},
		}))
		if err != nil {
			t.Fatal(err)
		}
		var txt string
		for st.Receive() {
			if st.Msg().GetUpstreamError() != nil {
				t.Fatalf("unexpected WS error (proxy=%q): %+v", proxyURL, st.Msg().GetUpstreamError())
			}
			if st.Msg().GetChunk() != nil {
				txt += st.Msg().GetChunk().GetTextDelta()
			}
		}
		if txt != "custom_flag=ok_extra" {
			t.Fatalf("Responses WS ExtraBodyJson not merged: got %q", txt)
		}
	}
	if proxyConnects.Load() != 1 {
		t.Fatalf("expected WS pool key isolation by OutboundProxyUrl (0 proxy hits on direct, 1 on proxied), got %d", proxyConnects.Load())
	}

	// Malformed ExtraBodyJson on Responses must fail fast!
	stBadExtra, err := cl.StreamUpstream(ctx, connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{
			DialectId:     service.DialectOpenAIResponses,
			BaseUrl:       wsTarget.URL,
			UpstreamModel: "gpt-5.4",
			TransportMode: mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET,
		},
		Request: &mgv1.CanonicalGenerateRequest{
			Model:         "gpt-5.4",
			ExtraBodyJson: `{malformed_json`,
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
			}},
		},
	}))
	if err == nil {
		for stBadExtra.Receive() {
		}
		err = stBadExtra.Err()
	}
	if err == nil {
		t.Fatalf("expected malformed ExtraBodyJson to fail fast on Responses")
	}

	// 2. Interleaved Parallel Tool Calls + Native Items (`image_generation_call`, `web_search_call`) + Citations + Refusal + Reasoning
	chunks := []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "resp_par", ResponseId: "resp_par", Model: "gpt-5.4"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, ItemId: "rs_1", SummaryTextDelta: "Thinking summary"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING, ItemId: "rs_1", RedactedData: "enc_blob"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM, BlockIndex: 1, ItemId: "ws_1", NativeItemType: "web_search_call", NativeItemJson: `{"id":"ws_1","type":"web_search_call","status":"completed","action":{"type":"search","query":"vantaloom"}}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM, BlockIndex: 2, ItemId: "ig_1", NativeItemType: "image_generation_call", NativeItemJson: `{"id":"ig_1","type":"image_generation_call","status":"completed","result":"iVBORw0KGgoAAAANSUhEUg=="}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "Grounded text"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION, AnnotationJson: `{"type":"url_citation","url":"https://example.com"}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA, RefusalDelta: "Partial policy note"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 3, ToolCallId: "call_A", ItemId: "fc_A", ToolName: "tool_alpha"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 4, ToolCallId: "call_B", ItemId: "fc_B", ToolName: "tool_beta"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 3, ToolCallId: "call_A", ArgumentsJsonDelta: `{"a":`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 4, ToolCallId: "call_B", ArgumentsJsonDelta: `{"b":`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 3, ToolCallId: "call_A", ArgumentsJsonDelta: `11}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 4, ToolCallId: "call_B", ArgumentsJsonDelta: `22}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: &mgv1.CanonicalUsage{InputTokens: 40, OutputTokens: 20}},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE},
	}

	for _, dialect := range []string{service.DialectOpenAIResponses, service.DialectOpenAIV1} {
		for _, streamMode := range []bool{false, true} {
			res, encErr := cl.EncodeInboundStream(ctx, connect.NewRequest(&mgv1.EncodeInboundStreamRequest{
				DialectId:      dialect,
				Stream:         streamMode,
				RequestedModel: "gpt-5.4",
				Chunks:         chunks,
			}))
			if encErr != nil {
				t.Fatalf("EncodeInboundStream(%s, stream=%v): %v", dialect, streamMode, encErr)
			}
			s := string(res.Msg.GetPayload())
			for _, want := range []string{
				"Thinking summary",
				"iVBORw0KGgoAAAANSUhEUg==",
				"web_search_call",
				"https://example.com",
				"Partial policy note",
				"tool_alpha",
				"tool_beta",
			} {
				if !strings.Contains(s, want) {
					t.Fatalf("EncodeInboundStream(%s, stream=%v) missing %q in:\n%s", dialect, streamMode, want, s)
				}
			}
			if !streamMode {
				if !strings.Contains(s, `{\"a\":11}`) || !strings.Contains(s, `{\"b\":22}`) {
					t.Fatalf("interleaved parallel tool args corrupted in non-stream %s:\n%s", dialect, s)
				}
			} else if dialect == service.DialectOpenAIResponses {
				if !strings.Contains(s, `\"arguments\":\"{\\\"a\\\":11}\"`) && !strings.Contains(s, `"arguments":"{\"a\":11}"`) {
					t.Fatalf("interleaved parallel tool_alpha args corrupted in stream Responses:\n%s", s)
				}
				if !strings.Contains(s, `\"arguments\":\"{\\\"b\\\":22}\"`) && !strings.Contains(s, `"arguments":"{\"b\":22}"`) {
					t.Fatalf("interleaved parallel tool_beta args corrupted in stream Responses:\n%s", s)
				}
			}
		}
	}

	// 3. Custom relay running `deepseek-chat` MUST NOT receive `deepseek_web_search` tool types, AND `/models` + `/input_tokens` 401 MUST fail fast!
	var customRelayBody map[string]any
	customRelay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/models") || strings.HasSuffix(r.URL.Path, "/input_tokens") {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"invalid api key"}}`))
			return
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &customRelayBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c1","model":"deepseek-chat","choices":[{"index":0,"finish_reason":"stop","message":{"content":"ok","annotations":[{"type":"url_citation","url":"https://cite.dev"}]}}]}`))
	}))
	defer customRelay.Close()

	stCustom, err := cl.StreamUpstream(ctx, connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target: &mgv1.DialectUpstreamTarget{
			DialectId:             service.DialectOpenAIV1,
			BaseUrl:               customRelay.URL + "/v1",
			UpstreamModel:         "deepseek-chat",
			EnableNativeWebSearch: true,
			DisableStreaming:      true,
		},
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "deepseek-chat",
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "search"}},
			}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}
	var gotNonStreamCitation string
	for stCustom.Receive() {
		if ch := stCustom.Msg().GetChunk(); ch != nil && ch.GetAnnotationJson() != "" {
			gotNonStreamCitation = ch.GetAnnotationJson()
		}
	}
	if customRelayBody["tools"] != nil {
		t.Fatalf("arbitrary custom relay must NOT receive proprietary deepseek_web_search tools: %+v", customRelayBody["tools"])
	}
	if !strings.Contains(gotNonStreamCitation, "https://cite.dev") {
		t.Fatalf("expected non-streaming chat annotations preserved, got %q", gotNonStreamCitation)
	}

	if _, err := cl.ListDialectModels(ctx, connect.NewRequest(&mgv1.ListDialectModelsRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: customRelay.URL + "/v1"},
	})); err == nil {
		t.Fatalf("expected ListDialectModels to fail fast on HTTP 401")
	}
	if _, err := cl.CountUpstreamTokens(ctx, connect.NewRequest(&mgv1.CountUpstreamTokensRequest{
		Target: &mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIResponses, BaseUrl: customRelay.URL + "/v1"},
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
			}},
		},
	})); err == nil {
		t.Fatalf("expected CountUpstreamTokens to fail fast on HTTP 401 instead of local estimate fallback")
	}
}

func TestOpenAIV1VendorMatrixAndSelfHealing(t *testing.T) {
	cl, cleanup := newTestClient(t)
	defer cleanup()

	var mu sync.Mutex
	capturedBodies := make(map[string]map[string]any)
	var selfHealAttempts atomic.Int32

	vendorSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		model, _ := body["model"].(string)

		if model == "custom-strict-v1" && body["verbosity"] != nil {
			selfHealAttempts.Add(1)
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"Unsupported parameter: 'verbosity' is not supported with this model."}}`))
			return
		}

		mu.Lock()
		capturedBodies[r.URL.Path+"::"+model] = body
		mu.Unlock()

		w.Header().Set("Content-Type", "text/event-stream")
		switch model {
		case "MiniMax-M2.5":
			_, _ = w.Write([]byte("data: {\"id\":\"mm1\",\"model\":\"MiniMax-M2.5\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"<thi\"}}]}\n\n" +
				"data: {\"id\":\"mm1\",\"model\":\"MiniMax-M2.5\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"nk>mm_cot</think>mm_ans\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"))
		case "step-3":
			_, _ = w.Write([]byte("data: {\"id\":\"st1\",\"model\":\"step-3\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning\":\"step_cot\"}}]}\n\n" +
				"data: {\"id\":\"st1\",\"model\":\"step-3\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"step_ans\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"))
		case "gemini-3-pro-preview":
			_, _ = w.Write([]byte("data: {\"id\":\"gm1\",\"model\":\"gemini-3-pro-preview\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_g1\",\"type\":\"function\",\"function\":{\"name\":\"t1\",\"arguments\":\"{\\\"x\\\":1}\"},\"extra_content\":{\"google\":{\"thought_signature\":\"sig_gem3_real\"}}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"))
		default:
			_, _ = w.Write([]byte("data: {\"id\":\"ok1\",\"model\":\"" + model + "\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":5,\"prompt_cache_hit_tokens\":16}}\n\ndata: [DONE]\n\n"))
		}
	}))
	defer vendorSrv.Close()

	runCase := func(target *mgv1.DialectUpstreamTarget, req *mgv1.CanonicalGenerateRequest) (string, string, string) {
		st, err := cl.StreamUpstream(context.Background(), connect.NewRequest(&mgv1.StreamUpstreamRequest{
			Target:  target,
			Request: req,
		}))
		if err != nil {
			t.Fatalf("StreamUpstream(%s): %v", req.GetModel(), err)
		}
		var thinkBuf, textBuf, toolSig string
		for st.Receive() {
			if upErr := st.Msg().GetUpstreamError(); upErr != nil {
				t.Fatalf("unexpected upstream error for %s: %+v", req.GetModel(), upErr)
			}
			ch := st.Msg().GetChunk()
			if ch != nil {
				thinkBuf += ch.GetThinkingDelta()
				textBuf += ch.GetTextDelta()
				if ch.GetThoughtSignature() != "" {
					toolSig = ch.GetThoughtSignature()
				}
			}
		}
		return thinkBuf, textBuf, toolSig
	}

	tempZero := 0.0
	topPOne := 1.0
	logprobsTrue := true
	clearThinkFalse := false

	// 1. DeepSeek: active tool-loop `reasoning_content` preserved; past user turn `reasoning_content` stripped; `logprobs` stripped!
	runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "deepseek", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:       "deepseek-reasoner",
			Temperature: &tempZero,
			Logprobs:    &logprobsTrue,
			Thinking:    &mgv1.CanonicalThinkingConfig{Enabled: true, Mode: mgv1.ThinkingMode_THINKING_MODE_ENABLED},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "turn 1"}}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING, Thinking: "OLD_TURN_COT_MUST_DROP"},
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "turn 1 ans"},
				}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "turn 2"}}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING, Thinking: "ACTIVE_LOOP_COT_MUST_KEEP"},
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "c1", ToolName: "fn", ArgumentsJson: `{}`},
				}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "c1", Text: "done"},
				}},
			},
		},
	)
	dsBody := capturedBodies["/v1/chat/completions::deepseek-reasoner"]
	if dsBody["logprobs"] != nil {
		t.Fatalf("DeepSeek thinking mode must strip logprobs: %+v", dsBody)
	}
	dsMsgs := dsBody["messages"].([]any)
	if dsMsgs[1].(map[string]any)["reasoning_content"] != nil {
		t.Fatalf("DeepSeek old turn reasoning_content must be stripped: %+v", dsMsgs[1])
	}
	if dsMsgs[3].(map[string]any)["reasoning_content"] != "ACTIVE_LOOP_COT_MUST_KEEP" {
		t.Fatalf("DeepSeek active tool loop reasoning_content missing: %+v", dsMsgs[3])
	}

	// 2. MiniMax: `temperature: 0 -> 0.01`, `reasoning_split: true`, AND `<think>` split across chunks!
	mmThink, mmText, _ := runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "minimax", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:       "MiniMax-M2.5",
			Temperature: &tempZero,
			Thinking:    &mgv1.CanonicalThinkingConfig{Enabled: true},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "dev"}}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}},
			},
		},
	)
	mmBody := capturedBodies["/v1/chat/completions::MiniMax-M2.5"]
	if mmBody["temperature"].(float64) != 0.01 || mmBody["reasoning_split"] != true {
		t.Fatalf("MiniMax temp/reasoning_split normalization failed: %+v", mmBody)
	}
	if mmBody["messages"].([]any)[0].(map[string]any)["role"] != "system" {
		t.Fatalf("MiniMax must rewrite developer -> system: %+v", mmBody["messages"])
	}
	if mmThink != "mm_cot" || mmText != "mm_ans" {
		t.Fatalf("MiniMax <think> parser mismatch: think=%q text=%q", mmThink, mmText)
	}

	// 3. GLM: `/api/paas/v4/chat/completions` + `clear_thinking: false` + `top_p: 1.0 -> 0.99`!
	runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "glm", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:    "glm-4.7",
			TopP:     &topPOne,
			Thinking: &mgv1.CanonicalThinkingConfig{Enabled: true, ClearThinking: &clearThinkFalse},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "u1"}}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING, Thinking: "GLM_PRESERVED_COT"},
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "a1"},
				}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "u2"}}},
			},
		},
	)
	glmBody := capturedBodies["/api/paas/v4/chat/completions::glm-4.7"]
	if glmBody == nil || glmBody["top_p"].(float64) != 0.99 {
		t.Fatalf("GLM /api/paas/v4 or top_p normalization failed: %+v", glmBody)
	}
	if glmBody["messages"].([]any)[1].(map[string]any)["reasoning_content"] != "GLM_PRESERVED_COT" {
		t.Fatalf("GLM clear_thinking=false must preserve all past reasoning_content: %+v", glmBody["messages"])
	}

	// 4. Kimi K2.5: fixed `temperature: 1.0` & `top_p: 0.95`!
	runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "kimi", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:       "kimi-k2.5",
			Temperature: &tempZero,
			TopP:        &topPOne,
			Thinking:    &mgv1.CanonicalThinkingConfig{Enabled: true},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}},
			},
		},
	)
	kimiBody := capturedBodies["/v1/chat/completions::kimi-k2.5"]
	if kimiBody["temperature"].(float64) != 1.0 || kimiBody["top_p"].(float64) != 0.95 {
		t.Fatalf("Kimi K2.5 fixed sampling rule failed: %+v", kimiBody)
	}

	// 5. StepFun: `reasoning_format: "deepseek-style"` AND `delta.reasoning` fallback!
	stThink, stText, _ := runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "stepfun", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:    "step-3",
			Thinking: &mgv1.CanonicalThinkingConfig{Enabled: true, Effort: mgv1.ReasoningEffort_REASONING_EFFORT_MEDIUM},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}},
			},
		},
	)
	if capturedBodies["/v1/chat/completions::step-3"]["reasoning_format"] != "deepseek-style" || stThink != "step_cot" || stText != "step_ans" {
		t.Fatalf("StepFun failed: think=%q text=%q", stThink, stText)
	}

	// 6. Google Gemini 3 (`/v1beta/openai`): `thinking_level`, parallel `tool_calls[0]` ONLY `skip_thought_signature_validator`, & response `thought_signature` capture!
	_, _, gotGemSig := runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "gemini", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:    "gemini-3-pro-preview",
			Thinking: &mgv1.CanonicalThinkingConfig{Enabled: true, Effort: mgv1.ReasoningEffort_REASONING_EFFORT_HIGH},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "do 2 tools"}}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "t_a", ToolName: "f1", ArgumentsJson: `{}`},
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "t_b", ToolName: "f2", ArgumentsJson: `{}`},
				}},
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL, Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "t_a", Text: "1"},
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "t_b", Text: "2"},
				}},
			},
		},
	)
	gemBody := capturedBodies["/v1beta/openai/chat/completions::gemini-3-pro-preview"]
	gemTcs := gemBody["messages"].([]any)[1].(map[string]any)["tool_calls"].([]any)
	tc0Extra := gemTcs[0].(map[string]any)["extra_content"].(map[string]any)["google"].(map[string]any)
	if tc0Extra["thought_signature"] != "skip_thought_signature_validator" || gemTcs[1].(map[string]any)["extra_content"] != nil {
		t.Fatalf("Gemini 3 parallel tool_calls[0]-only signature rule failed: %+v", gemTcs)
	}
	if gotGemSig != "sig_gem3_real" {
		t.Fatalf("Gemini 3 streamed thought_signature not captured: %q", gotGemSig)
	}

	// 7. Volcengine Seed (`/api/v3/chat/completions` + `thinking: {"type": "auto"}`) + OpenAI `in-memory -> in_memory` + Runtime HTTP 400 Self-Healing!
	runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "volcengine", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:    "doubao-seed-2-0-pro",
			Thinking: &mgv1.CanonicalThinkingConfig{Mode: mgv1.ThinkingMode_THINKING_MODE_AUTO},
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "seed"}}},
			},
		},
	)
	seedBody := capturedBodies["/api/v3/chat/completions::doubao-seed-2-0-pro"]
	if seedBody["thinking"].(map[string]any)["type"] != "auto" {
		t.Fatalf("Volcengine Seed thinking.type=auto failed: %+v", seedBody)
	}

	_, healTxt, _ := runCase(
		&mgv1.DialectUpstreamTarget{DialectId: service.DialectOpenAIV1, BaseUrl: vendorSrv.URL, VendorHint: "openai", ApiKey: "sk"},
		&mgv1.CanonicalGenerateRequest{
			Model:                "custom-strict-v1",
			Verbosity:            mgv1.OutputVerbosity_OUTPUT_VERBOSITY_HIGH,
			PromptCacheRetention: "in-memory",
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "heal"}}},
			},
		},
	)
	healedBody := capturedBodies["/v1/chat/completions::custom-strict-v1"]
	if healTxt != "OK" || selfHealAttempts.Load() != 1 || healedBody["prompt_cache_retention"] != "in_memory" || healedBody["verbosity"] != nil {
		t.Fatalf("Self-healing or cache retention normalization failed: txt=%q attempts=%d body=%+v", healTxt, selfHealAttempts.Load(), healedBody)
	}
}
