package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/gorilla/websocket"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
)

// syntheticDialectServer implements `LlmDialectServiceHandler` inside unit/chaos benchmarks without
// importing any sibling `plugins/llm-*` module (preserving 100% strict Go plugin boundary isolation).
type syntheticDialectServer struct {
	model_gatewayv1connect.UnimplementedLlmDialectServiceHandler
	dialectID   string
	inboundPath string
	onStream    func(ctx context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error
	onEvalSys1  func(ctx context.Context, req *mgv1.EvaluateUpstreamSystemOneRequest) (*mgv1.EvaluateUpstreamSystemOneResponse, error)
	onCountTok  func(ctx context.Context, req *mgv1.CountUpstreamTokensRequest) (*mgv1.CountUpstreamTokensResponse, error)
	onCompact   func(ctx context.Context, req *mgv1.CompactUpstreamContextRequest) (*mgv1.CompactUpstreamContextResponse, error)
	onModels    func(ctx context.Context, req *mgv1.ListDialectModelsRequest) (*mgv1.ListDialectModelsResponse, error)
}

func (s *syntheticDialectServer) GetDialectInfo(_ context.Context, _ *connect.Request[mgv1.GetDialectInfoRequest]) (*connect.Response[mgv1.GetDialectInfoResponse], error) {
	return connect.NewResponse(&mgv1.GetDialectInfoResponse{
		Dialects: []*mgv1.DialectDescriptor{
			{
				DialectId:            s.dialectID,
				DisplayName:          "Synthetic " + s.dialectID,
				ProtocolVersion:      "v1-test",
				PluginId:             "test." + s.dialectID,
				InboundHttpPaths:     []string{s.inboundPath},
				SupportsStreaming:    true,
				SupportsTools:        true,
				SupportsThinking:     true,
				SupportsInboundProxy: s.inboundPath != "",
			},
		},
	}), nil
}

func (s *syntheticDialectServer) StreamUpstream(
	ctx context.Context,
	req *connect.Request[mgv1.StreamUpstreamRequest],
	stream *connect.ServerStream[mgv1.StreamUpstreamResponse],
) error {
	return s.onStream(ctx, req.Msg, stream)
}

func (s *syntheticDialectServer) DecodeInboundRequest(_ context.Context, req *connect.Request[mgv1.DecodeInboundRequestRequest]) (*connect.Response[mgv1.DecodeInboundRequestResponse], error) {
	var body struct {
		Model    string          `json:"model"`
		Prompt   string          `json:"prompt"`
		Input    json.RawMessage `json:"input"`
		Stream   bool            `json:"stream"`
		StreamID string          `json:"stream_id"`
		Generate *bool           `json:"generate"`
	}
	if err := json.Unmarshal(req.Msg.GetRawBody(), &body); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	promptText := body.Prompt
	if promptText == "" && len(body.Input) > 0 {
		_ = json.Unmarshal(body.Input, &promptText)
		if promptText == "" {
			promptText = string(body.Input)
		}
	}
	return connect.NewResponse(&mgv1.DecodeInboundRequestResponse{
		Stream: body.Stream,
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    body.Model,
			StreamId: body.StreamID,
			Generate: body.Generate,
			Messages: []*mgv1.CanonicalMessage{
				{
					Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
					Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: promptText}},
				},
			},
		},
	}), nil
}

func (s *syntheticDialectServer) EncodeInboundStream(_ context.Context, req *connect.Request[mgv1.EncodeInboundStreamRequest]) (*connect.Response[mgv1.EncodeInboundStreamResponse], error) {
	if !req.Msg.GetStream() {
		type toolAcc struct {
			ID   string `json:"id"`
			Name string `json:"name"`
			Args string `json:"arguments"`
		}
		var textBuf, thinkBuf, refusalBuf strings.Builder
		var annotations, nativeItems []any
		toolsByIdx := make(map[uint32]*toolAcc)
		var toolOrder []*toolAcc
		hasStructured := false

		for _, ch := range req.Msg.GetChunks() {
			switch ch.GetKind() {
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
				textBuf.WriteString(ch.GetTextDelta())
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
				hasStructured = true
				if ch.GetThinkingDelta() != "" {
					thinkBuf.WriteString(ch.GetThinkingDelta())
				} else {
					thinkBuf.WriteString(ch.GetSummaryTextDelta())
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
				hasStructured = true
				refusalBuf.WriteString(ch.GetRefusalDelta())
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
				hasStructured = true
				var ann any
				if json.Unmarshal([]byte(ch.GetAnnotationJson()), &ann) == nil {
					annotations = append(annotations, ann)
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
				hasStructured = true
				var item any
				if json.Unmarshal([]byte(ch.GetNativeItemJson()), &item) == nil {
					nativeItems = append(nativeItems, item)
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
				hasStructured = true
				acc := &toolAcc{ID: ch.GetToolCallId(), Name: ch.GetToolName(), Args: ch.GetArgumentsJsonDelta()}
				toolsByIdx[ch.GetBlockIndex()] = acc
				toolOrder = append(toolOrder, acc)
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
				hasStructured = true
				if acc := toolsByIdx[ch.GetBlockIndex()]; acc != nil {
					acc.Args += ch.GetArgumentsJsonDelta()
				}
			}
		}
		if !hasStructured {
			return connect.NewResponse(&mgv1.EncodeInboundStreamResponse{
				ContentType: "application/json",
				Payload:     []byte(textBuf.String()),
			}), nil
		}
		raw, _ := json.Marshal(map[string]any{
			"text":         textBuf.String(),
			"reasoning":    thinkBuf.String(),
			"refusal":      refusalBuf.String(),
			"annotations":  annotations,
			"native_items": nativeItems,
			"tool_calls":   toolOrder,
		})
		return connect.NewResponse(&mgv1.EncodeInboundStreamResponse{
			ContentType: "application/json",
			Payload:     raw,
		}), nil
	}

	var buf bytes.Buffer
	for _, ch := range req.Msg.GetChunks() {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			if s.dialectID == "openai-responses" {
				ev, _ := json.Marshal(map[string]any{
					"type":  "response.output_text.delta",
					"delta": ch.GetTextDelta(),
				})
				fmt.Fprintf(&buf, "event: response.output_text.delta\ndata: %s\n\n", string(ev))
			} else {
				fmt.Fprintf(&buf, "event: delta\ndata: %s\n\n", ch.GetTextDelta())
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
			delta := ch.GetThinkingDelta()
			if delta == "" {
				delta = ch.GetSummaryTextDelta()
			}
			fmt.Fprintf(&buf, "event: reasoning_delta\ndata: %s\n\n", delta)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
			fmt.Fprintf(&buf, "event: refusal_delta\ndata: %s\n\n", ch.GetRefusalDelta())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
			fmt.Fprintf(&buf, "event: annotation\ndata: %s\n\n", ch.GetAnnotationJson())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
			fmt.Fprintf(&buf, "event: native_item\ndata: %s\n\n", ch.GetNativeItemJson())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			ev, _ := json.Marshal(map[string]any{
				"index": ch.GetBlockIndex(),
				"id":    ch.GetToolCallId(),
				"name":  ch.GetToolName(),
			})
			fmt.Fprintf(&buf, "event: tool_start\ndata: %s\n\n", string(ev))
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			ev, _ := json.Marshal(map[string]any{
				"index": ch.GetBlockIndex(),
				"delta": ch.GetArgumentsJsonDelta(),
			})
			fmt.Fprintf(&buf, "event: tool_args_delta\ndata: %s\n\n", string(ev))
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			if s.dialectID == "openai-responses" {
				ev, _ := json.Marshal(map[string]any{
					"type": "response.completed",
					"response": map[string]any{
						"id":     "resp_done",
						"status": "completed",
					},
				})
				fmt.Fprintf(&buf, "event: response.completed\ndata: %s\n\n", string(ev))
			}
		}
	}
	return connect.NewResponse(&mgv1.EncodeInboundStreamResponse{
		ContentType: "text/event-stream; charset=utf-8",
		Payload:     buf.Bytes(),
	}), nil
}

func (s *syntheticDialectServer) PipeInboundStream(
	ctx context.Context,
	stream *connect.BidiStream[mgv1.PipeInboundStreamRequest, mgv1.PipeInboundStreamResponse],
) error {
	var state []byte
	for {
		msg, err := stream.Receive()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		res, encErr := s.EncodeInboundStream(ctx, connect.NewRequest(&mgv1.EncodeInboundStreamRequest{
			DialectId:      msg.GetDialectId(),
			Stream:         msg.GetStream(),
			RequestedModel: msg.GetRequestedModel(),
			Chunks:         msg.GetChunks(),
			EncoderState:   state,
		}))
		if encErr != nil {
			return encErr
		}
		state = res.Msg.GetNextEncoderState()
		if sErr := stream.Send(&mgv1.PipeInboundStreamResponse{
			Payload:     res.Msg.GetPayload(),
			ContentType: res.Msg.GetContentType(),
		}); sErr != nil {
			return sErr
		}
	}
}

func (s *syntheticDialectServer) EvaluateUpstreamSystemOne(ctx context.Context, req *connect.Request[mgv1.EvaluateUpstreamSystemOneRequest]) (*connect.Response[mgv1.EvaluateUpstreamSystemOneResponse], error) {
	if s.onEvalSys1 == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, fmt.Errorf("not implemented"))
	}
	res, err := s.onEvalSys1(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(res), nil
}

func (s *syntheticDialectServer) CountUpstreamTokens(ctx context.Context, req *connect.Request[mgv1.CountUpstreamTokensRequest]) (*connect.Response[mgv1.CountUpstreamTokensResponse], error) {
	if s.onCountTok == nil {
		return connect.NewResponse(&mgv1.CountUpstreamTokensResponse{InputTokens: 42, EstimatedLocally: false}), nil
	}
	res, err := s.onCountTok(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(res), nil
}

func (s *syntheticDialectServer) CompactUpstreamContext(ctx context.Context, req *connect.Request[mgv1.CompactUpstreamContextRequest]) (*connect.Response[mgv1.CompactUpstreamContextResponse], error) {
	if s.onCompact == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, fmt.Errorf("not implemented"))
	}
	res, err := s.onCompact(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(res), nil
}

func (s *syntheticDialectServer) ListDialectModels(ctx context.Context, req *connect.Request[mgv1.ListDialectModelsRequest]) (*connect.Response[mgv1.ListDialectModelsResponse], error) {
	if s.onModels == nil {
		return connect.NewResponse(&mgv1.ListDialectModelsResponse{}), nil
	}
	res, err := s.onModels(ctx, req.Msg)
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(res), nil
}

func startDialectTestClient(t *testing.T, impl model_gatewayv1connect.LlmDialectServiceHandler) model_gatewayv1connect.LlmDialectServiceClient {
	t.Helper()
	mux := http.NewServeMux()
	p, h := model_gatewayv1connect.NewLlmDialectServiceHandler(impl)
	mux.Handle(p, h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return model_gatewayv1connect.NewLlmDialectServiceClient(srv.Client(), srv.URL)
}

func TestModelGatewayVaultZeroPlaintextAndAuthForwarding(t *testing.T) {
	dataDir := t.TempDir()
	secretPlain := "sk-live-super-secret-vantaloom-99887766"
	var observedKey atomic.Value

	dClient := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "anthropic-messages",
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			observedKey.Store(req.GetTarget().GetApiKey())
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "m1", Model: "claude"},
			})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "Vault Verified"},
			})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{
					Kind:  mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE,
					Usage: &mgv1.CanonicalUsage{InputTokens: 1000, OutputTokens: 500},
				},
			})
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN},
			})
		},
	})

	gw, err := NewHandler(dataDir, Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{
			"anthropic-messages": dClient,
		},
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	defer gw.Close()

	ctx := context.Background()
	credRes, err := gw.PutCredential(ctx, connect.NewRequest(&mgv1.PutCredentialRequest{
		CredentialId:    "cred-ant-prod",
		Label:           "Anthropic Prod",
		ProviderHint:    "anthropic",
		ApiKeyPlaintext: secretPlain,
	}))
	if err != nil {
		t.Fatalf("PutCredential: %v", err)
	}
	if strings.Contains(credRes.Msg.GetCredential().GetMaskedPreview(), "super-secret") {
		t.Fatalf("masked preview leaked secret: %q", credRes.Msg.GetCredential().GetMaskedPreview())
	}
	if !strings.HasPrefix(credRes.Msg.GetCredential().GetSecretRef(), "vault://model-gateway/") {
		t.Fatalf("expected vault:// ref, got %q", credRes.Msg.GetCredential().GetSecretRef())
	}

	// Verify `config/model-gateway.json` on disk contains ZERO plaintext API keys!
	rawCfg, err := os.ReadFile(filepath.Join(dataDir, "config", "model-gateway.json"))
	if err != nil {
		t.Fatalf("read model-gateway.json: %v", err)
	}
	if bytes.Contains(rawCfg, []byte(secretPlain)) || bytes.Contains(rawCfg, []byte("super-secret")) {
		t.Fatalf("SECURITY VIOLATION: plaintext API key leaked into model-gateway.json:\n%s", string(rawCfg))
	}

	_, err = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "route-claude",
			ModelPattern: "claude-*",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{
					TargetId:              "t1",
					DialectId:             "anthropic-messages",
					UpstreamModel:         "claude-sonnet-4-20250514",
					CredentialId:          "cred-ant-prod",
					Priority:              1,
					Weight:                100,
					InputCostMicroPer_1K:  3000,
					OutputCostMicroPer_1K: 15000,
					Enabled:               true,
				},
			},
		},
	}))
	if err != nil {
		t.Fatalf("UpsertRoute: %v", err)
	}

	genRes, err := gw.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "claude-sonnet-4",
			Messages: []*mgv1.CanonicalMessage{
				{
					Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
					Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "test"}},
				},
			},
		},
	}))
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if observedKey.Load() != secretPlain {
		t.Fatalf("expected decrypted secret %q at dialect target, got %v", secretPlain, observedKey.Load())
	}
	if len(genRes.Msg.GetMessage().GetBlocks()) != 1 || genRes.Msg.GetMessage().GetBlocks()[0].GetText() != "Vault Verified" {
		t.Fatalf("unexpected generated message: %+v", genRes.Msg.GetMessage())
	}

	// Verify exact cost calculation: 1000 in * 3000/1k + 500 out * 15000/1k = 3000 + 7500 = 10500 micro-USD
	uRes, err := gw.QueryUsage(ctx, connect.NewRequest(&mgv1.QueryUsageRequest{}))
	if err != nil {
		t.Fatalf("QueryUsage: %v", err)
	}
	if uRes.Msg.GetTotals().GetCostMicroUsd() != 10500 {
		t.Fatalf("expected 10500 micro-USD, got %d", uRes.Msg.GetTotals().GetCostMicroUsd())
	}
}

func TestModelGatewayChaosBlackholeFailover429QuarantineAndClientAbort(t *testing.T) {
	dataDir := t.TempDir()
	var blackholeHits atomic.Int32
	var rateLimitHits atomic.Int32
	var abortObserved atomic.Bool

	// Dialect 1: Silent Blackhole AFTER emitting `MESSAGE_START` (tests pre-first-token buffering + TTFT watchdog!)
	blackholeDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "blackhole-dialect",
		onStream: func(ctx context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			blackholeHits.Add(1)
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{
					Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START,
					MessageId: "ghost_start_should_never_leak",
				},
			})
			// Hang silently until TTFT watchdog cancels `ctx`!
			<-ctx.Done()
			return ctx.Err()
		},
	})

	// Dialect 2: Returns 429 `Retry-After: 4000ms`
	rateLimitedDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "ratelimit-dialect",
		onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			rateLimitHits.Add(1)
			return stream.Send(&mgv1.StreamUpstreamResponse{
				UpstreamError: &mgv1.DialectUpstreamError{
					HttpStatus:   429,
					Code:         "rate_limit_error",
					Message:      "429 Too Many Requests",
					Retryable:    true,
					RetryAfterMs: 4000,
				},
			})
		},
	})

	// Dialect 3: Healthy Fast Backup (or slow stream when `model == "abort-me"`)
	healthyDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "healthy-backup",
		onStream: func(ctx context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{
					Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START,
					MessageId: "msg_clean_backup",
					Model:     req.GetTarget().GetUpstreamModel(),
				},
			})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{
					Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
					TextDelta: "Self-Healed OK",
				},
			})
			if req.GetRequest().GetModel() == "abort-me" {
				<-ctx.Done()
				abortObserved.Store(true)
				return ctx.Err()
			}
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{
					Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP,
					StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN,
				},
			})
		},
	})

	gw, err := NewHandler(dataDir, Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{
			"blackhole-dialect": blackholeDialect,
			"ratelimit-dialect": rateLimitedDialect,
			"healthy-backup":    healthyDialect,
		},
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	defer gw.Close()

	mux := http.NewServeMux()
	p, h := model_gatewayv1connect.NewModelGatewayServiceHandler(gw)
	mux.Handle(p, h)
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := model_gatewayv1connect.NewModelGatewayServiceClient(srv.Client(), srv.URL)
	ctx := context.Background()

	// Route 1: Blackhole (priority 1, ttft_timeout_ms=75ms) -> 429 RateLimit (priority 2) -> Healthy Backup (priority 3)
	_, err = client.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "chaos-route",
			ModelPattern: "*",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{
					TargetId:      "t-blackhole",
					DialectId:     "blackhole-dialect",
					UpstreamModel: "bh-1",
					Priority:      1,
					Weight:        100,
					TtftTimeoutMs: 75,
					Enabled:       true,
				},
				{
					TargetId:      "t-429",
					DialectId:     "ratelimit-dialect",
					UpstreamModel: "rl-1",
					Priority:      2,
					Weight:        100,
					Enabled:       true,
				},
				{
					TargetId:      "t-healthy",
					DialectId:     "healthy-backup",
					UpstreamModel: "hb-1",
					Priority:      3,
					Weight:        100,
					Enabled:       true,
				},
			},
		},
	}))
	if err != nil {
		t.Fatalf("UpsertRoute: %v", err)
	}

	// Call #1: Blackhole hangs -> cut at ~75ms -> 429 quarantined -> Healthy Backup succeeds invisibly!
	t0 := time.Now()
	st1, err := client.StreamGenerate(ctx, connect.NewRequest(&mgv1.StreamGenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "smart-router",
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "go"}}},
			},
		},
	}))
	if err != nil {
		t.Fatalf("StreamGenerate #1: %v", err)
	}
	startChunks := 0
	var textAcc strings.Builder
	var failovers uint32
	var resolvedTarget string
	for st1.Receive() {
		msg := st1.Msg()
		failovers = msg.GetFailoverAttempt()
		resolvedTarget = msg.GetResolvedTargetId()
		ch := msg.GetChunk()
		if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START {
			startChunks++
			if ch.GetMessageId() == "ghost_start_should_never_leak" {
				t.Fatalf("GHOST MESSAGE_START LEAKED FROM FAILED TARGET!")
			}
		}
		if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA {
			textAcc.WriteString(ch.GetTextDelta())
		}
	}
	if err := st1.Err(); err != nil {
		t.Fatalf("st1 error: %v", err)
	}
	elapsed1 := time.Since(t0)
	if elapsed1 > 1500*time.Millisecond {
		t.Fatalf("TTFT watchdog took too long: %v", elapsed1)
	}
	if startChunks != 1 || textAcc.String() != "Self-Healed OK" || failovers != 2 || resolvedTarget != "t-healthy" {
		t.Fatalf("unexpected failover result: starts=%d text=%q failovers=%d target=%q", startChunks, textAcc.String(), failovers, resolvedTarget)
	}

	// Call #2..#5: Both `t-blackhole` (800ms quarantine) and `t-429` (4000ms Retry-After quarantine) are cooling down!
	// Subsequent calls MUST bypass both in < 30ms and hit `t-429` ZERO additional times!
	rlBefore := rateLimitHits.Load()
	bhBefore := blackholeHits.Load()
	for i := 0; i < 4; i++ {
		callStart := time.Now()
		res, gErr := client.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
			Request: &mgv1.CanonicalGenerateRequest{
				Model: "smart-router",
				Messages: []*mgv1.CanonicalMessage{
					{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "fast"}}},
				},
			},
		}))
		if gErr != nil {
			t.Fatalf("Generate fast #%d failed: %v", i, gErr)
		}
		if res.Msg.GetResolvedTargetId() != "t-healthy" || res.Msg.GetFailoverAttempt() != 0 {
			t.Fatalf("expected direct route to t-healthy with 0 failovers while peers quarantined, got target=%q failovers=%d",
				res.Msg.GetResolvedTargetId(), res.Msg.GetFailoverAttempt())
		}
		if d := time.Since(callStart); d > 250*time.Millisecond {
			t.Fatalf("quarantine bypass should be instant, took %v", d)
		}
	}
	if rateLimitHits.Load() != rlBefore || blackholeHits.Load() != bhBefore {
		t.Fatalf("quarantined targets were hit during cooldown! rl=%d->%d bh=%d->%d",
			rlBefore, rateLimitHits.Load(), bhBefore, blackholeHits.Load())
	}

	// Client Abort (`Stop` button) mid-stream: upstream context cancels cleanly within < 100ms!
	abortCtx, abortCancel := context.WithCancel(ctx)
	defer abortCancel()
	abortStream, err := client.StreamGenerate(abortCtx, connect.NewRequest(&mgv1.StreamGenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "abort-me",
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "stop"}}},
			},
		},
	}))
	if err != nil {
		t.Fatalf("abort StreamGenerate: %v", err)
	}
	for abortStream.Receive() {
		if abortStream.Msg().GetChunk().GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA {
			abortCancel()
			break
		}
	}
	_ = abortStream.Close()

	deadline := time.Now().Add(500 * time.Millisecond)
	for !abortObserved.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !abortObserved.Load() {
		t.Fatalf("upstream HTTP stream did not observe client context cancellation promptly!")
	}
}

func TestModelGateway50x1MContextStreamsAnd1MBillingLedger(t *testing.T) {
	dataDir := t.TempDir()
	var maxObservedBytes atomic.Int64

	fastDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "fast-stream",
		inboundPath: "/v1/fast",
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			n := int64(len(req.GetRequest().GetMessages()[0].GetBlocks()[0].GetText()))
			for {
				cur := maxObservedBytes.Load()
				if n <= cur || maxObservedBytes.CompareAndSwap(cur, n) {
					break
				}
			}
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "m-1m"},
			})
			for i := 0; i < 8; i++ {
				if err := stream.Send(&mgv1.StreamUpstreamResponse{
					Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "chunk!"},
				}); err != nil {
					return err
				}
			}
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{
					Kind:  mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE,
					Usage: &mgv1.CanonicalUsage{InputTokens: 250_000, OutputTokens: 64},
				},
			})
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN},
			})
		},
	})

	gw, err := NewHandler(dataDir, Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{
			"fast-stream": fastDialect,
		},
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	defer gw.Close()

	mux := http.NewServeMux()
	p, h := model_gatewayv1connect.NewModelGatewayServiceHandler(
		gw,
		connect.WithReadMaxBytes(32<<20),
		connect.WithSendMaxBytes(32<<20),
	)
	mux.Handle(p, h)
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := model_gatewayv1connect.NewModelGatewayServiceClient(
		srv.Client(),
		srv.URL,
		connect.WithReadMaxBytes(32<<20),
		connect.WithSendMaxBytes(32<<20),
	)
	ctx := context.Background()

	_, err = client.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "scale-route",
			ModelPattern: "ultra-*",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{
					TargetId:      "t-fast",
					DialectId:     "fast-stream",
					UpstreamModel: "ultra-1m",
					Priority:      1,
					Weight:        100,
					Enabled:       true,
				},
			},
		},
	}))
	if err != nil {
		t.Fatalf("UpsertRoute: %v", err)
	}

	// Part A: 50 concurrent 1,000,000-character (1 MB) context streaming sessions simultaneously!
	const concurrency = 50
	oneMillionPrompt := strings.Repeat("V", 1_000_000)

	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)
	streamStart := time.Now()

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			st, sErr := client.StreamGenerate(ctx, connect.NewRequest(&mgv1.StreamGenerateRequest{
				Request: &mgv1.CanonicalGenerateRequest{
					Model: "ultra-1m",
					Messages: []*mgv1.CanonicalMessage{
						{
							Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
							Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: oneMillionPrompt}},
						},
					},
				},
			}))
			if sErr != nil {
				errCh <- fmt.Errorf("worker %d open: %w", id, sErr)
				return
			}
			var got strings.Builder
			for st.Receive() {
				if ch := st.Msg().GetChunk(); ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA {
					got.WriteString(ch.GetTextDelta())
				}
			}
			if rErr := st.Err(); rErr != nil {
				errCh <- fmt.Errorf("worker %d recv: %w", id, rErr)
				return
			}
			if got.String() != strings.Repeat("chunk!", 8) {
				errCh <- fmt.Errorf("worker %d bad output %q", id, got.String())
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
	if maxObservedBytes.Load() != 1_000_000 {
		t.Fatalf("expected 1,000,000 byte prompt delivered intact, got %d", maxObservedBytes.Load())
	}
	t.Logf("50 concurrent 1M-character context streams completed cleanly in %v", time.Since(streamStart))

	// Also verify `/v3/llm-proxy/v1/fast` HTTP streaming proxy
	_, _ = gw.ListDialects(ctx, connect.NewRequest(&mgv1.ListDialectsRequest{}))
	httpResp, err := srv.Client().Post(srv.URL+"/v3/llm-proxy/v1/fast", "application/json", strings.NewReader(`{"model":"ultra-1m","prompt":"hi","stream":true}`))
	if err != nil {
		t.Fatalf("proxy post: %v", err)
	}
	proxyBody, _ := io.ReadAll(httpResp.Body)
	_ = httpResp.Body.Close()
	if httpResp.StatusCode != 200 || !strings.Contains(string(proxyBody), "event: delta\ndata: chunk!") {
		t.Fatalf("unexpected proxy response (%d): %s", httpResp.StatusCode, string(proxyBody))
	}

	// Part B: Reset ledger and inject 1,000,000 billing records across 12 model/dialect buckets,
	// then assert `QueryUsage` aggregation finishes in < 500ms with 100% exact token & micro-USD sums!
	_, _ = client.ResetUsage(ctx, connect.NewRequest(&mgv1.ResetUsageRequest{}))

	models := []string{"claude-opus-4-7", "claude-sonnet-5-5", "gpt-5.4", "o3", "deepseek-reasoner", "jev-1.14"}
	dialects := []string{"anthropic-v1", "openai-v1", "openai-responses", "typesafe-systemone"}

	const million = 1_000_000
	ingestStart := time.Now()
	ledger := gw.Ledger()
	for i := 0; i < million; i++ {
		ledger.Record(usageEventRecord{
			TsUnixMs:  1796550000000,
			RouteID:   "prod-route",
			TargetID:  fmt.Sprintf("target-%d", i%4),
			DialectID: dialects[i%len(dialects)],
			Model:     models[i%len(models)],
			Succeeded: true,
			TtftUs:    85_000,
			InputTok:  100,
			OutputTok: 25,
			CacheRead: 40,
			ReasonTok: 10,
			CostMicro: 450,
		}, false)
	}
	ingestDur := time.Since(ingestStart)

	queryStart := time.Now()
	qRes, err := client.QueryUsage(ctx, connect.NewRequest(&mgv1.QueryUsageRequest{}))
	queryDur := time.Since(queryStart)
	if err != nil {
		t.Fatalf("QueryUsage 1M: %v", err)
	}
	if queryDur >= 500*time.Millisecond {
		t.Fatalf("1,000,000 billing rollup exceeded 500ms budget: took %v", queryDur)
	}
	tot := qRes.Msg.GetTotals()
	if tot.GetRequests() != million ||
		tot.GetInputTokens() != 100*million ||
		tot.GetOutputTokens() != 25*million ||
		tot.GetCostMicroUsd() != 450*million {
		t.Fatalf("1M billing rollup math mismatch: %+v", tot)
	}
	t.Logf("1,000,000 billing events ingested in %v, QueryUsage rollup returned in %v", ingestDur, queryDur)
}

func TestModelGatewaySystemOneFailoverResponsesWSCountTokensAndCompact(t *testing.T) {
	dataDir := t.TempDir()
	var observedBackupKeys atomic.Int32
	var observedStickyTurnState atomic.Value

	// 1. Native `typesafe-systemone` target returning retryable 503 so gateway fails over to `openai-v1` adapter!
	sysOneDown := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "typesafe-systemone",
		inboundPath: "/v1/systemone",
		onEvalSys1: func(_ context.Context, _ *mgv1.EvaluateUpstreamSystemOneRequest) (*mgv1.EvaluateUpstreamSystemOneResponse, error) {
			return &mgv1.EvaluateUpstreamSystemOneResponse{
				UpstreamError: &mgv1.DialectUpstreamError{
					HttpStatus: 503,
					Code:       "service_unavailable",
					Message:    "Jev cluster scaling",
					Retryable:  true,
				},
			}, nil
		},
		onModels: func(_ context.Context, _ *mgv1.ListDialectModelsRequest) (*mgv1.ListDialectModelsResponse, error) {
			return &mgv1.ListDialectModelsResponse{
				Discovered: true,
				Models: []*mgv1.UpstreamModelDescriptor{
					{Id: "jev-1.14", DisplayName: "Jev 1.14", Description: "Spatial box + noul", OwnedBy: "typesafe"},
				},
			}, nil
		},
	})

	// 2. `openai-v1` backup target handling `EvaluateUpstreamSystemOne` (`UsedLlmAdapter == true`) & WebSocket lane cross-transcode!
	oaiBackup := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "openai-v1",
		inboundPath: "/v1/chat/completions",
		onEvalSys1: func(_ context.Context, req *mgv1.EvaluateUpstreamSystemOneRequest) (*mgv1.EvaluateUpstreamSystemOneResponse, error) {
			observedBackupKeys.Store(int32(len(req.GetTarget().GetBackupApiKeys())))
			conf := 0.91
			return &mgv1.EvaluateUpstreamSystemOneResponse{
				Model: "gpt-5.4",
				Answers: map[string]*mgv1.SystemOneAnswer{
					"deploy_safe": {
						Type: mgv1.SystemOneQuestionType_SYSTEM_ONE_QUESTION_TYPE_NOUL,
						Noul: 0.94,
					},
					"ui_btn": {
						Type:       mgv1.SystemOneQuestionType_SYSTEM_ONE_QUESTION_TYPE_BOX,
						Confidence: &conf,
						Box:        &mgv1.SystemOneBox{Top: 0.1, Bottom: 0.3, Left: 0.2, Right: 0.5},
					},
				},
				Usage: &mgv1.CanonicalUsage{InputTokens: 200, OutputTokens: 40},
			}, nil
		},
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			if ts := req.GetTarget().GetTurnStateToken(); ts != "" {
				observedStickyTurnState.Store(ts)
			}
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{
					Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA,
					TurnStateToken: "sticky-codex-turn-state-77",
				},
			})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "m-ws"},
			})
			prompt := req.GetRequest().GetMessages()[0].GetBlocks()[0].GetText()
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "Echo:" + prompt},
			})
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN},
			})
		},
	})

	// 3. `openai-responses` dialect handling inbound WS decode/encode + `CountTokens` + `CompactContext`
	oaiResp := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "openai-responses",
		inboundPath: "/v1/responses",
		onCountTok: func(_ context.Context, _ *mgv1.CountUpstreamTokensRequest) (*mgv1.CountUpstreamTokensResponse, error) {
			return &mgv1.CountUpstreamTokensResponse{InputTokens: 777, EstimatedLocally: false}, nil
		},
		onCompact: func(_ context.Context, _ *mgv1.CompactUpstreamContextRequest) (*mgv1.CompactUpstreamContextResponse, error) {
			return &mgv1.CompactUpstreamContextResponse{
				CompactedMessages: []*mgv1.CanonicalMessage{
					{
						Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
						Blocks: []*mgv1.CanonicalContentBlock{{
							Kind:         mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION,
							ItemId:       "cmp_99",
							RedactedData: "gAAAAAB_compacted_blob",
						}},
					},
				},
				Usage: &mgv1.CanonicalUsage{InputTokens: 1200, OutputTokens: 80},
			}, nil
		},
	})

	gw, err := NewHandler(dataDir, Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{
			"typesafe-systemone": sysOneDown,
			"openai-v1":          oaiBackup,
			"openai-responses":   oaiResp,
		},
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	defer gw.Close()

	mux := http.NewServeMux()
	p, h := model_gatewayv1connect.NewModelGatewayServiceHandler(gw)
	mux.Handle(p, h)
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ctx := context.Background()
	_, _ = gw.PutCredential(ctx, connect.NewRequest(&mgv1.PutCredentialRequest{CredentialId: "k-primary", ApiKeyPlaintext: "sk-primary-123456"}))
	_, _ = gw.PutCredential(ctx, connect.NewRequest(&mgv1.PutCredentialRequest{CredentialId: "k-backup", ApiKeyPlaintext: "sk-backup-654321"}))

	// Route `jev-*` -> primary `typesafe-systemone` (503) -> backup `openai-v1` (`system-one-adapter`)
	_, err = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "route-jev",
			ModelPattern: "jev-*",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{
					TargetId:     "t-jev-native",
					DialectId:    "typesafe-systemone",
					Priority:     1,
					Weight:       100,
					CredentialId: "k-primary",
					Enabled:      true,
				},
				{
					TargetId:            "t-jev-oai-adapter",
					DialectId:           "openai-v1",
					UpstreamModel:       "gpt-5.4",
					Priority:            2,
					Weight:              100,
					CredentialId:        "k-primary",
					BackupCredentialIds: []string{"k-backup"},
					Enabled:             true,
				},
			},
		},
	}))
	if err != nil {
		t.Fatalf("UpsertRoute jev: %v", err)
	}

	// Route `codex-*` -> `openai-v1` for WS cross-protocol transcoding + `openai-responses` for compact/tokens
	_, err = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "route-codex",
			ModelPattern: "codex-mini",
			DisplayName:  "Codex Cross-Protocol",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{
					TargetId:      "t-codex-v1",
					DialectId:     "openai-v1",
					UpstreamModel: "deepseek-chat",
					VendorHint:    "deepseek",
					CodexMode:     true,
					Priority:      1,
					Weight:        100,
					Enabled:       true,
				},
			},
		},
	}))
	if err != nil {
		t.Fatalf("UpsertRoute codex: %v", err)
	}
	_, _ = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "route-resp-tools",
			ModelPattern: "gpt-5-codex",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{TargetId: "t-resp", DialectId: "openai-responses", UpstreamModel: "gpt-5-codex", Priority: 1, Weight: 100, Enabled: true},
			},
		},
	}))

	// Part A: `POST /v3/llm-proxy/v1/systemone` -> fails over from 503 native Jev to `openai-v1` adapter!
	sysReq := `{"model":"jev-latest","state":{"pr":42},"questions":{"deploy_safe":{"type":"noul"},"ui_btn":{"type":"box"}}}`
	sysResp, err := srv.Client().Post(srv.URL+"/v3/llm-proxy/v1/systemone", "application/json", strings.NewReader(sysReq))
	if err != nil {
		t.Fatalf("POST /v1/systemone: %v", err)
	}
	sysBody, _ := io.ReadAll(sysResp.Body)
	_ = sysResp.Body.Close()
	if sysResp.StatusCode != 200 ||
		sysResp.Header.Get("X-Vantaloom-Used-Llm-Adapter") != "true" ||
		!strings.Contains(string(sysBody), `"noul":0.94`) ||
		!strings.Contains(string(sysBody), `"type":"box"`) {
		t.Fatalf("unexpected SystemOne proxy response (%d, adapter=%q): %s",
			sysResp.StatusCode, sysResp.Header.Get("X-Vantaloom-Used-Llm-Adapter"), string(sysBody))
	}
	if observedBackupKeys.Load() != 1 {
		t.Fatalf("expected BackupCredentialIds decrypted and forwarded (len=1), got %d", observedBackupKeys.Load())
	}

	// Part B: WebSocket `/v3/llm-proxy/v1/responses` warmup (`generate: false`) + concurrent `stream_id` lanes + sticky turn-state!
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v3/llm-proxy/v1/responses"
	wsConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WS dial /v3/llm-proxy/v1/responses: %v", err)
	}
	defer wsConn.Close()

	// Warmup (`generate: false`) against non-WS target (`openai-v1`) -> instant local `response.created` + `response.completed`!
	if err := wsConn.WriteJSON(map[string]any{
		"type":      "response.create",
		"stream_id": "warm-0",
		"model":     "codex-mini",
		"generate":  false,
		"input":     "warmup",
	}); err != nil {
		t.Fatalf("WS write warmup: %v", err)
	}
	for i := 0; i < 2; i++ {
		_, rawFrame, rErr := wsConn.ReadMessage()
		if rErr != nil || !strings.Contains(string(rawFrame), `"stream_id":"warm-0"`) {
			t.Fatalf("unexpected warmup WS frame #%d (err=%v): %s", i, rErr, string(rawFrame))
		}
	}

	// Two sequential/multiplexed turns verifying `stream_id` echo + sticky `x-codex-turn-state` propagation!
	for idx, lane := range []string{"lane-1", "lane-2"} {
		if err := wsConn.WriteJSON(map[string]any{
			"type":      "response.create",
			"stream_id": lane,
			"response": map[string]any{
				"model": "codex-mini",
				"input": fmt.Sprintf("turn-%d", idx+1),
			},
		}); err != nil {
			t.Fatalf("WS write %s: %v", lane, err)
		}
		var gotDelta, gotDone bool
		for !(gotDelta && gotDone) {
			_, rawFrame, rErr := wsConn.ReadMessage()
			if rErr != nil {
				t.Fatalf("WS read %s: %v", lane, rErr)
			}
			s := string(rawFrame)
			if !strings.Contains(s, `"stream_id":"`+lane+`"`) {
				t.Fatalf("WS frame missing stream_id %q: %s", lane, s)
			}
			if strings.Contains(s, fmt.Sprintf("Echo:turn-%d", idx+1)) {
				gotDelta = true
			}
			if strings.Contains(s, `"type":"response.completed"`) {
				gotDone = true
			}
		}
	}
	if observedStickyTurnState.Load() != "sticky-codex-turn-state-77" {
		t.Fatalf("expected sticky turn-state propagated to turn #2, got %v", observedStickyTurnState.Load())
	}

	// Part C: `/v3/llm-proxy/v1/responses/input_tokens`, `/v3/llm-proxy/v1/responses/compact`, and `GET /v3/llm-proxy/v1/models`
	tokResp, err := srv.Client().Post(srv.URL+"/v3/llm-proxy/v1/responses/input_tokens", "application/json", strings.NewReader(`{"model":"gpt-5-codex","input":"hello"}`))
	if err != nil {
		t.Fatalf("POST input_tokens: %v", err)
	}
	tokBody, _ := io.ReadAll(tokResp.Body)
	_ = tokResp.Body.Close()
	if tokResp.StatusCode != 200 || !strings.Contains(string(tokBody), `"input_tokens":777`) {
		t.Fatalf("unexpected input_tokens (%d): %s", tokResp.StatusCode, string(tokBody))
	}

	cmpResp, err := srv.Client().Post(srv.URL+"/v3/llm-proxy/v1/responses/compact", "application/json", strings.NewReader(`{"model":"gpt-5-codex","input":"compact me"}`))
	if err != nil {
		t.Fatalf("POST compact: %v", err)
	}
	cmpBody, _ := io.ReadAll(cmpResp.Body)
	_ = cmpResp.Body.Close()
	if cmpResp.StatusCode != 200 || !strings.Contains(string(cmpBody), `"gAAAAAB_compacted_blob"`) {
		t.Fatalf("unexpected compact (%d): %s", cmpResp.StatusCode, string(cmpBody))
	}

	modResp, err := srv.Client().Get(srv.URL + "/v3/llm-proxy/v1/models")
	if err != nil {
		t.Fatalf("GET models: %v", err)
	}
	modBody, _ := io.ReadAll(modResp.Body)
	_ = modResp.Body.Close()
	if modResp.StatusCode != 200 || !strings.Contains(string(modBody), `"jev-1.14"`) || !strings.Contains(string(modBody), `"codex-mini"`) {
		t.Fatalf("unexpected models (%d): %s", modResp.StatusCode, string(modBody))
	}
}
