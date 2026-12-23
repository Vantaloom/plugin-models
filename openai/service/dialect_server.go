// Package service implements `LlmDialectService` inside `plugins/llm-openai` (`builtin.llm-openai`),
// providing full-featured support for:
//   - `llm.dialect.openai-v1` (and alias `llm.dialect.openai-chat`): `/v1/chat/completions` across 11+ vendors
//   - `llm.dialect.openai-responses`: `/v1/responses` over HTTP SSE and persistent multiplexed WebSocket
package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/llmwire"
)

const (
	DialectOpenAIV1        = "openai-v1"
	DialectOpenAIChat      = "openai-chat"
	DialectOpenAIResponses = "openai-responses"
	PluginID               = "builtin.llm-openai"
)

// Handler implements `LlmDialectServiceHandler` for OpenAI v1 Chat & OpenAI Responses (HTTP SSE + WebSocket).
type Handler struct {
	model_gatewayv1connect.UnimplementedLlmDialectServiceHandler
	httpClient *http.Client
	wsPool     *ResponsesWSPool
	counts     tokenCounts
}

func NewHandler(hc *http.Client) *Handler {
	if hc == nil {
		hc = llmwire.NewUpstreamHTTPClient()
	}
	return &Handler{
		httpClient: hc,
		wsPool:     NewResponsesWSPool(),
	}
}

func (h *Handler) Close() {
	if h.wsPool != nil {
		h.wsPool.Close()
	}
}

func (h *Handler) clientFor(target *mgv1.DialectUpstreamTarget) *http.Client {
	if target != nil {
		if p := strings.TrimSpace(target.GetOutboundProxyUrl()); p != "" {
			return llmwire.UpstreamHTTPClientForProxy(p)
		}
	}
	return h.httpClient
}

func (h *Handler) GetDialectInfo(_ context.Context, _ *connect.Request[mgv1.GetDialectInfoRequest]) (*connect.Response[mgv1.GetDialectInfoResponse], error) {
	return connect.NewResponse(&mgv1.GetDialectInfoResponse{
		Dialects: []*mgv1.DialectDescriptor{
			{
				DialectId:            DialectOpenAIV1,
				DisplayName:          "OpenAI Chat Completions v1",
				ProtocolVersion:      "2026-10",
				PluginId:             PluginID,
				InboundHttpPaths:     []string{"/v1/chat/completions", "/chat/completions"},
				SupportsStreaming:    true,
				SupportsTools:        true,
				SupportsVision:       true,
				SupportsThinking:     true,
				SupportsPromptCache:  true,
				SupportsInboundProxy: true,
				SupportsTokenCount:   true,
			},
			{
				DialectId:            DialectOpenAIChat,
				DisplayName:          "OpenAI Chat Completions",
				ProtocolVersion:      "2026-10",
				PluginId:             PluginID,
				InboundHttpPaths:     []string{"/v1/chat/completions"},
				SupportsStreaming:    true,
				SupportsTools:        true,
				SupportsVision:       true,
				SupportsThinking:     true,
				SupportsPromptCache:  true,
				SupportsInboundProxy: true,
				SupportsTokenCount:   true,
			},
			{
				DialectId:            DialectOpenAIResponses,
				DisplayName:          "OpenAI Responses",
				ProtocolVersion:      "2026-10",
				PluginId:             PluginID,
				InboundHttpPaths:     []string{"/v1/responses", "/responses"},
				SupportsStreaming:    true,
				SupportsTools:        true,
				SupportsVision:       true,
				SupportsThinking:     true,
				SupportsPromptCache:  true,
				SupportsInboundProxy: true,
				SupportsWebsocket:    true,
				SupportsTokenCount:   true,
				SupportsCompaction:   true,
			},
		},
	}), nil
}

func collectTargetKeys(target *mgv1.DialectUpstreamTarget) []string {
	var out []string
	seen := make(map[string]bool)
	add := func(k string) {
		t := strings.TrimSpace(k)
		if !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	add(target.GetApiKey())
	for _, bk := range target.GetBackupApiKeys() {
		if strings.TrimSpace(bk) != "" {
			add(bk)
		}
	}
	if len(out) == 0 {
		return []string{""}
	}
	return out
}

func applyAuthHeadersWithKey(h http.Header, target *mgv1.DialectUpstreamTarget, apiKey string) {
	for k, v := range target.GetExtraHeaders() {
		if strings.TrimSpace(k) != "" {
			h.Set(k, v)
		}
	}
	key := strings.TrimSpace(apiKey)
	if key == "" {
		return
	}
	hdr := strings.TrimSpace(target.GetAuthHeader())
	if hdr == "" {
		hdr = "Authorization"
	}
	prefix := target.GetAuthPrefix()
	if prefix == "" && strings.EqualFold(hdr, "Authorization") {
		prefix = "Bearer "
	}
	h.Set(hdr, prefix+key)
}

func mapFinishReason(raw string) mgv1.CanonicalStopReason {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "stop", "completed", "end_turn":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN
	case "length", "max_output_tokens", "max_tokens":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS
	case "tool_calls", "function_call", "tool_use":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE
	case "content_filter":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_CONTENT_FILTER
	case "model_context_window_exceeded":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MODEL_CONTEXT_WINDOW_EXCEEDED
	default:
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN
	}
}

func connectHTTPError(status int, msg string) error {
	switch {
	case status == http.StatusUnauthorized:
		return connect.NewError(connect.CodeUnauthenticated, errors.New(msg))
	case status == http.StatusForbidden:
		return connect.NewError(connect.CodePermissionDenied, errors.New(msg))
	case status == http.StatusNotFound:
		return connect.NewError(connect.CodeNotFound, errors.New(msg))
	case status == http.StatusTooManyRequests:
		return connect.NewError(connect.CodeResourceExhausted, errors.New(msg))
	case status >= 400 && status < 500:
		return connect.NewError(connect.CodeInvalidArgument, errors.New(msg))
	default:
		return connect.NewError(connect.CodeUnavailable, errors.New(msg))
	}
}

func mergeExtraBodyJSON(body map[string]any, rawExtra string) error {
	trimmed := strings.TrimSpace(rawExtra)
	if trimmed == "" {
		return nil
	}
	var extraMap map[string]any
	if err := json.Unmarshal([]byte(trimmed), &extraMap); err != nil || extraMap == nil {
		if err == nil {
			err = errors.New("extra_body_json must be a JSON object")
		}
		return fmt.Errorf("invalid extra_body_json: %w", err)
	}
	for k, v := range extraMap {
		body[k] = v
	}
	return nil
}

// StreamUpstream streams canonical chunks from `/v1/responses` (WebSocket OR HTTP SSE — failing fast on WS
// failure without silent HTTP SSE fallback when WebSocket is selected) or `/v1/chat/completions`.
func (h *Handler) StreamUpstream(
	ctx context.Context,
	req *connect.Request[mgv1.StreamUpstreamRequest],
	stream *connect.ServerStream[mgv1.StreamUpstreamResponse],
) error {
	target := req.Msg.GetTarget()
	canon := req.Msg.GetRequest()
	if target == nil || canon == nil {
		return connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing target or request"))
	}
	model := strings.TrimSpace(target.GetUpstreamModel())
	if model == "" {
		model = canon.GetModel()
	}

	if target.GetDialectId() == DialectOpenAIResponses {
		vendor := detectVendor(target, model)
		emit := func(ch *mgv1.CanonicalStreamChunk) error {
			return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: ch})
		}
		emitErr := func(upErr *mgv1.DialectUpstreamError) error {
			return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: upErr})
		}

		if shouldPreferResponsesWS(target, canon, vendor) {
			return h.streamResponsesWS(ctx, target, canon, model, vendor, emit, emitErr)
		}
		return h.streamResponsesHTTP(ctx, target, canon, model, vendor, emit, emitErr)
	}

	return h.streamChatUpstream(ctx, target, canon, model, stream)
}

func (h *Handler) DecodeInboundRequest(
	_ context.Context,
	req *connect.Request[mgv1.DecodeInboundRequestRequest],
) (*connect.Response[mgv1.DecodeInboundRequestResponse], error) {
	isResponses := req.Msg.GetDialectId() == DialectOpenAIResponses ||
		strings.Contains(req.Msg.GetHttpPath(), "/responses")
	if isResponses {
		canon, isStream, err := decodeResponsesInbound(req.Msg.GetRawBody())
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		return connect.NewResponse(&mgv1.DecodeInboundRequestResponse{Request: canon, Stream: isStream}), nil
	}
	canon, isStream, err := decodeChatV1Inbound(req.Msg.GetRawBody())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	return connect.NewResponse(&mgv1.DecodeInboundRequestResponse{Request: canon, Stream: isStream}), nil
}

func (h *Handler) EncodeInboundStream(
	_ context.Context,
	req *connect.Request[mgv1.EncodeInboundStreamRequest],
) (*connect.Response[mgv1.EncodeInboundStreamResponse], error) {
	if req.Msg.GetDialectId() == DialectOpenAIResponses {
		res, err := encodeResponsesInbound(req.Msg)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		return connect.NewResponse(res), nil
	}
	res, err := encodeChatV1Inbound(req.Msg)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(res), nil
}

// CountUpstreamTokens calls `POST /v1/responses/input_tokens` on `openai-responses` upstreams, propagating
// real payload, proxy, transport, and HTTP errors instead of swallowing them into a fake local estimate.
func (h *Handler) CountUpstreamTokens(
	ctx context.Context,
	req *connect.Request[mgv1.CountUpstreamTokensRequest],
) (*connect.Response[mgv1.CountUpstreamTokensResponse], error) {
	target := req.Msg.GetTarget()
	canon := req.Msg.GetRequest()
	if canon == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing request"))
	}
	if target != nil {
		if rawProxy := strings.TrimSpace(target.GetOutboundProxyUrl()); rawProxy != "" &&
			!strings.EqualFold(rawProxy, "direct") && !strings.EqualFold(rawProxy, "env") && !strings.EqualFold(rawProxy, "environment") {
			if _, err := llmwire.ValidateOutboundProxyURL(rawProxy); err != nil {
				return nil, connect.NewError(connect.CodeInvalidArgument, err)
			}
		}
	}
	if err := mergeExtraBodyJSON(map[string]any{}, canon.GetExtraBodyJson()); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	if target != nil && target.GetDialectId() == DialectOpenAIResponses {
		model := defaultIfEmpty(target.GetUpstreamModel(), canon.GetModel())
		vendor := detectVendor(target, model)
		endpoint := resolveResponsesHTTPURL(target.GetBaseUrl(), vendor, "/input_tokens", target)
		payloadMap, err := buildResponsesPayload(canon, target, model, vendor, llmwire.LearnedQuirks{}, false, false, true)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		raw, err := json.Marshal(payloadMap)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		httpReq.Header.Set("Content-Type", "application/json")
		applyResponsesHeaders(httpReq.Header, target, target.GetApiKey(), vendor, false)

		// Tool discovery may issue dozens of token probes at once. They share
		// the channel's quota with generation, which must never wait here.
		// A server-side conversation can gain turns between identical requests.
		cacheable := payloadMap["conversation"] == nil && payloadMap["previous_response_id"] == nil
		cached, finish, err := h.counts.begin(ctx, httpReq, target, raw, cacheable)
		if err != nil {
			return nil, err
		}
		if cached != nil {
			return connect.NewResponse(&mgv1.CountUpstreamTokensResponse{InputTokens: *cached}), nil
		}
		var measured *uint64
		var retryAfterMs uint32
		defer func() { finish(measured, retryAfterMs) }()
		resp, err := h.clientFor(target).Do(httpReq)
		if err != nil {
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("input_tokens request failed: %w", err))
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			retryAfterMs = llmwire.ParseRetryAfterMs(resp.Header)
		}
		bodyBytes, rErr := llmwire.ReadHTTPBodyBounded(resp, 1<<20)
		_ = resp.Body.Close()
		if rErr != nil {
			return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("reading input_tokens response failed: %w", rErr))
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, connectHTTPError(resp.StatusCode, fmt.Sprintf("upstream input_tokens HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes))))
		}
		var parsed struct {
			InputTokens *uint64 `json:"input_tokens"`
		}
		if err := json.Unmarshal(bodyBytes, &parsed); err != nil || parsed.InputTokens == nil {
			if err == nil {
				err = errors.New("missing input_tokens field in upstream response")
			}
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("invalid input_tokens JSON: %w", err))
		}
		measured = parsed.InputTokens
		return connect.NewResponse(&mgv1.CountUpstreamTokensResponse{
			InputTokens:      *measured,
			EstimatedLocally: false,
		}), nil
	}

	return connect.NewResponse(&mgv1.CountUpstreamTokensResponse{
		InputTokens:      llmwire.EstimateTokensLocally(canon),
		EstimatedLocally: true,
	}), nil
}

// CompactUpstreamContext calls `POST /v1/responses/compact` (`CompactedResponse`).
func (h *Handler) CompactUpstreamContext(
	ctx context.Context,
	req *connect.Request[mgv1.CompactUpstreamContextRequest],
) (*connect.Response[mgv1.CompactUpstreamContextResponse], error) {
	target := req.Msg.GetTarget()
	canon := req.Msg.GetRequest()
	if target == nil || canon == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing target or request"))
	}
	model := defaultIfEmpty(target.GetUpstreamModel(), canon.GetModel())
	vendor := detectVendor(target, model)
	endpoint := resolveResponsesHTTPURL(target.GetBaseUrl(), vendor, "/compact", target)

	payloadMap, err := buildResponsesPayload(canon, target, model, vendor, llmwire.LearnedQuirks{}, false, true, false)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	raw, _ := json.Marshal(payloadMap)
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	applyResponsesHeaders(httpReq.Header, target, target.GetApiKey(), vendor, false)

	resp, err := h.clientFor(target).Do(httpReq)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, err)
	}
	bodyBytes, _ := llmwire.ReadHTTPBodyBounded(resp, 16<<20)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, connectHTTPError(resp.StatusCode, fmt.Sprintf("compact HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(bodyBytes))))
	}

	var comp struct {
		Output []struct {
			ID               string          `json:"id"`
			Type             string          `json:"type"`
			Role             string          `json:"role"`
			Content          json.RawMessage `json:"content"`
			EncryptedContent string          `json:"encrypted_content"`
		} `json:"output"`
		Usage *struct {
			InputTokens        uint64 `json:"input_tokens"`
			OutputTokens       uint64 `json:"output_tokens"`
			InputTokensDetails *struct {
				CachedTokens uint64 `json:"cached_tokens"`
			} `json:"input_tokens_details"`
			OutputTokensDetails *struct {
				ReasoningTokens uint64 `json:"reasoning_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(bodyBytes, &comp); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}

	var outMsgs []*mgv1.CanonicalMessage
	for _, item := range comp.Output {
		if item.Type == "compaction" {
			outMsgs = append(outMsgs, &mgv1.CanonicalMessage{
				Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
				Blocks: []*mgv1.CanonicalContentBlock{{
					Kind:         mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION,
					ItemId:       item.ID,
					RedactedData: item.EncryptedContent,
				}},
			})
		} else {
			role := mgv1.CanonicalRole_CANONICAL_ROLE_USER
			if item.Role == "assistant" {
				role = mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT
			}
			outMsgs = append(outMsgs, &mgv1.CanonicalMessage{
				Role:   role,
				Blocks: decodeResponsesContentParts(item.Content),
			})
		}
	}
	var usage mgv1.CanonicalUsage
	if comp.Usage != nil {
		usage.InputTokens = comp.Usage.InputTokens
		usage.OutputTokens = comp.Usage.OutputTokens
		if comp.Usage.InputTokensDetails != nil {
			usage.CacheReadTokens = comp.Usage.InputTokensDetails.CachedTokens
		}
		if comp.Usage.OutputTokensDetails != nil {
			usage.ReasoningTokens = comp.Usage.OutputTokensDetails.ReasoningTokens
		}
	}
	return connect.NewResponse(&mgv1.CompactUpstreamContextResponse{
		CompactedMessages: outMsgs,
		Usage:             &usage,
	}), nil
}

// ListDialectModels queries `GET .../models` on the OpenAI/vendor endpoint, failing fast on network,
// proxy, HTTP 4xx/5xx, or JSON parse failures instead of returning `Discovered: false` or static defaults.
func (h *Handler) ListDialectModels(
	ctx context.Context,
	req *connect.Request[mgv1.ListDialectModelsRequest],
) (*connect.Response[mgv1.ListDialectModelsResponse], error) {
	target := req.Msg.GetTarget()
	if target == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing target"))
	}
	vendor := detectVendor(target, target.GetUpstreamModel())
	modelsURL := resolveModelsURL(target.GetBaseUrl(), vendor)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, modelsURL, nil)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	applyAuthHeadersWithKey(httpReq.Header, target, target.GetApiKey())
	resp, err := h.clientFor(target).Do(httpReq)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("upstream /models request failed: %w", err))
	}
	raw, rErr := llmwire.ReadHTTPBodyBounded(resp, 4<<20)
	_ = resp.Body.Close()
	if rErr != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("reading upstream /models body failed: %w", rErr))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, connectHTTPError(resp.StatusCode, fmt.Sprintf("upstream /models returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw))))
	}

	type modelRow struct {
		ID      string `json:"id"`
		Name    string `json:"name"`
		OwnedBy string `json:"owned_by"`
	}
	var list struct {
		Data   []modelRow `json:"data"`
		Models []modelRow `json:"models"`
	}
	var rows []modelRow
	if err := json.Unmarshal(raw, &list); err == nil && (list.Data != nil || list.Models != nil) {
		rows = append(rows, list.Data...)
		rows = append(rows, list.Models...)
	} else if errArr := json.Unmarshal(raw, &rows); errArr != nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("invalid /models JSON payload: %w", err))
	}

	out := make([]*mgv1.UpstreamModelDescriptor, 0, len(rows))
	for _, m := range rows {
		id := strings.TrimSpace(m.ID)
		if id == "" {
			id = strings.TrimSpace(m.Name)
		}
		if id != "" {
			out = append(out, &mgv1.UpstreamModelDescriptor{
				Id:          id,
				DisplayName: defaultIfEmpty(m.Name, id),
				OwnedBy:     m.OwnedBy,
			})
		}
	}
	return connect.NewResponse(&mgv1.ListDialectModelsResponse{
		Models:     out,
		Discovered: len(out) > 0,
	}), nil
}

// EvaluateUpstreamSystemOne bridges a `SystemOneEvalPayload` onto an OpenAI v1 / Responses target.
func (h *Handler) EvaluateUpstreamSystemOne(
	ctx context.Context,
	req *connect.Request[mgv1.EvaluateUpstreamSystemOneRequest],
) (*connect.Response[mgv1.EvaluateUpstreamSystemOneResponse], error) {
	target := req.Msg.GetTarget()
	payload := req.Msg.GetPayload()
	if target == nil || payload == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing target or payload"))
	}
	model := defaultIfEmpty(target.GetUpstreamModel(), payload.GetModel())
	canonReq, err := llmwire.BuildSystemOneAdapterRequest(model, payload)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	var textBuf strings.Builder
	usage := &mgv1.CanonicalUsage{}
	var upErr *mgv1.DialectUpstreamError

	vendor := detectVendor(target, model)
	emit := func(ch *mgv1.CanonicalStreamChunk) error {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			textBuf.WriteString(ch.GetTextDelta())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
			if ch.GetUsage() != nil {
				usage = ch.GetUsage()
			}
		}
		return nil
	}
	emitErr := func(e *mgv1.DialectUpstreamError) error {
		upErr = e
		return nil
	}

	if target.GetDialectId() == DialectOpenAIResponses {
		var runErr error
		if shouldPreferResponsesWS(target, canonReq, vendor) {
			runErr = h.streamResponsesWS(ctx, target, canonReq, model, vendor, emit, emitErr)
		} else {
			runErr = h.streamResponsesHTTP(ctx, target, canonReq, model, vendor, emit, emitErr)
		}
		if runErr != nil && upErr == nil {
			return nil, runErr
		}
	} else {
		payloadBytes, bErr := buildChatV1Payload(canonReq, target, model, vendor, llmwire.DefaultLearner.Snapshot(target.GetBaseUrl(), model).WithModelTraits(target.GetModelTraits()))
		if bErr != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, bErr)
		}
		httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, resolveChatV1URL(target.GetBaseUrl(), vendor), bytes.NewReader(payloadBytes))
		httpReq.Header.Set("Content-Type", "application/json")
		httpReq.Header.Set("Accept", "text/event-stream")
		applyAuthHeadersWithKey(httpReq.Header, target, target.GetApiKey())
		resp, doErr := h.clientFor(target).Do(httpReq)
		if doErr != nil {
			return connect.NewResponse(&mgv1.EvaluateUpstreamSystemOneResponse{
				UpstreamError: &mgv1.DialectUpstreamError{Code: "transport_error", Message: doErr.Error(), Retryable: true},
			}), nil
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return connect.NewResponse(&mgv1.EvaluateUpstreamSystemOneResponse{
				UpstreamError: &mgv1.DialectUpstreamError{
					HttpStatus:   uint32(resp.StatusCode),
					Code:         fmt.Sprintf("http_%d", resp.StatusCode),
					Message:      llmwire.ReadBoundedErrorBody(resp.Body),
					Retryable:    llmwire.IsRetryableHTTPStatus(resp.StatusCode),
					RetryAfterMs: llmwire.ParseRetryAfterMs(resp.Header),
				},
			}), nil
		}
		sawDone := false
		sseErr := llmwire.ReadSSEStream(resp.Body, 0, func(_ string, data []byte) error {
			trimmed := bytes.TrimSpace(data)
			if len(trimmed) == 0 {
				return nil
			}
			if bytes.Equal(trimmed, []byte("[DONE]")) {
				sawDone = true
				return nil
			}
			var ev oaiStreamChunk
			if json.Unmarshal(trimmed, &ev) == nil {
				for _, ch := range ev.Choices {
					textBuf.WriteString(ch.Delta.Content)
					if ch.FinishReason != nil && *ch.FinishReason != "" {
						sawDone = true
					}
				}
				if ev.Usage != nil {
					usage.InputTokens = ev.Usage.PromptTokens
					usage.OutputTokens = ev.Usage.CompletionTokens
				}
			}
			return nil
		})
		if sseErr != nil {
			upErr = &mgv1.DialectUpstreamError{
				Code:      "stream_interrupted",
				Message:   sseErr.Error(),
				Retryable: true,
			}
		} else if !sawDone {
			upErr = &mgv1.DialectUpstreamError{
				Code:      "stream_interrupted",
				Message:   "upstream SystemOne SSE stream disconnected prematurely before [DONE] or finish_reason",
				Retryable: true,
			}
		}
	}

	if upErr != nil {
		return connect.NewResponse(&mgv1.EvaluateUpstreamSystemOneResponse{UpstreamError: upErr}), nil
	}
	answers, pErr := llmwire.ParseSystemOneAdapterOutput(textBuf.String(), payload)
	if pErr != nil {
		return nil, connect.NewError(connect.CodeInternal, pErr)
	}
	return connect.NewResponse(&mgv1.EvaluateUpstreamSystemOneResponse{
		Model:   model,
		Answers: answers,
		Usage:   usage,
	}), nil
}

func (h *Handler) PipeInboundStream(
	ctx context.Context,
	stream *connect.BidiStream[mgv1.PipeInboundStreamRequest, mgv1.PipeInboundStreamResponse],
) error {
	var encState []byte
	for {
		msg, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		res, encErr := h.EncodeInboundStream(ctx, connect.NewRequest(&mgv1.EncodeInboundStreamRequest{
			DialectId:      msg.GetDialectId(),
			Stream:         msg.GetStream(),
			RequestedModel: msg.GetRequestedModel(),
			Chunks:         msg.GetChunks(),
			EncoderState:   encState,
		}))
		if encErr != nil {
			return encErr
		}
		encState = res.Msg.GetNextEncoderState()
		if sendErr := stream.Send(&mgv1.PipeInboundStreamResponse{
			Payload:     res.Msg.GetPayload(),
			ContentType: res.Msg.GetContentType(),
		}); sendErr != nil {
			return sendErr
		}
	}
}
