// Package service implements `LlmDialectService` for Anthropic v1 (`/v1/messages` & `/v1/messages/count_tokens`).
package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/llmwire"
)

const (
	DialectAnthropicV1       = "anthropic-v1"
	DialectAnthropicMessages = "anthropic-messages"
	PluginID                 = "builtin.llm-anthropic"
	DefaultAnthropicVersion  = "2023-06-01"
)

type AnthropicVendorKind string

const (
	AnthropicOfficial   AnthropicVendorKind = "anthropic"
	AnthropicBedrock    AnthropicVendorKind = "bedrock"
	AnthropicDeepSeek   AnthropicVendorKind = "deepseek"
	AnthropicMiniMax    AnthropicVendorKind = "minimax"
	AnthropicGLM        AnthropicVendorKind = "glm"
	AnthropicKimi       AnthropicVendorKind = "kimi"
	AnthropicThirdParty AnthropicVendorKind = "third_party"
)

type Handler struct {
	model_gatewayv1connect.UnimplementedLlmDialectServiceHandler
	httpClient *http.Client
}

func NewHandler(hc *http.Client) *Handler {
	if hc == nil {
		hc = llmwire.NewUpstreamHTTPClient()
	}
	return &Handler{httpClient: hc}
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
				DialectId:            DialectAnthropicV1,
				DisplayName:          "Anthropic Messages v1",
				ProtocolVersion:      "2026-10-21",
				PluginId:             PluginID,
				InboundHttpPaths:     []string{"/v1/messages", "/anthropic/v1/messages"},
				SupportsStreaming:    true,
				SupportsTools:        true,
				SupportsVision:       true,
				SupportsThinking:     true,
				SupportsPromptCache:  true,
				SupportsInboundProxy: true,
				SupportsTokenCount:   true,
				SupportsCompaction:   true,
			},
			{
				DialectId:            DialectAnthropicMessages,
				DisplayName:          "Anthropic Messages",
				ProtocolVersion:      DefaultAnthropicVersion,
				PluginId:             PluginID,
				InboundHttpPaths:     []string{"/v1/messages"},
				SupportsStreaming:    true,
				SupportsTools:        true,
				SupportsVision:       true,
				SupportsThinking:     true,
				SupportsPromptCache:  true,
				SupportsInboundProxy: true,
				SupportsTokenCount:   true,
				SupportsCompaction:   true,
			},
		},
	}), nil
}

func detectAnthropicVendor(target *mgv1.DialectUpstreamTarget, model string) AnthropicVendorKind {
	hint := strings.ToLower(strings.TrimSpace(target.GetVendorHint()))
	switch hint {
	case "anthropic", "claude":
		return AnthropicOfficial
	case "bedrock", "aws":
		return AnthropicBedrock
	case "deepseek":
		return AnthropicDeepSeek
	case "minimax":
		return AnthropicMiniMax
	case "glm", "zhipu", "bigmodel", "zai", "z.ai":
		return AnthropicGLM
	case "kimi", "moonshot":
		return AnthropicKimi
	case "compat", "third_party":
		return AnthropicThirdParty
	}

	b := strings.ToLower(strings.TrimSpace(target.GetBaseUrl()))
	switch {
	case b == "" || strings.Contains(b, "anthropic.com"):
		m := strings.ToLower(strings.TrimSpace(model))
		if strings.HasPrefix(m, "deepseek-") {
			return AnthropicDeepSeek
		}
		if strings.HasPrefix(m, "minimax-") {
			return AnthropicMiniMax
		}
		if strings.HasPrefix(m, "glm-") {
			return AnthropicGLM
		}
		if strings.HasPrefix(m, "kimi-") || strings.HasPrefix(m, "moonshot-") {
			return AnthropicKimi
		}
		return AnthropicOfficial
	case strings.Contains(b, "amazonaws.com") || strings.Contains(b, "bedrock"):
		return AnthropicBedrock
	case strings.Contains(b, "deepseek.com"):
		return AnthropicDeepSeek
	case strings.Contains(b, "minimax.io") || strings.Contains(b, "minimaxi.com"):
		return AnthropicMiniMax
	case strings.Contains(b, "bigmodel.cn") || strings.Contains(b, "api.z.ai"):
		return AnthropicGLM
	case strings.Contains(b, "moonshot.cn") || strings.Contains(b, "moonshot.ai") || strings.Contains(b, "kimi.com"):
		return AnthropicKimi
	default:
		m := normalizeClaudeModelID(model)
		if strings.HasPrefix(m, "claude-") {
			return AnthropicOfficial
		}
		return AnthropicThirdParty
	}
}

func isThirdPartyAnthropicCompat(v AnthropicVendorKind) bool {
	return v != AnthropicOfficial && v != AnthropicBedrock
}

func resolveAnthropicEndpointURL(baseURL string, vendor AnthropicVendorKind, subSuffix string) string {
	b := strings.TrimSpace(baseURL)
	if strings.HasSuffix(b, "#") {
		norm, _ := llmwire.NormalizeEndpointURL(b, "anthropic-messages")
		return norm + subSuffix
	}
	if b == "" {
		b = "https://api.anthropic.com"
	}
	if u, err := url.Parse(b); err == nil && isThirdPartyAnthropicCompat(vendor) && u.RawQuery != "" {
		q := u.Query()
		q.Del("beta")
		u.RawQuery = q.Encode()
		b = strings.TrimRight(u.String(), "?")
	}
	b = strings.TrimRight(b, "/")

	lb := strings.ToLower(b)
	if strings.HasSuffix(lb, "/messages") || strings.HasSuffix(lb, "/message") {
		return b + subSuffix
	}

	switch vendor {
	case AnthropicGLM:
		if idx := strings.Index(strings.ToLower(b), "/api/paas/"); idx > 0 {
			b = b[:idx]
		}
		if strings.HasSuffix(b, "/api/anthropic") {
			return b + "/v1/messages" + subSuffix
		}
		if strings.HasSuffix(b, "/v1") {
			return b + "/messages" + subSuffix
		}
		return b + "/api/anthropic/v1/messages" + subSuffix

	case AnthropicDeepSeek, AnthropicMiniMax:
		if strings.HasSuffix(b, "/anthropic") {
			return b + "/v1/messages" + subSuffix
		}
		if strings.HasSuffix(b, "/v1") {
			return strings.TrimSuffix(b, "/v1") + "/anthropic/v1/messages" + subSuffix
		}
		return b + "/anthropic/v1/messages" + subSuffix

	case AnthropicKimi:
		if strings.HasSuffix(b, "/coding") || strings.HasSuffix(b, "/anthropic") {
			return b + "/v1/messages" + subSuffix
		}
		if strings.HasSuffix(b, "/v1") {
			return b + "/messages" + subSuffix
		}
		return b + "/anthropic/v1/messages" + subSuffix

	default:
		norm, _ := llmwire.NormalizeEndpointURL(b, "anthropic-messages")
		if norm != "" {
			return norm + subSuffix
		}
		if strings.HasSuffix(b, "/v1") {
			return b + "/messages" + subSuffix
		}
		return b + "/v1/messages" + subSuffix
	}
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

func appendBetaToken(h http.Header, token string) {
	if token == "" {
		return
	}
	existing := strings.TrimSpace(h.Get("anthropic-beta"))
	if existing == "" {
		h.Set("anthropic-beta", token)
		return
	}
	for _, part := range strings.Split(existing, ",") {
		if strings.EqualFold(strings.TrimSpace(part), token) {
			return
		}
	}
	h.Set("anthropic-beta", existing+","+token)
}

func applyAnthropicHeaders(h http.Header, target *mgv1.DialectUpstreamTarget, apiKey string, vendor AnthropicVendorKind, extraBetas []string) {
	h.Set("anthropic-version", DefaultAnthropicVersion)
	for k, v := range target.GetExtraHeaders() {
		h.Set(k, v)
	}
	if !isThirdPartyAnthropicCompat(vendor) {
		for _, b := range extraBetas {
			appendBetaToken(h, b)
		}
	}
	key := strings.TrimSpace(apiKey)
	if key == "" {
		return
	}
	hdr := strings.TrimSpace(target.GetAuthHeader())
	if hdr != "" {
		prefix := target.GetAuthPrefix()
		if prefix == "" && strings.EqualFold(hdr, "Authorization") {
			prefix = "Bearer "
		}
		h.Set(hdr, prefix+key)
		return
	}
	h.Set("x-api-key", key)
	if isThirdPartyAnthropicCompat(vendor) {
		h.Set("Authorization", "Bearer "+key)
	}
}

// CountUpstreamTokens calls `POST .../v1/messages/count_tokens` and propagates real upstream/transport errors.
func (h *Handler) CountUpstreamTokens(
	ctx context.Context,
	req *connect.Request[mgv1.CountUpstreamTokensRequest],
) (*connect.Response[mgv1.CountUpstreamTokensResponse], error) {
	target := req.Msg.GetTarget()
	canon := req.Msg.GetRequest()
	if target == nil || canon == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("missing target or request"))
	}
	model := strings.TrimSpace(target.GetUpstreamModel())
	if model == "" {
		model = canon.GetModel()
	}
	vendor := detectAnthropicVendor(target, model)
	endpoint := resolveAnthropicEndpointURL(target.GetBaseUrl(), vendor, "/count_tokens")
	payload, betas, err := buildAnthropicPayload(canon, target, model, vendor, llmwire.LearnedQuirks{}, true)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	applyAnthropicHeaders(httpReq.Header, target, target.GetApiKey(), vendor, betas)
	resp, dErr := h.clientFor(target).Do(httpReq)
	if dErr != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("anthropic count_tokens request failed: %w", dErr))
	}
	raw, rErr := llmwire.ReadHTTPBodyBounded(resp, 1<<20)
	_ = resp.Body.Close()
	if rErr != nil {
		return nil, connect.NewError(connect.CodeUnavailable, rErr)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("anthropic count_tokens HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw))))
	}
	var parsed struct {
		InputTokens *uint64 `json:"input_tokens"`
	}
	if uErr := json.Unmarshal(raw, &parsed); uErr != nil || parsed.InputTokens == nil {
		return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("invalid anthropic count_tokens response: %s", strings.TrimSpace(string(raw))))
	}
	return connect.NewResponse(&mgv1.CountUpstreamTokensResponse{
		InputTokens:      *parsed.InputTokens,
		EstimatedLocally: false,
	}), nil
}

// CompactUpstreamContext triggers Anthropic server-side summarization (`compaction: {"type": "summarize"}`).
func (h *Handler) CompactUpstreamContext(
	ctx context.Context,
	req *connect.Request[mgv1.CompactUpstreamContextRequest],
) (*connect.Response[mgv1.CompactUpstreamContextResponse], error) {
	target := req.Msg.GetTarget()
	canon := req.Msg.GetRequest()
	if target == nil || canon == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing target or request"))
	}
	cp := proto.Clone(canon).(*mgv1.CanonicalGenerateRequest)
	cp.CompactionJson = `{"type":"summarize"}`
	model := strings.TrimSpace(target.GetUpstreamModel())
	if model == "" {
		model = cp.GetModel()
	}
	vendor := detectAnthropicVendor(target, model)
	endpoint := resolveAnthropicEndpointURL(target.GetBaseUrl(), vendor, "")

	payload, betas, err := buildAnthropicPayload(cp, target, model, vendor, llmwire.LearnedQuirks{}, false)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	var bodyMap map[string]any
	_ = json.Unmarshal(payload, &bodyMap)
	bodyMap["stream"] = false
	payload, _ = json.Marshal(bodyMap)

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	applyAnthropicHeaders(httpReq.Header, target, target.GetApiKey(), vendor, betas)

	resp, err := h.clientFor(target).Do(httpReq)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, err)
	}
	raw, _ := llmwire.ReadHTTPBodyBounded(resp, 16<<20)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("anthropic compact HTTP %d: %s", resp.StatusCode, string(raw)))
	}
	var msg struct {
		Content []json.RawMessage `json:"content"`
		Usage   struct {
			InputTokens  uint64 `json:"input_tokens"`
			OutputTokens uint64 `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &msg); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	var blocks []*mgv1.CanonicalContentBlock
	for _, rb := range msg.Content {
		if cb := decodeAnthropicInboundBlock(rb); cb != nil {
			blocks = append(blocks, cb)
		}
	}
	return connect.NewResponse(&mgv1.CompactUpstreamContextResponse{
		CompactedMessages: []*mgv1.CanonicalMessage{{
			Role:   mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
			Blocks: blocks,
		}},
		Usage: &mgv1.CanonicalUsage{
			InputTokens:  msg.Usage.InputTokens,
			OutputTokens: msg.Usage.OutputTokens,
		},
	}), nil
}

// ListDialectModels queries `GET .../v1/models` and fails fast on network/HTTP 401/403/4xx/5xx errors.
func (h *Handler) ListDialectModels(
	ctx context.Context,
	req *connect.Request[mgv1.ListDialectModelsRequest],
) (*connect.Response[mgv1.ListDialectModelsResponse], error) {
	target := req.Msg.GetTarget()
	if target == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing target"))
	}
	vendor := detectAnthropicVendor(target, "")
	b := strings.TrimRight(strings.TrimSpace(target.GetBaseUrl()), "/")
	if b == "" {
		b = "https://api.anthropic.com"
	}
	modelsURL, _ := llmwire.NormalizeEndpointURL(b, "models")
	if modelsURL == "" {
		modelsURL = b + "/v1/models"
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodGet, modelsURL, nil)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	applyAnthropicHeaders(httpReq.Header, target, target.GetApiKey(), vendor, nil)
	resp, err := h.clientFor(target).Do(httpReq)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("anthropic /models request failed: %w", err))
	}
	raw, rErr := llmwire.ReadHTTPBodyBounded(resp, 4<<20)
	_ = resp.Body.Close()
	if rErr != nil {
		return nil, connect.NewError(connect.CodeUnavailable, rErr)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("anthropic /models returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw))))
	}
	var list struct {
		Data []struct {
			ID           string          `json:"id"`
			DisplayName  string          `json:"display_name"`
			CreatedAt    string          `json:"created_at"`
			Capabilities json.RawMessage `json:"capabilities"`
		} `json:"data"`
	}
	if uErr := json.Unmarshal(raw, &list); uErr != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("invalid JSON from anthropic /models: %w", uErr))
	}
	out := make([]*mgv1.UpstreamModelDescriptor, 0, len(list.Data))
	for _, m := range list.Data {
		if m.ID != "" {
			dn := m.DisplayName
			if dn == "" {
				dn = m.ID
			}
			out = append(out, &mgv1.UpstreamModelDescriptor{
				Id:               m.ID,
				DisplayName:      dn,
				ReleaseDate:      m.CreatedAt,
				OwnedBy:          "anthropic",
				CapabilitiesJson: string(m.Capabilities),
			})
		}
	}
	return connect.NewResponse(&mgv1.ListDialectModelsResponse{
		Models:     out,
		Discovered: true,
	}), nil
}

// EvaluateUpstreamSystemOne evaluates a `SystemOneEvalPayload` on Claude via GA `output_config.format` (`json_schema`).
func (h *Handler) EvaluateUpstreamSystemOne(
	ctx context.Context,
	req *connect.Request[mgv1.EvaluateUpstreamSystemOneRequest],
) (*connect.Response[mgv1.EvaluateUpstreamSystemOneResponse], error) {
	target := req.Msg.GetTarget()
	payload := req.Msg.GetPayload()
	if target == nil || payload == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("missing target or payload"))
	}
	model := strings.TrimSpace(target.GetUpstreamModel())
	if model == "" {
		model = payload.GetModel()
	}
	canonReq, err := llmwire.BuildSystemOneAdapterRequest(model, payload)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	vendor := detectAnthropicVendor(target, model)
	endpoint := resolveAnthropicEndpointURL(target.GetBaseUrl(), vendor, "")
	rawBody, betas, err := buildAnthropicPayload(canonReq, target, model, vendor, llmwire.LearnedQuirks{}, false)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	var bodyMap map[string]any
	_ = json.Unmarshal(rawBody, &bodyMap)
	bodyMap["stream"] = false
	rawBody, _ = json.Marshal(bodyMap)

	httpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawBody))
	httpReq.Header.Set("Content-Type", "application/json")
	applyAnthropicHeaders(httpReq.Header, target, target.GetApiKey(), vendor, betas)
	resp, doErr := h.clientFor(target).Do(httpReq)
	if doErr != nil {
		return connect.NewResponse(&mgv1.EvaluateUpstreamSystemOneResponse{
			UpstreamError: &mgv1.DialectUpstreamError{Code: "transport_error", Message: doErr.Error(), Retryable: true},
		}), nil
	}
	rawResp, _ := llmwire.ReadHTTPBodyBounded(resp, 4<<20)
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return connect.NewResponse(&mgv1.EvaluateUpstreamSystemOneResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				HttpStatus:   uint32(resp.StatusCode),
				Code:         fmt.Sprintf("http_%d", resp.StatusCode),
				Message:      string(rawResp),
				Retryable:    llmwire.IsRetryableHTTPStatus(resp.StatusCode),
				RetryAfterMs: llmwire.ParseRetryAfterMs(resp.Header),
			},
		}), nil
	}
	var parsed struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Usage struct {
			InputTokens  uint64 `json:"input_tokens"`
			OutputTokens uint64 `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	var jsonOut strings.Builder
	for _, c := range parsed.Content {
		if c.Type == "text" {
			jsonOut.WriteString(c.Text)
		}
	}
	answers, pErr := llmwire.ParseSystemOneAdapterOutput(jsonOut.String(), payload)
	if pErr != nil {
		return nil, connect.NewError(connect.CodeInternal, pErr)
	}
	return connect.NewResponse(&mgv1.EvaluateUpstreamSystemOneResponse{
		Model:   model,
		Answers: answers,
		Usage:   &mgv1.CanonicalUsage{InputTokens: parsed.Usage.InputTokens, OutputTokens: parsed.Usage.OutputTokens},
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
