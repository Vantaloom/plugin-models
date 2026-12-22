package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

const emptyUpstreamResponseErrMsg = "upstream returned empty response (0 tokens/chunks decoded)"

func isSensitiveHeaderName(name string) bool {
	ln := strings.ToLower(strings.TrimSpace(name))
	return ln == "authorization" ||
		ln == "proxy-authorization" ||
		ln == "x-api-key" ||
		ln == "api-key" ||
		ln == "cookie" ||
		strings.Contains(ln, "secret") ||
		strings.Contains(ln, "token")
}

func buildSanitizedTestRequestPreview(
	dialectID string,
	endpoint string,
	modelID string,
	stream bool,
	apiKey string,
	prompt string,
	proxyID string,
	extraHdrs map[string]string,
	extraBody string,
) string {
	previewMap := map[string]any{
		"dialect":  dialectID,
		"endpoint": endpoint,
		"model":    modelID,
		"stream":   stream,
		"authKey":  maskAPIKey(apiKey),
		"prompt":   prompt,
	}
	if proxyID != "" {
		previewMap["proxyId"] = proxyID
	}
	if len(extraHdrs) > 0 {
		sanitizedHdrs := make(map[string]string, len(extraHdrs))
		for k, v := range extraHdrs {
			if isSensitiveHeaderName(k) {
				sanitizedHdrs[k] = maskAPIKey(v)
			} else {
				sanitizedHdrs[k] = v
			}
		}
		previewMap["extraHeaders"] = sanitizedHdrs
	}
	if extraBody != "" {
		var parsedExtra any
		if json.Unmarshal([]byte(extraBody), &parsedExtra) == nil {
			previewMap["extraBody"] = parsedExtra
		} else {
			previewMap["extraBodyRaw"] = extraBody
		}
	}
	previewBytes, _ := json.MarshalIndent(previewMap, "", "  ")
	return string(previewBytes)
}

func (h *Handler) TestChannelModel(
	ctx context.Context,
	req *connect.Request[mgv1.TestChannelModelRequest],
) (*connect.Response[mgv1.TestChannelModelResponse], error) {
	chID := strings.TrimSpace(req.Msg.GetChannelId())
	modelID := strings.TrimSpace(req.Msg.GetModelId())
	if idx := strings.Index(modelID, "::"); idx >= 0 && idx+2 < len(modelID) {
		if chID == "" {
			chID = modelID[:idx]
		}
		modelID = modelID[idx+2:]
	}
	prompt := strings.TrimSpace(req.Msg.GetPrompt())
	if prompt == "" {
		prompt = "Reply with OK and identify your model name in one short sentence."
	}
	useStream := req.Msg.GetStream()

	st, _ := h.store.Get()
	var targetCh persistedModelChannel
	foundCh := false
	for _, c := range st.Channels {
		if c.ChannelID == chID {
			targetCh = c
			foundCh = true
			break
		}
	}

	rawBaseURL := strings.TrimSpace(req.Msg.GetRawBaseUrlOverride())
	if rawBaseURL == "" && foundCh {
		rawBaseURL = strings.TrimSpace(targetCh.RawBaseURL)
	}
	effDialect := strings.TrimSpace(req.Msg.GetDialectOverride())
	var matchedModel *persistedChannelUsableModel
	if foundCh {
		for i := range targetCh.UsableModels {
			if targetCh.UsableModels[i].ModelID == modelID {
				matchedModel = &targetCh.UsableModels[i]
				break
			}
		}
	}
	if effDialect == "" && matchedModel != nil && strings.TrimSpace(matchedModel.DialectOverride) != "" {
		effDialect = strings.TrimSpace(matchedModel.DialectOverride)
	}
	if effDialect == "" && foundCh {
		effDialect = strings.TrimSpace(targetCh.DialectID)
	}
	if effDialect == "" {
		effDialect = "openai-v1"
	}

	proxyID := strings.TrimSpace(req.Msg.GetProxyIdOverride())
	if proxyID == "" && foundCh {
		proxyID = strings.TrimSpace(targetCh.ProxyID)
	}

	// Fail closed immediately on outbound proxy resolution failure before attempting any upstream call.
	proxyURL, pErr := h.resolveOutboundProxyURL(ctx, proxyID)
	if pErr != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, pErr)
	}

	apiKey := strings.TrimSpace(req.Msg.GetApiKeyOverride())
	if apiKey == "" && foundCh && targetCh.CredentialID != "" {
		var secErr error
		apiKey, secErr = h.resolveSecret(ctx, targetCh.CredentialID)
		if secErr != nil {
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("decrypt channel API key: %w", secErr))
		}
	}

	resolvedEndpoint, _ := llmwire.NormalizeEndpointURL(rawBaseURL, effDialect)

	var extraHdrs map[string]string
	extraBody := ""
	var enableWebSearch, enableImageGen, useWS bool
	var vendorHint string
	var maxOut uint32 = 512
	if matchedModel != nil {
		if rawH := strings.TrimSpace(matchedModel.ExtraHeadersJSON); rawH != "" {
			_ = json.Unmarshal([]byte(rawH), &extraHdrs)
		}
		extraBody = strings.TrimSpace(matchedModel.ExtraBodyJSON)
		enableWebSearch = matchedModel.EnableNativeWebSearch
		enableImageGen = matchedModel.EnableNativeImageGen
		useWS = matchedModel.UseWebSocketTransport
		vendorHint = strings.TrimSpace(matchedModel.Vendor)
		if matchedModel.MaxOutputTokens > 0 && matchedModel.MaxOutputTokens < maxOut {
			maxOut = matchedModel.MaxOutputTokens
		}
	}

	reqPreviewJSON := buildSanitizedTestRequestPreview(
		effDialect,
		resolvedEndpoint,
		modelID,
		useStream,
		apiKey,
		prompt,
		proxyID,
		extraHdrs,
		extraBody,
	)

	if modelID == "" {
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  false,
			StreamUsed:          useStream,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			ErrorCode:           "missing_model_id",
			ErrorSummary:        "模型 ID 不能为空",
			ErrorDetail:         "请先指定要测试的模型 ID。",
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}
	if rawBaseURL == "" {
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  false,
			StreamUsed:          useStream,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			UpstreamModel:       modelID,
			ErrorCode:           "missing_base_url",
			ErrorSummary:        "缺少渠道 Base URL",
			ErrorDetail:         "请先在所属模型渠道填写有效的 Base URL 后再发起测试。",
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}

	transportMode := mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_UNSPECIFIED
	if effDialect == "openai-responses" && useWS {
		transportMode = mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET
	}

	upTarget := &mgv1.DialectUpstreamTarget{
		DialectId:             effDialect,
		BaseUrl:               rawBaseURL,
		UpstreamModel:         modelID,
		ApiKey:                apiKey,
		ExtraHeaders:          extraHdrs,
		TransportMode:         transportMode,
		VendorHint:            vendorHint,
		RouteId:               "test:" + chID + ":" + modelID,
		OutboundProxyUrl:      proxyURL,
		EnableNativeWebSearch: enableWebSearch,
		EnableNativeImageGen:  enableImageGen,
		DisableStreaming:      !useStream,
	}

	dCli := h.dialectClient(effDialect)
	if dCli == nil {
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  false,
			StreamUsed:          useStream,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			UpstreamModel:       modelID,
			ErrorCode:           "dialect_unavailable",
			ErrorSummary:        fmt.Sprintf("协议方言插件 %s 未就绪", effDialect),
			ErrorDetail:         fmt.Sprintf("未能连接到协议方言服务 llm.dialect.%s，请检查定制与扩展中对应协议插件是否已启用。", effDialect),
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}

	tCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	start := time.Now()

	if effDialect == "typesafe-systemone" {
		instrJSON, _ := json.Marshal(prompt)
		var decision decisionOptions
		if matchedModel != nil {
			decision = matchedModel.Decision
		}
		evalRes, evalErr := dCli.EvaluateUpstreamSystemOne(tCtx, connect.NewRequest(&mgv1.EvaluateUpstreamSystemOneRequest{
			Target: upTarget,
			Payload: decision.apply(&mgv1.SystemOneEvalPayload{
				Model: modelID,
				Questions: map[string]*mgv1.SystemOneQuestion{
					"probe": {
						Type:             mgv1.SystemOneQuestionType_SYSTEM_ONE_QUESTION_TYPE_NOUL,
						InstructionsJson: string(instrJSON),
					},
				},
			}),
		}))
		totalMs := uint32(max(1, time.Since(start).Milliseconds()))
		if evalErr != nil {
			return connect.NewResponse(&mgv1.TestChannelModelResponse{
				Ok:                  false,
				StreamUsed:          false,
				ResolvedDialectId:   effDialect,
				ResolvedEndpointUrl: resolvedEndpoint,
				UpstreamModel:       modelID,
				TotalMs:             totalMs,
				ErrorCode:           "rpc_error",
				ErrorSummary:        evalErr.Error(),
				ErrorDetail:         formatTestDiagnosticDetail(effDialect, resolvedEndpoint, modelID, false, 0, "rpc_error", totalMs, evalErr.Error()),
				RequestPreviewJson:  reqPreviewJSON,
			}), nil
		}
		if upErr := evalRes.Msg.GetUpstreamError(); upErr != nil {
			summary := summarizeUpstreamTestError(upErr.GetHttpStatus(), upErr.GetCode(), upErr.GetMessage())
			return connect.NewResponse(&mgv1.TestChannelModelResponse{
				Ok:                  false,
				StreamUsed:          false,
				ResolvedDialectId:   effDialect,
				ResolvedEndpointUrl: resolvedEndpoint,
				UpstreamModel:       modelID,
				HttpStatus:          upErr.GetHttpStatus(),
				TotalMs:             totalMs,
				ErrorCode:           upErr.GetCode(),
				ErrorSummary:        summary,
				ErrorDetail:         formatTestDiagnosticDetail(effDialect, resolvedEndpoint, modelID, false, upErr.GetHttpStatus(), upErr.GetCode(), totalMs, upErr.GetMessage()),
				RawUpstreamBody:     upErr.GetMessage(),
				RequestPreviewJson:  reqPreviewJSON,
			}), nil
		}
		if evalRes.Msg.GetAnswers()["probe"] == nil {
			return connect.NewResponse(&mgv1.TestChannelModelResponse{
				Ok:                  false,
				StreamUsed:          false,
				ResolvedDialectId:   effDialect,
				ResolvedEndpointUrl: resolvedEndpoint,
				UpstreamModel:       defaultModelName(evalRes.Msg.GetModel(), modelID),
				HttpStatus:          200,
				TotalMs:             totalMs,
				ErrorCode:           "empty_response",
				ErrorSummary:        emptyUpstreamResponseErrMsg,
				ErrorDetail:         formatTestDiagnosticDetail(effDialect, resolvedEndpoint, modelID, false, 200, "empty_response", totalMs, emptyUpstreamResponseErrMsg),
				RequestPreviewJson:  reqPreviewJSON,
			}), nil
		}
		outJSON, _ := json.MarshalIndent(evalRes.Msg.GetAnswers(), "", "  ")
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  true,
			StreamUsed:          false,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			UpstreamModel:       defaultModelName(evalRes.Msg.GetModel(), modelID),
			HttpStatus:          200,
			TtftMs:              totalMs,
			TotalMs:             totalMs,
			ChunkCount:          1,
			OutputText:          string(outJSON),
			Usage:               evalRes.Msg.GetUsage(),
			StopReason:          "end_turn",
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}

	canonReq := &mgv1.CanonicalGenerateRequest{
		Model:           modelID,
		MaxOutputTokens: maxOut,
		ExtraBodyJson:   extraBody,
		Messages: []*mgv1.CanonicalMessage{
			{
				Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: []*mgv1.CanonicalContentBlock{
					{
						Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
						Text: prompt,
					},
				},
			},
		},
	}

	upStream, callErr := dCli.StreamUpstream(tCtx, connect.NewRequest(&mgv1.StreamUpstreamRequest{
		Target:  upTarget,
		Request: canonReq,
	}))
	if callErr != nil {
		totalMs := uint32(max(1, time.Since(start).Milliseconds()))
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  false,
			StreamUsed:          useStream,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			UpstreamModel:       modelID,
			TotalMs:             totalMs,
			ErrorCode:           "rpc_error",
			ErrorSummary:        callErr.Error(),
			ErrorDetail:         formatTestDiagnosticDetail(effDialect, resolvedEndpoint, modelID, useStream, 0, "rpc_error", totalMs, callErr.Error()),
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}
	defer upStream.Close()

	var outBuf, thinkBuf strings.Builder
	var toolSummary []string
	var toolCallCount int
	var usage *mgv1.CanonicalUsage
	var ttftMs uint32
	var chunkCount uint32
	stopReason := ""
	reportedModel := modelID
	var capturedUpErr *mgv1.DialectUpstreamError

	for upStream.Receive() {
		msg := upStream.Msg()
		if upErr := msg.GetUpstreamError(); upErr != nil {
			capturedUpErr = upErr
			break
		}
		ch := msg.GetChunk()
		if ch == nil {
			continue
		}
		if isSubstantiveDelta(ch.GetKind()) {
			chunkCount++
			if ttftMs == 0 {
				ttftMs = uint32(max(1, (time.Since(start).Microseconds()+500)/1000))
			}
		}
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
			if strings.TrimSpace(ch.GetModel()) != "" {
				reportedModel = strings.TrimSpace(ch.GetModel())
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
			if ch.GetThinkingDelta() != "" {
				thinkBuf.WriteString(ch.GetThinkingDelta())
			} else if ch.GetSummaryTextDelta() != "" {
				thinkBuf.WriteString(ch.GetSummaryTextDelta())
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			outBuf.WriteString(ch.GetTextDelta())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
			outBuf.WriteString(ch.GetRefusalDelta())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			toolCallCount++
			name := firstNonEmptyStr(ch.GetToolName(), ch.GetToolCallId(), "tool")
			toolSummary = append(toolSummary, fmt.Sprintf("[tool_call: %s]", name))
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			if toolCallCount == 0 && strings.TrimSpace(ch.GetArgumentsJsonDelta()) != "" {
				toolCallCount = 1
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
			if ch.GetUsage() != nil {
				usage = ch.GetUsage()
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			stopReason = formatStopReasonLabel(ch.GetStopReason())
		}
	}

	streamErr := upStream.Err()
	totalMs := uint32(max(1, (time.Since(start).Microseconds()+500)/1000))
	if ttftMs == 0 && chunkCount > 0 {
		ttftMs = totalMs
	}
	visibleText := outBuf.String()
	thinkingText := thinkBuf.String()
	finalOut := visibleText
	if finalOut == "" && len(toolSummary) > 0 {
		finalOut = strings.Join(toolSummary, " ")
	}

	if capturedUpErr != nil {
		httpCode := capturedUpErr.GetHttpStatus()
		if httpCode == 0 && chunkCount > 0 {
			httpCode = 200
		}
		summary := summarizeUpstreamTestError(httpCode, capturedUpErr.GetCode(), capturedUpErr.GetMessage())
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  false,
			StreamUsed:          useStream,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			UpstreamModel:       reportedModel,
			HttpStatus:          httpCode,
			TtftMs:              ttftMs,
			TotalMs:             totalMs,
			ChunkCount:          chunkCount,
			OutputText:          finalOut,
			ThinkingText:        thinkingText,
			Usage:               usage,
			StopReason:          stopReason,
			ErrorCode:           capturedUpErr.GetCode(),
			ErrorSummary:        summary,
			ErrorDetail:         formatTestDiagnosticDetail(effDialect, resolvedEndpoint, reportedModel, useStream, httpCode, capturedUpErr.GetCode(), totalMs, capturedUpErr.GetMessage()),
			RawUpstreamBody:     capturedUpErr.GetMessage(),
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}

	if streamErr != nil {
		code := "stream_error"
		if errors.Is(tCtx.Err(), context.DeadlineExceeded) {
			code = "timeout"
		}
		summary := summarizeUpstreamTestError(0, code, streamErr.Error())
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  false,
			StreamUsed:          useStream,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			UpstreamModel:       reportedModel,
			TtftMs:              ttftMs,
			TotalMs:             totalMs,
			ChunkCount:          chunkCount,
			OutputText:          finalOut,
			ThinkingText:        thinkingText,
			Usage:               usage,
			StopReason:          stopReason,
			ErrorCode:           code,
			ErrorSummary:        summary,
			ErrorDetail:         formatTestDiagnosticDetail(effDialect, resolvedEndpoint, reportedModel, useStream, 0, code, totalMs, streamErr.Error()),
			RawUpstreamBody:     streamErr.Error(),
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}

	// Empty-stream detection: HTTP 200 / err == nil with 0 visible output text, 0 thinking text, and 0 tool calls
	// indicates an empty or dialect-mismatched response and MUST fail rather than falsely reporting `Ok: true`!
	if strings.TrimSpace(visibleText) == "" && strings.TrimSpace(thinkingText) == "" && toolCallCount == 0 {
		return connect.NewResponse(&mgv1.TestChannelModelResponse{
			Ok:                  false,
			StreamUsed:          useStream,
			ResolvedDialectId:   effDialect,
			ResolvedEndpointUrl: resolvedEndpoint,
			UpstreamModel:       reportedModel,
			HttpStatus:          200,
			TtftMs:              ttftMs,
			TotalMs:             totalMs,
			ChunkCount:          chunkCount,
			Usage:               usage,
			StopReason:          stopReason,
			ErrorCode:           "empty_response",
			ErrorSummary:        emptyUpstreamResponseErrMsg,
			ErrorDetail:         formatTestDiagnosticDetail(effDialect, resolvedEndpoint, reportedModel, useStream, 200, "empty_response", totalMs, emptyUpstreamResponseErrMsg),
			RequestPreviewJson:  reqPreviewJSON,
		}), nil
	}

	if stopReason == "" {
		stopReason = "end_turn"
	}
	return connect.NewResponse(&mgv1.TestChannelModelResponse{
		Ok:                  true,
		StreamUsed:          useStream,
		ResolvedDialectId:   effDialect,
		ResolvedEndpointUrl: resolvedEndpoint,
		UpstreamModel:       reportedModel,
		HttpStatus:          200,
		TtftMs:              ttftMs,
		TotalMs:             totalMs,
		ChunkCount:          chunkCount,
		OutputText:          finalOut,
		ThinkingText:        thinkingText,
		Usage:               usage,
		StopReason:          stopReason,
		RequestPreviewJson:  reqPreviewJSON,
	}), nil
}

func formatStopReasonLabel(sr mgv1.CanonicalStopReason) string {
	switch sr {
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN:
		return "end_turn"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS:
		return "max_tokens"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_STOP_SEQUENCE:
		return "stop_sequence"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE:
		return "tool_use"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_CONTENT_FILTER:
		return "content_filter"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_PAUSE_TURN:
		return "pause_turn"
	default:
		return "end_turn"
	}
}

func summarizeUpstreamTestError(httpStatus uint32, code string, rawMsg string) string {
	msg := strings.TrimSpace(rawMsg)
	if strings.HasPrefix(msg, "{") {
		var parsed struct {
			Message string `json:"message"`
			Detail  string `json:"detail"`
			Error   any    `json:"error"`
		}
		if json.Unmarshal([]byte(msg), &parsed) == nil {
			switch e := parsed.Error.(type) {
			case string:
				if strings.TrimSpace(e) != "" {
					msg = strings.TrimSpace(e)
				}
			case map[string]any:
				if m, ok := e["message"].(string); ok && strings.TrimSpace(m) != "" {
					msg = strings.TrimSpace(m)
				}
			}
			if msg == strings.TrimSpace(rawMsg) {
				if strings.TrimSpace(parsed.Message) != "" {
					msg = strings.TrimSpace(parsed.Message)
				} else if strings.TrimSpace(parsed.Detail) != "" {
					msg = strings.TrimSpace(parsed.Detail)
				}
			}
		}
	}
	if len(msg) > 220 {
		msg = msg[:220] + "…"
	}
	switch code {
	case "stream_truncated", "stream_interrupted", "unexpected_eof":
		if msg != "" {
			return fmt.Sprintf("流式响应中途断开 (%s)：%s", code, msg)
		}
		return fmt.Sprintf("流式响应未完整结束即断开 (%s)", code)
	case "timeout":
		return "上游响应超时 (45s)"
	case "transport_error":
		return "网络连接或 TLS/代理握手失败：" + msg
	}
	if httpStatus > 0 {
		statusText := http.StatusText(int(httpStatus))
		if msg != "" {
			return fmt.Sprintf("HTTP %d %s — %s", httpStatus, statusText, msg)
		}
		return fmt.Sprintf("HTTP %d %s", httpStatus, statusText)
	}
	if code != "" && msg != "" {
		return fmt.Sprintf("%s — %s", code, msg)
	}
	if msg != "" {
		return msg
	}
	return "请求失败"
}

func formatTestDiagnosticDetail(
	dialectID string,
	endpoint string,
	model string,
	stream bool,
	httpStatus uint32,
	code string,
	elapsedMs uint32,
	rawBody string,
) string {
	mode := "非流式 (JSON / stream=false)"
	if stream {
		mode = "流式 (SSE / stream=true)"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "协议方言: %s\n", dialectID)
	fmt.Fprintf(&b, "目标端点: %s\n", endpoint)
	fmt.Fprintf(&b, "请求模型: %s\n", model)
	fmt.Fprintf(&b, "传输模式: %s\n", mode)
	if httpStatus > 0 {
		fmt.Fprintf(&b, "HTTP 状态: %d %s\n", httpStatus, http.StatusText(int(httpStatus)))
	}
	if code != "" {
		fmt.Fprintf(&b, "错误代码: %s\n", code)
	}
	fmt.Fprintf(&b, "耗时: %d ms\n", elapsedMs)
	if strings.TrimSpace(rawBody) != "" {
		fmt.Fprintf(&b, "\n--- 上游原始响应 / 底层异常 ---\n%s", strings.TrimSpace(rawBody))
	}
	return b.String()
}
