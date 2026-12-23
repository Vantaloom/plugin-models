package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"github.com/gorilla/websocket"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/llmwire"
	"vantaloom.dev/sdk/go/plugin"
)

type inboundStreamEncoder struct {
	ctx            context.Context
	client         model_gatewayv1connect.LlmDialectServiceClient
	dialectID      string
	requestedModel string
	bidi           *connect.BidiStreamForClient[mgv1.PipeInboundStreamRequest, mgv1.PipeInboundStreamResponse]
	useUnary       bool
	unaryState     []byte
}

func openInboundStreamEncoder(
	ctx context.Context,
	client model_gatewayv1connect.LlmDialectServiceClient,
	dialectID string,
	requestedModel string,
	allowBidi bool,
) *inboundStreamEncoder {
	if !allowBidi {
		return &inboundStreamEncoder{
			ctx:            ctx,
			client:         client,
			dialectID:      dialectID,
			requestedModel: requestedModel,
			useUnary:       true,
		}
	}
	return &inboundStreamEncoder{
		ctx:            ctx,
		client:         client,
		dialectID:      dialectID,
		requestedModel: requestedModel,
		bidi:           client.PipeInboundStream(ctx),
	}
}

func (e *inboundStreamEncoder) EncodeChunk(ch *mgv1.CanonicalStreamChunk) (payload []byte, contentType string, err error) {
	if !e.useUnary && e.bidi != nil {
		sErr := e.bidi.Send(&mgv1.PipeInboundStreamRequest{
			DialectId:      e.dialectID,
			Stream:         true,
			RequestedModel: e.requestedModel,
			Chunks:         []*mgv1.CanonicalStreamChunk{ch},
		})
		if sErr == nil {
			res, rErr := e.bidi.Receive()
			if rErr == nil {
				return res.GetPayload(), res.GetContentType(), nil
			}
		}
		// Transparent fallback for half-duplex HTTP/1.1 test servers or unary-only dialects
		_ = e.bidi.CloseRequest()
		_ = e.bidi.CloseResponse()
		e.bidi = nil
		e.useUnary = true
	}

	encRes, uErr := e.client.EncodeInboundStream(e.ctx, connect.NewRequest(&mgv1.EncodeInboundStreamRequest{
		DialectId:      e.dialectID,
		Stream:         true,
		RequestedModel: e.requestedModel,
		Chunks:         []*mgv1.CanonicalStreamChunk{ch},
		EncoderState:   e.unaryState,
	}))
	if uErr != nil {
		return nil, "", uErr
	}
	e.unaryState = encRes.Msg.GetNextEncoderState()
	return encRes.Msg.GetPayload(), encRes.Msg.GetContentType(), nil
}

func (e *inboundStreamEncoder) Close() {
	if e.bidi != nil {
		_ = e.bidi.CloseRequest()
		_ = e.bidi.CloseResponse()
		e.bidi = nil
	}
}

const maxInboundProxyBodyBytes = 64 << 20 // 64 MiB max inbound prompt body (supports 1M context + multi-image)

var inboundWSUpgrader = websocket.Upgrader{
	ReadBufferSize:  64 << 10,
	WriteBufferSize: 64 << 10,
	CheckOrigin: func(r *http.Request) bool {
		return strings.TrimSpace(r.Header.Get("Origin")) == "" &&
			!strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site")
	},
}

func (h *Handler) matchInboundDialect(httpPath string) (string, bool) {
	h.inboundCacheMu.RLock()
	bestDialect := ""
	bestLen := -1
	for prefix, dialectID := range h.inboundPathMap {
		if strings.HasPrefix(httpPath, prefix) && len(prefix) > bestLen {
			bestDialect = dialectID
			bestLen = len(prefix)
		}
	}
	h.inboundCacheMu.RUnlock()
	if bestLen < 0 {
		return "", false
	}
	return h.resolveInboundAlias(bestDialect), true
}

func (h *Handler) resolveInboundAlias(dialectID string) string {
	h.directMu.RLock()
	defer h.directMu.RUnlock()
	if len(h.directDialects) == 0 {
		return dialectID
	}
	if _, ok := h.directDialects[dialectID]; ok {
		return dialectID
	}
	switch dialectID {
	case "anthropic-v1":
		if _, ok := h.directDialects["anthropic-messages"]; ok {
			return "anthropic-messages"
		}
	case "openai-v1":
		if _, ok := h.directDialects["openai-chat"]; ok {
			return "openai-chat"
		}
	}
	return dialectID
}

func headersToLowerMap(hdr http.Header) map[string]string {
	out := make(map[string]string, len(hdr))
	for k, vals := range hdr {
		if len(vals) > 0 {
			out[strings.ToLower(k)] = vals[0]
		}
	}
	return out
}

func (h *Handler) ensureInboundDialect(ctx context.Context, httpPath string) (string, bool) {
	inboundDialect, ok := h.matchInboundDialect(httpPath)
	if !ok {
		_, _ = h.ListDialects(ctx, connect.NewRequest(&mgv1.ListDialectsRequest{}))
		inboundDialect, ok = h.matchInboundDialect(httpPath)
	}
	return inboundDialect, ok
}

// ServeLLMProxyHTTP handles `/v3/llm-proxy/*`:
//   - `POST /v3/llm-proxy/v1/messages` (+ `/count_tokens`)
//   - `POST /v3/llm-proxy/v1/chat/completions`
//   - `POST` & `WS Upgrade` `/v3/llm-proxy/v1/responses` (+ `/input_tokens` & `/compact`)
//   - `POST /v3/llm-proxy/v1/systemone` (`application/json` & `multipart/form-data` + `zstd`)
//   - `GET  /v3/llm-proxy/v1/models` (+ `?format=antigravity`)
func (h *Handler) ServeLLMProxyHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.Header.Get("Origin")) != "" ||
		strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		http.Error(w, "browser cross-origin access to /v3/llm-proxy is forbidden", http.StatusForbidden)
		return
	}
	subPath := strings.TrimPrefix(r.URL.Path, "/v3/llm-proxy")
	if !strings.HasPrefix(subPath, "/") {
		subPath = "/" + subPath
	}

	// 1. `GET /v1/models` or `GET /models`
	if r.Method == http.MethodGet && (subPath == "/v1/models" || subPath == "/models") {
		h.serveModelsHTTP(w, r)
		return
	}

	inboundDialect, ok := h.ensureInboundDialect(r.Context(), subPath)
	if !ok {
		http.Error(w, "没有启用能处理 "+subPath+" 的协议插件 / "+dialectOffPhrase+" the protocol of "+subPath, http.StatusNotFound)
		return
	}

	// 2. WebSocket Upgrade on `/v1/responses` or `/responses`
	if websocket.IsWebSocketUpgrade(r) && (subPath == "/v1/responses" || subPath == "/responses") {
		h.serveResponsesWebSocketProxy(w, r)
		return
	}

	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundProxyBodyBytes))
	if err != nil {
		http.Error(w, "failed reading request body", http.StatusBadRequest)
		return
	}
	hdrMap := headersToLowerMap(r.Header)
	explicitRoute := strings.TrimSpace(r.Header.Get("X-Vantaloom-Route-Id"))

	// 3. TypeSafe SystemOne (`POST /v1/systemone` or `/systemone`)
	if subPath == "/v1/systemone" || subPath == "/systemone" {
		h.serveSystemOneHTTP(w, r, hdrMap, rawBody, explicitRoute)
		return
	}

	// 4. Token counting (`POST /v1/messages/count_tokens` or `/v1/responses/input_tokens`)
	if strings.HasSuffix(subPath, "/messages/count_tokens") || strings.HasSuffix(subPath, "/responses/input_tokens") {
		h.serveCountTokensHTTP(w, r, subPath, hdrMap, rawBody, explicitRoute)
		return
	}

	// 5. Context compaction (`POST /v1/responses/compact`)
	if strings.HasSuffix(subPath, "/responses/compact") {
		h.serveCompactHTTP(w, r, subPath, hdrMap, rawBody, explicitRoute)
		return
	}

	// 6. Standard `N × N` Cross-Protocol Generative Proxy (SSE Stream or Non-Streaming JSON)
	inClient := h.dialectClient(inboundDialect)
	decoded, err := inClient.DecodeInboundRequest(r.Context(), connect.NewRequest(&mgv1.DecodeInboundRequestRequest{
		DialectId:  inboundDialect,
		HttpMethod: r.Method,
		HttpPath:   subPath,
		HttpQuery:  r.URL.RawQuery,
		Headers:    hdrMap,
		RawBody:    rawBody,
	}))
	if err != nil {
		status, class, msg := decodeFailure(inboundDialect, err)
		writeProxyError(w, inboundDialect, status, class, msg)
		return
	}

	canonReq := decoded.Msg.GetRequest()
	isStream := decoded.Msg.GetStream()
	ctx := withInboundInfo(r.Context(), inboundDialect, len(rawBody))

	if !isStream {
		var allChunks []*mgv1.CanonicalStreamChunk
		var execMeta generateExecutionMeta
		execMeta, gErr := h.runAgentRequest(ctx, explicitRoute, canonReq, hdrMap, func(ch *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error {
			execMeta = meta
			allChunks = append(allChunks, ch)
			return nil
		})
		if gErr != nil {
			st, class, msg := proxyFailure(gErr)
			writeProxyError(w, inboundDialect, st, class, msg)
			return
		}
		encRes, eErr := inClient.EncodeInboundStream(r.Context(), connect.NewRequest(&mgv1.EncodeInboundStreamRequest{
			DialectId:      inboundDialect,
			Stream:         false,
			RequestedModel: canonReq.GetModel(),
			Chunks:         allChunks,
		}))
		if eErr != nil {
			writeProxyError(w, inboundDialect, http.StatusInternalServerError, llmwire.FailureServer, connectErrorMessage(eErr))
			return
		}
		ct := encRes.Msg.GetContentType()
		if ct == "" {
			ct = "application/json"
		}
		w.Header().Set("Content-Type", ct)
		w.Header().Set("X-Vantaloom-Resolved-Route", execMeta.routeID)
		w.Header().Set("X-Vantaloom-Resolved-Target", execMeta.targetID)
		w.Header().Set("X-Vantaloom-Resolved-Dialect", execMeta.dialectID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(encRes.Msg.GetPayload())
		return
	}

	flusher, _ := w.(http.Flusher)
	wroteHeaders := false
	responseID := ""
	pipe := openInboundStreamEncoder(r.Context(), inClient, inboundDialect, canonReq.GetModel(), h.canBidiStreamDialect(inboundDialect))
	defer pipe.Close()

	_, gErr := h.runAgentRequest(ctx, explicitRoute, canonReq, hdrMap, func(ch *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error {
		if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START && responseID == "" {
			responseID = firstNonEmptyStr(ch.GetResponseId(), ch.GetMessageId())
		}
		payload, ct, eErr := pipe.EncodeChunk(ch)
		if eErr != nil {
			return eErr
		}
		if !wroteHeaders {
			wroteHeaders = true
			if ct == "" {
				ct = "text/event-stream; charset=utf-8"
			}
			w.Header().Set("Content-Type", ct)
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Vantaloom-Resolved-Route", meta.routeID)
			w.Header().Set("X-Vantaloom-Resolved-Target", meta.targetID)
			w.Header().Set("X-Vantaloom-Resolved-Dialect", meta.dialectID)
			w.WriteHeader(http.StatusOK)
		}
		if len(payload) > 0 {
			if _, wErr := w.Write(payload); wErr != nil {
				return wErr
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		return nil
	})
	if gErr != nil {
		st, class, msg := proxyFailure(gErr)
		if !wroteHeaders {
			writeProxyError(w, inboundDialect, st, class, msg)
		} else if r.Context().Err() == nil {
			writeInboundSSEErrorFrame(w, flusher, inboundDialect, class, msg, responseID)
		}
		return
	}
}

// writeInboundSSEErrorFrame reports a failure after the stream started, in the client's protocol: Anthropic `error`
// event, Responses `response.failed` (with id and status, `error.code` by class so Codex tells fatal / compact / retry
// apart), Chat `{"error":…}` data frame. Chat has no event for it, and a client that passes over the frame takes half an
// answer for a whole one: when trying again may help, the connection breaks behind it as the upstream's did.
func writeInboundSSEErrorFrame(w http.ResponseWriter, flusher http.Flusher, inboundDialect string, class llmwire.FailureClass, msg, responseID string) {
	if strings.TrimSpace(msg) == "" {
		msg = "上游流在完成前中断 / upstream stream interrupted before completion"
	}
	info := class.Info()
	var frame []byte
	switch {
	case isAnthropicInbound(inboundDialect):
		if class == llmwire.FailureContextOverflow {
			msg = anthropicContextOverflowMessage(msg)
		}
		payload, _ := json.Marshal(map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    info.AnthropicType,
				"message": msg,
			},
		})
		frame = append([]byte("event: error\ndata: "), payload...)
		frame = append(frame, '\n', '\n')
	case inboundDialect == "openai-responses":
		payload, _ := json.Marshal(map[string]any{
			"type": "response.failed",
			"response": map[string]any{
				"id":     firstNonEmptyStr(responseID, "resp_vantaloom"),
				"object": "response",
				"status": "failed",
				"error": map[string]any{
					"code":    info.OpenAICode,
					"message": msg,
				},
			},
		})
		frame = append([]byte("event: response.failed\ndata: "), payload...)
		frame = append(frame, '\n', '\n')
	default:
		payload, _ := json.Marshal(map[string]any{
			"error": map[string]any{
				"code":    info.OpenAICode,
				"type":    info.OpenAIType,
				"message": msg,
			},
		})
		frame = append([]byte("data: "), payload...)
		frame = append(frame, '\n', '\n')
	}
	_, _ = w.Write(frame)
	if flusher != nil {
		flusher.Flush()
	}
	if info.Retryable && !isAnthropicInbound(inboundDialect) && inboundDialect != "openai-responses" {
		panic(http.ErrAbortHandler)
	}
}

func (h *Handler) serveSystemOneHTTP(
	w http.ResponseWriter,
	r *http.Request,
	hdrMap map[string]string,
	rawBody []byte,
	explicitRoute string,
) {
	payload, err := llmwire.ParseInboundSystemOneHTTP(
		r.Header.Get("Content-Type"),
		r.Header.Get("Content-Encoding"),
		hdrMap,
		rawBody,
	)
	if err != nil {
		writeProxyError(w, "systemone", http.StatusBadRequest, llmwire.FailureInvalidRequest, "invalid SystemOne request: "+err.Error())
		return
	}

	evalRes, err := h.EvaluateSystemOne(r.Context(), connect.NewRequest(&mgv1.EvaluateSystemOneRequest{
		RouteId: explicitRoute,
		Payload: payload,
	}))
	if err != nil {
		st, class, msg := proxyFailure(err)
		writeProxyError(w, "systemone", st, class, msg)
		return
	}

	wireJSON, err := llmwire.EncodeSystemOneHTTPResponse(evalRes.Msg)
	if err != nil {
		writeProxyError(w, "systemone", http.StatusInternalServerError, llmwire.FailureServer, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Vantaloom-Resolved-Route", evalRes.Msg.GetResolvedRouteId())
	w.Header().Set("X-Vantaloom-Resolved-Target", evalRes.Msg.GetResolvedTargetId())
	w.Header().Set("X-Vantaloom-Resolved-Dialect", evalRes.Msg.GetResolvedDialectId())
	w.Header().Set("X-Vantaloom-Used-Llm-Adapter", strconv.FormatBool(evalRes.Msg.GetUsedLlmAdapter()))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(wireJSON)
}

func (h *Handler) serveCountTokensHTTP(
	w http.ResponseWriter,
	r *http.Request,
	subPath string,
	hdrMap map[string]string,
	rawBody []byte,
	explicitRoute string,
) {
	dialectID := "anthropic-v1"
	if strings.Contains(subPath, "/responses/") {
		dialectID = "openai-responses"
	}
	dialectID = h.resolveInboundAlias(dialectID)

	decoded, err := h.dialectClient(dialectID).DecodeInboundRequest(r.Context(), connect.NewRequest(&mgv1.DecodeInboundRequestRequest{
		DialectId:  dialectID,
		HttpMethod: r.Method,
		HttpPath:   subPath,
		Headers:    hdrMap,
		RawBody:    rawBody,
	}))
	if err != nil {
		status, class, msg := decodeFailure(dialectID, err)
		writeProxyError(w, dialectID, status, class, msg)
		return
	}

	ctRes, err := h.CountTokens(r.Context(), connect.NewRequest(&mgv1.CountTokensRequest{
		RouteId: explicitRoute,
		Request: decoded.Msg.GetRequest(),
	}))
	if err != nil {
		st, class, msg := proxyFailure(err)
		writeProxyError(w, dialectID, st, class, msg)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object":       "response.input_tokens",
		"input_tokens": ctRes.Msg.GetInputTokens(),
	})
}

func (h *Handler) serveCompactHTTP(
	w http.ResponseWriter,
	r *http.Request,
	subPath string,
	hdrMap map[string]string,
	rawBody []byte,
	explicitRoute string,
) {
	dialectID := h.resolveInboundAlias("openai-responses")
	decoded, err := h.dialectClient(dialectID).DecodeInboundRequest(r.Context(), connect.NewRequest(&mgv1.DecodeInboundRequestRequest{
		DialectId:  dialectID,
		HttpMethod: r.Method,
		HttpPath:   subPath,
		Headers:    hdrMap,
		RawBody:    rawBody,
	}))
	if err != nil {
		status, class, msg := decodeFailure(dialectID, err)
		writeProxyError(w, dialectID, status, class, msg)
		return
	}

	cmpRes, err := h.CompactContext(r.Context(), connect.NewRequest(&mgv1.CompactContextRequest{
		RouteId: explicitRoute,
		Request: decoded.Msg.GetRequest(),
	}))
	if err != nil {
		st, class, msg := proxyFailure(err)
		writeProxyError(w, dialectID, st, class, msg)
		return
	}

	outItems := make([]map[string]any, 0)
	for _, m := range cmpRes.Msg.GetCompactedMessages() {
		role := "user"
		partType := "input_text"
		if m.GetRole() == mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT {
			role = "assistant"
			partType = "output_text"
		}
		for _, b := range m.GetBlocks() {
			switch b.GetKind() {
			case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION:
				id := firstNonEmptyStr(b.GetItemId(), fmt.Sprintf("cmp_%d", time.Now().UnixNano()))
				outItems = append(outItems, map[string]any{
					"id":                id,
					"type":              "compaction",
					"encrypted_content": b.GetRedactedData(),
				})
			case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT:
				part := map[string]any{"type": partType, "text": b.GetText()}
				if b.GetCitationsJson() != "" {
					var anns []any
					if json.Unmarshal([]byte(b.GetCitationsJson()), &anns) == nil {
						part["annotations"] = anns
					}
				}
				outItems = append(outItems, map[string]any{
					"type":    "message",
					"role":    role,
					"content": []map[string]any{part},
				})
			case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL:
				outItems = append(outItems, map[string]any{
					"type": "message",
					"role": "assistant",
					"content": []map[string]any{
						{"type": "refusal", "refusal": b.GetText()},
					},
				})
			case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING,
				mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING:
				item := map[string]any{
					"id":   firstNonEmptyStr(b.GetItemId(), fmt.Sprintf("rs_%d", time.Now().UnixNano())),
					"type": "reasoning",
				}
				if b.GetThinking() != "" {
					item["summary"] = []map[string]any{{"type": "summary_text", "text": b.GetThinking()}}
				}
				if b.GetRedactedData() != "" {
					item["encrypted_content"] = b.GetRedactedData()
				}
				outItems = append(outItems, item)
			case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM:
				var rawItem map[string]any
				if b.GetRawJson() != "" && json.Unmarshal([]byte(b.GetRawJson()), &rawItem) == nil && rawItem != nil {
					outItems = append(outItems, rawItem)
				}
			}
		}
	}
	u := cmpRes.Msg.GetUsage()
	var inTok, outTok uint64
	if u != nil {
		inTok = u.GetInputTokens()
		outTok = u.GetOutputTokens()
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"id":     fmt.Sprintf("resp_cmp_%d", time.Now().UnixNano()),
		"object": "response.compaction",
		"output": outItems,
		"usage": map[string]any{
			"input_tokens":  inTok,
			"output_tokens": outTok,
			"total_tokens":  inTok + outTok,
		},
	})
}

// serveResponsesWebSocketProxy implements the inbound `wss://.../v3/llm-proxy/v1/responses` endpoint,
// multiplexing concurrent `stream_id` lanes and cross-transcoding seamlessly onto ANY backend dialect!
func (h *Handler) serveResponsesWebSocketProxy(w http.ResponseWriter, r *http.Request) {
	conn, err := inboundWSUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(maxInboundProxyBodyBytes)

	explicitRoute := strings.TrimSpace(r.Header.Get("X-Vantaloom-Route-Id"))
	hdrMap := headersToLowerMap(r.Header)
	inboundDialect := h.resolveInboundAlias("openai-responses")
	inClient := h.dialectClient(inboundDialect)

	var writeMu sync.Mutex
	writeJSON := func(v any) error {
		raw, mErr := json.Marshal(v)
		if mErr != nil {
			return mErr
		}
		writeMu.Lock()
		defer writeMu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
		return conn.WriteMessage(websocket.TextMessage, raw)
	}
	writeWSError := func(streamID string, status int, class llmwire.FailureClass, msg string) {
		info := class.Info()
		ev := map[string]any{
			"type":   "error",
			"status": status,
			"error": map[string]any{
				"type":    info.OpenAIType,
				"code":    info.OpenAICode,
				"message": msg,
			},
		}
		if streamID != "" {
			ev["stream_id"] = streamID
		}
		_ = writeJSON(ev)
	}

	connCtx, connCancel := context.WithCancel(r.Context())
	defer connCancel()

	var laneWG sync.WaitGroup
	defer laneWG.Wait()

	for {
		msgType, frame, readErr := conn.ReadMessage()
		if readErr != nil {
			return
		}
		if msgType != websocket.TextMessage && msgType != websocket.BinaryMessage {
			continue
		}

		var top map[string]json.RawMessage
		if json.Unmarshal(frame, &top) != nil {
			writeWSError("", 400, llmwire.FailureInvalidRequest, "invalid JSON frame")
			continue
		}
		var evType, streamID string
		_ = json.Unmarshal(top["type"], &evType)
		_ = json.Unmarshal(top["stream_id"], &streamID)

		decodeBytes := frame
		if nestedRaw, ok := top["response"]; ok && len(nestedRaw) > 0 {
			var nestedMap map[string]json.RawMessage
			if json.Unmarshal(nestedRaw, &nestedMap) == nil {
				if streamID != "" && nestedMap["stream_id"] == nil {
					nestedMap["stream_id"] = top["stream_id"]
				}
				if top["generate"] != nil && nestedMap["generate"] == nil {
					nestedMap["generate"] = top["generate"]
				}
				if merged, mErr := json.Marshal(nestedMap); mErr == nil {
					decodeBytes = merged
				}
			}
		}

		if evType != "" && evType != "response.create" {
			writeWSError(streamID, 400, llmwire.FailureInvalidRequest, "unsupported WebSocket client event type: "+evType)
			continue
		}

		laneWG.Add(1)
		go func(sID string, rawReq []byte) {
			defer laneWG.Done()
			decoded, dErr := inClient.DecodeInboundRequest(connCtx, connect.NewRequest(&mgv1.DecodeInboundRequestRequest{
				DialectId:  inboundDialect,
				HttpMethod: http.MethodPost,
				HttpPath:   "/v1/responses",
				Headers:    hdrMap,
				RawBody:    rawReq,
			}))
			if dErr != nil {
				status, class, msg := decodeFailure(inboundDialect, dErr)
				writeWSError(sID, status, class, msg)
				return
			}
			canonReq := decoded.Msg.GetRequest()
			if sID == "" {
				sID = canonReq.GetStreamId()
			}

			if canonReq.Generate != nil && !canonReq.GetGenerate() {
				st, _ := h.store.Get()
				isNativeResponses := false
				if rt, ok := h.matchRoute(st.Routes, explicitRoute, canonReq.GetModel()); ok {
					cands := h.selectOrderedTargets(rt)
					if len(cands) > 0 && cands[0].target.DialectID == "openai-responses" {
						isNativeResponses = true
					}
				}
				if !isNativeResponses {
					warmID := fmt.Sprintf("resp_warm_%d", time.Now().UnixNano())
					created := map[string]any{
						"type": "response.created",
						"response": map[string]any{
							"id":     warmID,
							"object": "response",
							"status": "in_progress",
							"model":  canonReq.GetModel(),
							"output": []any{},
						},
					}
					completed := map[string]any{
						"type": "response.completed",
						"response": map[string]any{
							"id":     warmID,
							"object": "response",
							"status": "completed",
							"model":  canonReq.GetModel(),
							"output": []any{},
							"usage":  map[string]any{"input_tokens": 0, "output_tokens": 0, "total_tokens": 0},
						},
					}
					if sID != "" {
						created["stream_id"] = sID
						completed["stream_id"] = sID
					}
					_ = writeJSON(created)
					_ = writeJSON(completed)
					return
				}
			}

			pipe := openInboundStreamEncoder(connCtx, inClient, inboundDialect, canonReq.GetModel(), h.canBidiStreamDialect(inboundDialect))
			defer pipe.Close()
			_, gErr := h.runAgentRequest(withInboundInfo(connCtx, inboundDialect, len(rawReq)), explicitRoute, canonReq, hdrMap, func(ch *mgv1.CanonicalStreamChunk, _ generateExecutionMeta) error {
				payload, _, eErr := pipe.EncodeChunk(ch)
				if eErr != nil {
					return eErr
				}
				if len(payload) == 0 {
					return nil
				}
				return llmwire.ReadSSEStream(bytes.NewReader(payload), 0, func(_ string, data []byte) error {
					trimmed := bytes.TrimSpace(data)
					if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("[DONE]")) {
						return nil
					}
					if sID != "" {
						var obj map[string]any
						if json.Unmarshal(trimmed, &obj) == nil {
							obj["stream_id"] = sID
							return writeJSON(obj)
						}
					}
					writeMu.Lock()
					defer writeMu.Unlock()
					_ = conn.SetWriteDeadline(time.Now().Add(30 * time.Second))
					return conn.WriteMessage(websocket.TextMessage, trimmed)
				})
			})
			if gErr != nil {
				st, class, msg := proxyFailure(gErr)
				writeWSError(sID, st, class, msg)
			}
		}(streamID, decodeBytes)
	}
}

var proxyUpstreamHTTPRe = regexp.MustCompile(`(?i)\bHTTP[/ ]+([45]\d{2})\b`)

// proxyFailure is the status, class and message an agent gets for a failed request. An upstream failure carries its
// class (generate_orchestrator → upstreamFailureError): transient ones are 5xx / 429 so the agent's own retry policy
// applies; 424 is left only for configuration failures a retry cannot fix (no route for the model, no enabled target,
// the outbound proxy or the upstream host does not resolve).
func proxyFailure(err error) (int, llmwire.FailureClass, string) {
	if ufe, ok := asUpstreamFailure(err); ok {
		return ufe.status, ufe.class, ufe.message
	}
	status := httpStatusFromConnectError(err)
	return status, classForStatus(status), connectErrorMessage(err)
}

// decodeFailure is why an agent's request could not be read: the request's own fault, or its protocol's plugin is off.
func decodeFailure(dialectID string, err error) (int, llmwire.FailureClass, string) {
	if plugin.IsCapabilityUnavailable(err) {
		return http.StatusFailedDependency, llmwire.FailureServer, dialectOffMessage(dialectID)
	}
	return http.StatusBadRequest, llmwire.FailureInvalidRequest, "入口请求解码失败 / inbound request decode failed: " + connectErrorMessage(err)
}

// connectErrorMessage is the error's message without connect's "code: " prefix.
func connectErrorMessage(err error) string {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return strings.TrimSpace(ce.Message())
	}
	return strings.TrimSpace(err.Error())
}

func classForStatus(status int) llmwire.FailureClass {
	switch {
	case status == http.StatusBadRequest || status == http.StatusUnprocessableEntity || status == http.StatusRequestEntityTooLarge:
		return llmwire.FailureInvalidRequest
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return llmwire.FailureAuth
	case status == http.StatusNotFound:
		return llmwire.FailureNotFound
	case status == http.StatusTooManyRequests:
		return llmwire.FailureRateLimit
	case status == http.StatusServiceUnavailable || status == 529:
		return llmwire.FailureOverloaded
	default:
		return llmwire.FailureServer
	}
}

func httpStatusFromConnectError(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if ufe, ok := asUpstreamFailure(err); ok {
		return ufe.status
	}
	raw := err.Error()
	lower := strings.ToLower(raw)
	if strings.Contains(lower, "no enabled model route matches") ||
		strings.Contains(lower, "has no enabled targets") ||
		isConfigurationFailure(raw) {
		return http.StatusFailedDependency
	}
	if m := proxyUpstreamHTTPRe.FindStringSubmatch(raw); len(m) == 2 {
		if code, pErr := strconv.Atoi(m[1]); pErr == nil && code >= 400 && code <= 599 {
			return code
		}
	}
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument:
		return http.StatusBadRequest
	case connect.CodeUnauthenticated:
		return http.StatusUnauthorized
	case connect.CodePermissionDenied:
		return http.StatusForbidden
	case connect.CodeNotFound:
		return http.StatusNotFound
	case connect.CodeResourceExhausted:
		return http.StatusTooManyRequests
	case connect.CodeDeadlineExceeded:
		return http.StatusGatewayTimeout
	case connect.CodeFailedPrecondition:
		return http.StatusFailedDependency
	default:
		return http.StatusBadGateway
	}
}

// isAnthropicInbound: the client speaks Anthropic Messages (Claude Code).
func isAnthropicInbound(dialect string) bool {
	return dialect == "anthropic-v1" || dialect == "anthropic-messages"
}

// anthropicContextOverflowMessage makes a context-overflow message start the way Claude Code recognises (it compacts
// on "prompt is too long").
func anthropicContextOverflowMessage(msg string) string {
	if strings.Contains(strings.ToLower(msg), "prompt is too long") {
		return msg
	}
	return "prompt is too long: " + msg
}

// writeProxyError writes a pre-stream error in the client's own protocol: Anthropic
// `{"type":"error","error":{"type","message"}}`, OpenAI Chat / Responses `{"error":{"message","type","code","param"}}`.
// A context overflow carries what each client compacts on (`context_length_exceeded`, "prompt is too long").
func writeProxyError(w http.ResponseWriter, inboundDialect string, status int, class llmwire.FailureClass, msg string) {
	info := class.Info()
	var body map[string]any
	if isAnthropicInbound(inboundDialect) {
		errType := info.AnthropicType
		switch status {
		case http.StatusForbidden:
			errType = "permission_error"
		case http.StatusFailedDependency:
			errType = "api_error"
		}
		if class == llmwire.FailureContextOverflow {
			msg = anthropicContextOverflowMessage(msg)
		}
		body = map[string]any{
			"type":  "error",
			"error": map[string]any{"type": errType, "message": msg},
		}
	} else {
		code := info.OpenAICode
		if status == http.StatusFailedDependency {
			code = "upstream_unavailable"
		}
		body = map[string]any{
			"error": map[string]any{
				"message": msg,
				"type":    info.OpenAIType,
				"code":    code,
				"param":   nil,
			},
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
