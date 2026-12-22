package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

type oaiStreamChunk struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Index int `json:"index"`
		Delta struct {
			Content          string            `json:"content"`
			Refusal          string            `json:"refusal"`
			ReasoningContent string            `json:"reasoning_content"`
			Reasoning        string            `json:"reasoning"`
			ReasoningDetails []json.RawMessage `json:"reasoning_details"`
			ExtraContent     json.RawMessage   `json:"extra_content"`
			Annotations      []json.RawMessage `json:"annotations"`
			Audio            *struct {
				ID         string `json:"id"`
				Data       string `json:"data"`
				Transcript string `json:"transcript"`
				ExpiresAt  int64  `json:"expires_at"`
			} `json:"audio"`
			ToolCalls []struct {
				Index    int    `json:"index"`
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
				Custom struct {
					Name  string `json:"name"`
					Input string `json:"input"`
				} `json:"custom"`
				ExtraContent json.RawMessage `json:"extra_content"`
			} `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens        uint64 `json:"prompt_tokens"`
		CompletionTokens    uint64 `json:"completion_tokens"`
		CachedTokens        uint64 `json:"cached_tokens"`
		PromptCacheHitToken uint64 `json:"prompt_cache_hit_tokens"`
		PromptTokensDetails *struct {
			CachedTokens uint64 `json:"cached_tokens"`
			AudioTokens  uint64 `json:"audio_tokens"`
		} `json:"prompt_tokens_details"`
		CompletionTokensDetails *struct {
			ReasoningTokens uint64 `json:"reasoning_tokens"`
			AudioTokens     uint64 `json:"audio_tokens"`
		} `json:"completion_tokens_details"`
	} `json:"usage"`
}

func (h *Handler) streamChatUpstream(
	ctx context.Context,
	target *mgv1.DialectUpstreamTarget,
	canon *mgv1.CanonicalGenerateRequest,
	model string,
	stream *connect.ServerStream[mgv1.StreamUpstreamResponse],
) error {
	vendor := detectVendor(target, model)
	endpoint := resolveChatV1URL(target.GetBaseUrl(), vendor)
	routeKey := defaultIfEmpty(target.GetRouteId(), endpoint)
	keys := collectTargetKeys(target)

	var resp *http.Response
	healedOnce := false

	for keyIdx := 0; keyIdx < len(keys); keyIdx++ {
		apiKey := keys[keyIdx]
		quirks := llmwire.DefaultLearner.Snapshot(routeKey, model).WithModelTraits(target.GetModelTraits())
		payload, err := buildChatV1Payload(canon, target, model, vendor, quirks)
		if err != nil {
			return connect.NewError(connect.CodeInvalidArgument, err)
		}

		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return connect.NewError(connect.CodeInternal, err)
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if target.GetDisableStreaming() {
			httpReq.Header.Set("Accept", "application/json")
		} else {
			httpReq.Header.Set("Accept", "text/event-stream")
		}
		applyAuthHeadersWithKey(httpReq.Header, target, apiKey)

		r, doErr := h.clientFor(target).Do(httpReq)
		if doErr != nil {
			return stream.Send(&mgv1.StreamUpstreamResponse{
				UpstreamError: &mgv1.DialectUpstreamError{
					Code:      "transport_error",
					Message:   doErr.Error(),
					Retryable: ctx.Err() == nil,
				},
			})
		}

		if r.StatusCode >= 200 && r.StatusCode < 300 {
			resp = r
			break
		}

		errBody := llmwire.ReadBoundedErrorBody(r.Body)
		_ = r.Body.Close()

		if (r.StatusCode == http.StatusBadRequest || r.StatusCode == http.StatusUnprocessableEntity) &&
			!healedOnce && llmwire.DefaultLearner.LearnFromHTTP400(routeKey, model, errBody) {
			healedOnce = true
			keyIdx--
			continue
		}

		if (r.StatusCode == 401 || r.StatusCode == 403 || r.StatusCode == 429) && keyIdx+1 < len(keys) {
			continue
		}

		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: llmwire.HTTPErrorUpstreamError(r.StatusCode, errBody, llmwire.ParseRetryAfterMs(r.Header)),
		})
	}
	defer resp.Body.Close()

	// What the body holds decides how it is read, not Content-Type: relays label SSE as JSON and the other way round.
	body, format, preview, sniffErr := llmwire.SniffResponseBody(resp)
	if sniffErr != nil {
		return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: &mgv1.DialectUpstreamError{
			HttpStatus: 502,
			Code:       "transport_error",
			Message:    "reading the upstream response failed / 读上游回复失败: " + sniffErr.Error(),
			Retryable:  ctx.Err() == nil,
		}})
	}
	switch format {
	case llmwire.BodyEmpty:
		return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: llmwire.StatusUpstreamError(502, "empty_response",
			"上游返回了空的回复体 / upstream returned an empty body (HTTP 200)", false)})
	case llmwire.BodyUnknown:
		return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: llmwire.StatusUpstreamError(502, "unreadable_response",
			"上游回复既不是 JSON 也不是 SSE / upstream body is neither JSON nor SSE: "+preview, false)})
	case llmwire.BodyJSON:
		return decodeNonStreamingChatV1Upstream(body, model, canon, stream)
	}

	sentStart := false
	sentStop := false
	sawDone := false
	sawFinishReason := false
	stopReason := mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN
	startedToolIdx := make(map[int]bool)
	pendingToolID := make(map[int]string)
	pendingToolCustom := make(map[int]bool)
	pendingToolSig := make(map[int]string)
	pendingToolExtra := make(map[int]string)
	pendingEarlyArgs := make(map[int]*strings.Builder)
	// Upstream tool index → our call slot. Some upstreams give every call index 0 (or none): a new call id on an index
	// already in use is a new call, not more arguments for the old one (L76 §4 #33).
	slotByIndex := make(map[int]int)
	nextSlot := 0

	var thinkParser llmwire.ThinkTagParser
	var xmlFilter llmwire.StreamingToolTagFilter
	filterXMLTools := len(canon.GetTools()) > 0
	hasNativeReasoning := false

	emitChunk := func(ch *mgv1.CanonicalStreamChunk) error {
		return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: ch})
	}
	emitTextChunk := func(rawText string) error {
		if rawText == "" {
			return nil
		}
		if filterXMLTools {
			rawText = xmlFilter.Feed(rawText)
			if rawText == "" {
				return nil
			}
		}
		return emitChunk(&mgv1.CanonicalStreamChunk{
			Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
			TextDelta: rawText,
		})
	}

	sseErr := llmwire.ReadSSEStream(body, 0, func(_ string, data []byte) error {
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) == 0 {
			return nil
		}
		if bytes.Equal(trimmed, []byte("[DONE]")) {
			sawDone = true
			return nil
		}
		var errEnv struct {
			Error *struct {
				Message string `json:"message"`
				Type    string `json:"type"`
				Code    any    `json:"code"`
			} `json:"error"`
		}
		if json.Unmarshal(trimmed, &errEnv) == nil && errEnv.Error != nil && (errEnv.Error.Message != "" || errEnv.Error.Type != "") {
			// The upstream answered 200 and streamed an error frame: classified by its type / code, said to be in the body.
			return &upstreamEventError{Upstream: llmwire.InBodyUpstreamError(
				errEnv.Error.Type, errorCodeString(errEnv.Error.Code), defaultIfEmpty(errEnv.Error.Message, string(trimmed)), sentStart)}
		}
		var ev oaiStreamChunk
		if err := json.Unmarshal(trimmed, &ev); err != nil {
			return nil
		}
		if !sentStart {
			sentStart = true
			if err := emitChunk(&mgv1.CanonicalStreamChunk{
				Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START,
				MessageId: ev.ID,
				Model:     defaultIfEmpty(ev.Model, model),
			}); err != nil {
				return err
			}
		}

		for _, ch := range ev.Choices {
			rDelta := defaultIfEmpty(ch.Delta.ReasoningContent, ch.Delta.Reasoning)
			var rSig string
			if rDelta == "" && len(ch.Delta.ReasoningDetails) > 0 {
				var rTextBuf strings.Builder
				for _, rawDet := range ch.Delta.ReasoningDetails {
					var det struct {
						Text      string `json:"text"`
						Summary   string `json:"summary"`
						Signature string `json:"signature"`
					}
					if json.Unmarshal(rawDet, &det) == nil {
						if det.Text != "" {
							rTextBuf.WriteString(det.Text)
						} else if det.Summary != "" {
							rTextBuf.WriteString(det.Summary)
						}
						if det.Signature != "" {
							rSig = det.Signature
						}
					}
				}
				rDelta = rTextBuf.String()
			}
			if rDelta != "" || rSig != "" {
				hasNativeReasoning = true
				if err := emitChunk(&mgv1.CanonicalStreamChunk{
					Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
					ThinkingDelta:  llmwire.NormalizeLF(rDelta),
					SignatureDelta: rSig,
				}); err != nil {
					return err
				}
			}

			if ch.Delta.Content != "" {
				norm := llmwire.NormalizeLF(ch.Delta.Content)
				if !hasNativeReasoning {
					thOut, txOut := thinkParser.Feed(norm)
					if thOut != "" {
						if err := emitChunk(&mgv1.CanonicalStreamChunk{
							Kind:          mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
							ThinkingDelta: thOut,
						}); err != nil {
							return err
						}
					}
					if txOut != "" {
						if err := emitTextChunk(txOut); err != nil {
							return err
						}
					}
				} else if err := emitTextChunk(norm); err != nil {
					return err
				}
			}

			if ch.Delta.Refusal != "" {
				stopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL
				if err := emitChunk(&mgv1.CanonicalStreamChunk{
					Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA,
					RefusalDelta: llmwire.NormalizeLF(ch.Delta.Refusal),
				}); err != nil {
					return err
				}
			}
			if ch.Delta.Audio != nil && (ch.Delta.Audio.Data != "" || ch.Delta.Audio.Transcript != "" || ch.Delta.Audio.ID != "") {
				if err := emitChunk(&mgv1.CanonicalStreamChunk{
					Kind:                 mgv1.StreamChunkKind_STREAM_CHUNK_KIND_AUDIO_DELTA,
					AudioId:              ch.Delta.Audio.ID,
					AudioDataB64:         ch.Delta.Audio.Data,
					AudioTranscriptDelta: ch.Delta.Audio.Transcript,
				}); err != nil {
					return err
				}
			}
			for _, ann := range ch.Delta.Annotations {
				if err := emitChunk(&mgv1.CanonicalStreamChunk{
					Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION,
					AnnotationJson: string(ann),
				}); err != nil {
					return err
				}
			}
			if len(ch.Delta.ExtraContent) > 0 {
				if err := emitChunk(&mgv1.CanonicalStreamChunk{
					Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA,
					ThoughtSignature: extractGoogleThoughtSignature(ch.Delta.ExtraContent),
					ExtraContentJson: string(ch.Delta.ExtraContent),
				}); err != nil {
					return err
				}
			}

			for _, tc := range ch.Delta.ToolCalls {
				idx, seen := slotByIndex[tc.Index]
				if !seen || (tc.ID != "" && pendingToolID[idx] != "" && pendingToolID[idx] != tc.ID) {
					idx = nextSlot
					nextSlot++
					slotByIndex[tc.Index] = idx
				}
				isCustom := tc.Type == "custom" || tc.Custom.Name != "" || tc.Custom.Input != ""
				if tc.ID != "" {
					pendingToolID[idx] = tc.ID
				}
				if isCustom {
					pendingToolCustom[idx] = true
				}
				if len(tc.ExtraContent) > 0 {
					pendingToolExtra[idx] = string(tc.ExtraContent)
					if sig := extractGoogleThoughtSignature(tc.ExtraContent); sig != "" {
						pendingToolSig[idx] = sig
					}
				}
				name := defaultIfEmpty(tc.Function.Name, tc.Custom.Name)
				argsDelta := tc.Function.Arguments
				if pendingToolCustom[idx] && tc.Custom.Input != "" {
					argsDelta = tc.Custom.Input
				}

				if !startedToolIdx[idx] && name != "" {
					startedToolIdx[idx] = true
					callID := pendingToolID[idx]
					if callID == "" {
						callID = fmt.Sprintf("call_%d", idx)
						pendingToolID[idx] = callID
					}
					if err := emitChunk(&mgv1.CanonicalStreamChunk{
						Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
						BlockIndex:       uint32(idx),
						ToolCallId:       callID,
						ToolName:         name,
						IsCustomFreeform: pendingToolCustom[idx],
						ThoughtSignature: pendingToolSig[idx],
						ExtraContentJson: pendingToolExtra[idx],
					}); err != nil {
						return err
					}
					if early := pendingEarlyArgs[idx]; early != nil && early.Len() > 0 {
						if err := emitChunk(&mgv1.CanonicalStreamChunk{
							Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
							BlockIndex:         uint32(idx),
							ToolCallId:         callID,
							ArgumentsJsonDelta: early.String(),
							IsCustomFreeform:   pendingToolCustom[idx],
						}); err != nil {
							return err
						}
						delete(pendingEarlyArgs, idx)
					}
				}

				if argsDelta != "" {
					if !startedToolIdx[idx] {
						buf := pendingEarlyArgs[idx]
						if buf == nil {
							buf = &strings.Builder{}
							pendingEarlyArgs[idx] = buf
						}
						buf.WriteString(argsDelta)
					} else {
						if err := emitChunk(&mgv1.CanonicalStreamChunk{
							Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
							BlockIndex:         uint32(idx),
							ToolCallId:         pendingToolID[idx],
							ArgumentsJsonDelta: argsDelta,
							IsCustomFreeform:   pendingToolCustom[idx],
						}); err != nil {
							return err
						}
					}
				}
			}

			if ch.FinishReason != nil && *ch.FinishReason != "" {
				sawFinishReason = true
				stopReason = mapFinishReason(*ch.FinishReason)
			}
		}

		if ev.Usage != nil {
			cached := max(ev.Usage.CachedTokens, ev.Usage.PromptCacheHitToken)
			var audioIn, audioOut, reasonTok uint64
			if ev.Usage.PromptTokensDetails != nil {
				cached = max(cached, ev.Usage.PromptTokensDetails.CachedTokens)
				audioIn = ev.Usage.PromptTokensDetails.AudioTokens
			}
			if ev.Usage.CompletionTokensDetails != nil {
				reasonTok = ev.Usage.CompletionTokensDetails.ReasoningTokens
				audioOut = ev.Usage.CompletionTokensDetails.AudioTokens
			}
			inputTok, promptTok := llmwire.OpenAIUsage(ev.Usage.PromptTokens, cached, 0)
			if err := emitChunk(&mgv1.CanonicalStreamChunk{
				Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE,
				Usage: &mgv1.CanonicalUsage{
					InputTokens:       inputTok,
					PromptTokens:      promptTok,
					OutputTokens:      ev.Usage.CompletionTokens,
					CacheReadTokens:   cached,
					ReasoningTokens:   reasonTok,
					AudioInputTokens:  audioIn,
					AudioOutputTokens: audioOut,
				},
			}); err != nil {
				return err
			}
		}
		return nil
	})

	fThink, fText := thinkParser.Flush()
	if fThink != "" {
		if err := emitChunk(&mgv1.CanonicalStreamChunk{
			Kind:          mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
			ThinkingDelta: fThink,
		}); err != nil {
			return err
		}
	}
	if fText != "" {
		if err := emitTextChunk(fText); err != nil {
			return err
		}
	}
	if filterXMLTools {
		if rem := xmlFilter.FlushVisible(); rem != "" {
			if err := emitChunk(&mgv1.CanonicalStreamChunk{
				Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
				TextDelta: rem,
			}); err != nil {
				return err
			}
		}
	}

	if sseErr != nil {
		if ctx.Err() != nil {
			return sseErr
		}
		var evErr *upstreamEventError
		if errors.As(sseErr, &evErr) {
			return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: evErr.dialectError()})
		}
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				HttpStatus: 502,
				Code:       "stream_interrupted",
				Message:    "upstream SSE stream disconnected mid-output: " + sseErr.Error(),
				Retryable:  !sentStart,
			},
		})
	}

	if !sawDone && !sawFinishReason {
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				HttpStatus: 502,
				Code:       "stream_truncated",
				Message:    "upstream SSE stream closed prematurely before completion (missing finish_reason and [DONE])",
				Retryable:  !sentStart,
			},
		})
	}

	if filterXMLTools && len(startedToolIdx) == 0 {
		_, recovered := llmwire.RecoverTextToolCalls(xmlFilter.FullText(), canon.GetTools())
		for i, tc := range recovered {
			startedToolIdx[i] = true
			if err := emitChunk(&mgv1.CanonicalStreamChunk{
				Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
				BlockIndex: uint32(i),
				ToolCallId: tc.ID,
				ToolName:   tc.Name,
			}); err != nil {
				return err
			}
			if err := emitChunk(&mgv1.CanonicalStreamChunk{
				Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
				BlockIndex:         uint32(i),
				ToolCallId:         tc.ID,
				ArgumentsJsonDelta: tc.ArgumentsJSON,
			}); err != nil {
				return err
			}
		}
	}

	if !sentStop {
		sentStop = true
		if len(startedToolIdx) > 0 && stopReason == mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN {
			stopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE
		}
		if err := emitChunk(&mgv1.CanonicalStreamChunk{
			Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP,
			StopReason: stopReason,
		}); err != nil {
			return err
		}
	}
	return nil
}
