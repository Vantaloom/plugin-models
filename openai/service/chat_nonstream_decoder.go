package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// decodeNonStreamingChatV1Upstream reads a JSON chat completion body (the caller sniffed it as JSON).
func decodeNonStreamingChatV1Upstream(
	body io.Reader,
	fallbackModel string,
	canon *mgv1.CanonicalGenerateRequest,
	stream *connect.ServerStream[mgv1.StreamUpstreamResponse],
) error {
	rawBody, err := io.ReadAll(io.LimitReader(body, 32<<20))
	if err != nil {
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				HttpStatus: 502,
				Code:       "transport_error",
				Message:    "failed reading non-streaming response body: " + err.Error(),
				Retryable:  true,
			},
		})
	}
	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) == 0 {
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				HttpStatus: 502,
				Code:       "empty_response",
				Message:    "upstream returned empty JSON response body",
				Retryable:  true,
			},
		})
	}

	var parsed struct {
		ID    string `json:"id"`
		Model string `json:"model"`
		Error *struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    any    `json:"code"`
		} `json:"error"`
		Choices []struct {
			Index        int     `json:"index"`
			FinishReason *string `json:"finish_reason"`
			Message      struct {
				Content          string            `json:"content"`
				Refusal          string            `json:"refusal"`
				ReasoningContent string            `json:"reasoning_content"`
				Reasoning        string            `json:"reasoning"`
				ReasoningDetails []json.RawMessage `json:"reasoning_details"`
				Annotations      []json.RawMessage `json:"annotations"`
				ExtraContent     json.RawMessage   `json:"extra_content"`
				Audio            *struct {
					ID         string `json:"id"`
					Data       string `json:"data"`
					Transcript string `json:"transcript"`
				} `json:"audio"`
				ToolCalls []struct {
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
			} `json:"message"`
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
	if err := json.Unmarshal(trimmed, &parsed); err != nil {
		preview := string(trimmed)
		if len(preview) > 800 {
			preview = preview[:800]
		}
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				HttpStatus: 502,
				Code:       "invalid_json",
				Message:    fmt.Sprintf("invalid JSON from non-streaming upstream: %v (body: %s)", err, preview),
				Retryable:  false,
			},
		})
	}
	if parsed.Error != nil && (parsed.Error.Message != "" || parsed.Error.Type != "") {
		// HTTP 200 with an error object: classified by its type / code (not stamped 502), said to be in the body.
		return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: llmwire.InBodyUpstreamError(
			parsed.Error.Type, errorCodeString(parsed.Error.Code), parsed.Error.Message, false)})
	}

	emit := func(ch *mgv1.CanonicalStreamChunk) error {
		return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: ch})
	}
	if err := emit(&mgv1.CanonicalStreamChunk{
		Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START,
		MessageId: defaultIfEmpty(parsed.ID, "chatcmpl_nonstream"),
		Model:     defaultIfEmpty(parsed.Model, fallbackModel),
	}); err != nil {
		return err
	}

	stopReason := mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN
	hasTools := false
	filterXMLTools := len(canon.GetTools()) > 0
	var xmlFilter llmwire.StreamingToolTagFilter

	for _, ch := range parsed.Choices {
		rText := defaultIfEmpty(ch.Message.ReasoningContent, ch.Message.Reasoning)
		var rSig string
		if rText == "" && len(ch.Message.ReasoningDetails) > 0 {
			var rBuf strings.Builder
			for _, rawDet := range ch.Message.ReasoningDetails {
				var det struct {
					Text      string `json:"text"`
					Summary   string `json:"summary"`
					Signature string `json:"signature"`
				}
				if json.Unmarshal(rawDet, &det) == nil {
					if det.Text != "" {
						rBuf.WriteString(det.Text)
					} else if det.Summary != "" {
						rBuf.WriteString(det.Summary)
					}
					if det.Signature != "" {
						rSig = det.Signature
					}
				}
			}
			rText = rBuf.String()
		}
		hasNativeReasoning := false
		if rText != "" || rSig != "" {
			hasNativeReasoning = true
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
				ThinkingDelta:  llmwire.NormalizeLF(rText),
				SignatureDelta: rSig,
			}); err != nil {
				return err
			}
		}

		if ch.Message.Content != "" {
			norm := llmwire.NormalizeLF(ch.Message.Content)
			visText := norm
			if !hasNativeReasoning {
				var tp llmwire.ThinkTagParser
				th1, tx1 := tp.Feed(norm)
				th2, tx2 := tp.Flush()
				fullThink := th1 + th2
				visText = tx1 + tx2
				if fullThink != "" {
					if err := emit(&mgv1.CanonicalStreamChunk{
						Kind:          mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
						ThinkingDelta: fullThink,
					}); err != nil {
						return err
					}
				}
			}
			if filterXMLTools {
				v1 := xmlFilter.Feed(visText)
				v2 := xmlFilter.FlushVisible()
				visText = v1 + v2
			}
			if visText != "" {
				if err := emit(&mgv1.CanonicalStreamChunk{
					Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
					TextDelta: visText,
				}); err != nil {
					return err
				}
			}
		}

		if ch.Message.Refusal != "" {
			stopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA,
				RefusalDelta: llmwire.NormalizeLF(ch.Message.Refusal),
			}); err != nil {
				return err
			}
		}

		if ch.Message.Audio != nil && (ch.Message.Audio.Data != "" || ch.Message.Audio.Transcript != "" || ch.Message.Audio.ID != "") {
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:                 mgv1.StreamChunkKind_STREAM_CHUNK_KIND_AUDIO_DELTA,
				AudioId:              ch.Message.Audio.ID,
				AudioDataB64:         ch.Message.Audio.Data,
				AudioTranscriptDelta: ch.Message.Audio.Transcript,
			}); err != nil {
				return err
			}
		}

		for _, ann := range ch.Message.Annotations {
			if len(ann) > 0 {
				if err := emit(&mgv1.CanonicalStreamChunk{
					Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION,
					AnnotationJson: string(ann),
				}); err != nil {
					return err
				}
			}
		}

		if len(ch.Message.ExtraContent) > 0 {
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA,
				ThoughtSignature: extractGoogleThoughtSignature(ch.Message.ExtraContent),
				ExtraContentJson: string(ch.Message.ExtraContent),
			}); err != nil {
				return err
			}
		}

		for idx, tc := range ch.Message.ToolCalls {
			isCustom := tc.Type == "custom" || tc.Custom.Name != ""
			name := tc.Function.Name
			argsStr := tc.Function.Arguments
			if isCustom {
				if tc.Custom.Name != "" {
					name = tc.Custom.Name
				}
				if tc.Custom.Input != "" {
					argsStr = tc.Custom.Input
				}
			}
			if name == "" {
				continue
			}
			hasTools = true
			callID := defaultIfEmpty(tc.ID, fmt.Sprintf("call_%d", idx))
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
				BlockIndex:       uint32(idx),
				ToolCallId:       callID,
				ToolName:         name,
				IsCustomFreeform: isCustom,
				ThoughtSignature: extractGoogleThoughtSignature(tc.ExtraContent),
				ExtraContentJson: string(tc.ExtraContent),
			}); err != nil {
				return err
			}
			if argsStr != "" {
				if err := emit(&mgv1.CanonicalStreamChunk{
					Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
					BlockIndex:         uint32(idx),
					ToolCallId:         callID,
					ArgumentsJsonDelta: argsStr,
					IsCustomFreeform:   isCustom,
				}); err != nil {
					return err
				}
			}
		}

		if ch.FinishReason != nil && *ch.FinishReason != "" {
			stopReason = mapFinishReason(*ch.FinishReason)
		}
	}

	if filterXMLTools && !hasTools {
		_, recovered := llmwire.RecoverTextToolCalls(xmlFilter.FullText(), canon.GetTools())
		for i, tc := range recovered {
			hasTools = true
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
				BlockIndex: uint32(i),
				ToolCallId: tc.ID,
				ToolName:   tc.Name,
			}); err != nil {
				return err
			}
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
				BlockIndex:         uint32(i),
				ToolCallId:         tc.ID,
				ArgumentsJsonDelta: tc.ArgumentsJSON,
			}); err != nil {
				return err
			}
		}
	}

	if parsed.Usage != nil {
		cached := max(parsed.Usage.CachedTokens, parsed.Usage.PromptCacheHitToken)
		var audioIn, audioOut, reasonTok uint64
		if parsed.Usage.PromptTokensDetails != nil {
			cached = max(cached, parsed.Usage.PromptTokensDetails.CachedTokens)
			audioIn = parsed.Usage.PromptTokensDetails.AudioTokens
		}
		if parsed.Usage.CompletionTokensDetails != nil {
			reasonTok = parsed.Usage.CompletionTokensDetails.ReasoningTokens
			audioOut = parsed.Usage.CompletionTokensDetails.AudioTokens
		}
		inputTok, promptTok := llmwire.OpenAIUsage(parsed.Usage.PromptTokens, cached, 0)
		if err := emit(&mgv1.CanonicalStreamChunk{
			Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE,
			Usage: &mgv1.CanonicalUsage{
				InputTokens:       inputTok,
				PromptTokens:      promptTok,
				OutputTokens:      parsed.Usage.CompletionTokens,
				CacheReadTokens:   cached,
				ReasoningTokens:   reasonTok,
				AudioInputTokens:  audioIn,
				AudioOutputTokens: audioOut,
			},
		}); err != nil {
			return err
		}
	}

	if hasTools && stopReason == mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN {
		stopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE
	}
	return emit(&mgv1.CanonicalStreamChunk{
		Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP,
		StopReason: stopReason,
	})
}
