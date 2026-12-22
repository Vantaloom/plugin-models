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

type anthStreamToolAcc struct {
	ID           string
	Name         string
	InitialInput string
	SawDelta     bool
}

func parseAnthropicUsageInto(raw json.RawMessage, usage *mgv1.CanonicalUsage) {
	if len(raw) == 0 || usage == nil {
		return
	}
	var u struct {
		InputTokens              *uint64 `json:"input_tokens"`
		OutputTokens             *uint64 `json:"output_tokens"`
		CacheReadInputTokens     *uint64 `json:"cache_read_input_tokens"`
		CacheCreationInputTokens *uint64 `json:"cache_creation_input_tokens"`
		PromptTokens             *uint64 `json:"prompt_tokens"`
		CompletionTokens         *uint64 `json:"completion_tokens"`
		CachedTokens             *uint64 `json:"cached_tokens"`
		PromptCacheHitTokens     *uint64 `json:"prompt_cache_hit_tokens"`
		CacheCreation            *struct {
			Ephemeral5m uint64 `json:"ephemeral_5m_input_tokens"`
			Ephemeral1h uint64 `json:"ephemeral_1h_input_tokens"`
		} `json:"cache_creation"`
		OutputTokensDetails *struct {
			ThinkingTokens uint64 `json:"thinking_tokens"`
		} `json:"output_tokens_details"`
		ServerToolUse *struct {
			WebSearchRequests uint64 `json:"web_search_requests"`
			WebFetchRequests  uint64 `json:"web_fetch_requests"`
		} `json:"server_tool_use"`
	}
	if json.Unmarshal(raw, &u) != nil {
		return
	}
	if u.InputTokens != nil {
		usage.InputTokens = *u.InputTokens
	} else if u.PromptTokens != nil && usage.InputTokens == 0 {
		usage.InputTokens = *u.PromptTokens
	}
	if u.OutputTokens != nil {
		usage.OutputTokens = *u.OutputTokens
	} else if u.CompletionTokens != nil && usage.OutputTokens == 0 {
		usage.OutputTokens = *u.CompletionTokens
	}
	if u.CacheReadInputTokens != nil {
		usage.CacheReadTokens = *u.CacheReadInputTokens
	} else if u.CachedTokens != nil && *u.CachedTokens > usage.CacheReadTokens {
		usage.CacheReadTokens = *u.CachedTokens
	} else if u.PromptCacheHitTokens != nil && *u.PromptCacheHitTokens > usage.CacheReadTokens {
		usage.CacheReadTokens = *u.PromptCacheHitTokens
	}
	if u.CacheCreationInputTokens != nil {
		usage.CacheWriteTokens = *u.CacheCreationInputTokens
	}
	if u.CacheCreation != nil {
		usage.CacheWrite_5MTokens = u.CacheCreation.Ephemeral5m
		usage.CacheWrite_1HTokens = u.CacheCreation.Ephemeral1h
	}
	if u.OutputTokensDetails != nil && u.OutputTokensDetails.ThinkingTokens > 0 {
		usage.ReasoningTokens = u.OutputTokensDetails.ThinkingTokens
	}
	if u.ServerToolUse != nil {
		usage.WebSearchRequests = u.ServerToolUse.WebSearchRequests
		usage.WebFetchRequests = u.ServerToolUse.WebFetchRequests
	}
	// Anthropic `input_tokens` excludes `cache_read_input_tokens` and `cache_creation_input_tokens`.
	// Fold them into `PromptTokens` while keeping `InputTokens` as the raw uncached count for billing & wire fidelity.
	if u.InputTokens != nil || u.CacheReadInputTokens != nil || u.CacheCreationInputTokens != nil {
		usage.PromptTokens = usage.InputTokens + usage.CacheReadTokens + usage.CacheWriteTokens
	} else if u.PromptTokens != nil && usage.PromptTokens == 0 {
		// OpenAI-compatible proxy response carrying `prompt_tokens` already includes cached tokens.
		usage.PromptTokens = *u.PromptTokens
	}
}

// StreamUpstream calls `POST .../v1/messages` with inline 400 self-healing, multi-key rotation,
// `ping` filtering, Bedrock cumulative usage merging, per-index parallel tool tracking, and strict stream-cut EOF detection!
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

	vendor := detectAnthropicVendor(target, model)
	endpoint := resolveAnthropicEndpointURL(target.GetBaseUrl(), vendor, "")
	routeKey := target.GetRouteId()
	if routeKey == "" {
		routeKey = endpoint
	}
	keys := collectTargetKeys(target)

	var resp *http.Response
	healedCount := 0

	for keyIdx := 0; keyIdx < len(keys); keyIdx++ {
		apiKey := keys[keyIdx]
		quirks := llmwire.DefaultLearner.Snapshot(routeKey, model).WithModelTraits(target.GetModelTraits())
		payload, betas, err := buildAnthropicPayload(canon, target, model, vendor, quirks, false)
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
		applyAnthropicHeaders(httpReq.Header, target, apiKey, vendor, betas)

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
			healedCount < 2 && llmwire.DefaultLearner.LearnFromHTTP400(routeKey, model, errBody) {
			healedCount++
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

	if target.GetDisableStreaming() || strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "application/json") {
		return decodeNonStreamingAnthropicUpstream(resp, model, canon, stream)
	}

	var usage mgv1.CanonicalUsage
	stopReason := mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN
	stopSeq := ""
	sawMessageStop := false
	sentStart := false
	activeToolsByIndex := make(map[uint32]*anthStreamToolAcc)
	activeBlockType := make(map[uint32]string)
	var xmlFilter llmwire.StreamingToolTagFilter
	filterXMLTools := len(canon.GetTools()) > 0

	emit := func(ch *mgv1.CanonicalStreamChunk) error {
		return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: ch})
	}

	var midStreamErr error
	sseErr := llmwire.ReadSSEStream(resp.Body, 0, func(evName string, data []byte) error {
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("[DONE]")) {
			return nil
		}
		var env struct {
			Type string `json:"type"`
		}
		_ = json.Unmarshal(trimmed, &env)
		evType := env.Type
		if evType == "" {
			evType = evName
		}
		if evType == "ping" {
			return nil
		}

		switch evType {
		case "message_start":
			var ms struct {
				Message struct {
					ID    string          `json:"id"`
					Model string          `json:"model"`
					Usage json.RawMessage `json:"usage"`
				} `json:"message"`
			}
			if json.Unmarshal(trimmed, &ms) == nil {
				parseAnthropicUsageInto(ms.Message.Usage, &usage)
				sentStart = true
				mName := ms.Message.Model
				if mName == "" {
					mName = model
				}
				return emit(&mgv1.CanonicalStreamChunk{
					Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START,
					MessageId: ms.Message.ID,
					Model:     mName,
				})
			}

		case "content_block_start":
			var cbs struct {
				Index        uint32          `json:"index"`
				ContentBlock json.RawMessage `json:"content_block"`
			}
			if json.Unmarshal(trimmed, &cbs) != nil {
				return nil
			}
			var cb struct {
				Type  string          `json:"type"`
				ID    string          `json:"id"`
				Name  string          `json:"name"`
				Data  string          `json:"data"`
				Input json.RawMessage `json:"input"`
			}
			if json.Unmarshal(cbs.ContentBlock, &cb) != nil {
				return nil
			}
			activeBlockType[cbs.Index] = cb.Type

			switch cb.Type {
			case "tool_use":
				callID := strings.TrimSpace(cb.ID)
				if callID == "" {
					callID = fmt.Sprintf("toolu_idx_%d", cbs.Index)
				}
				initIn := strings.TrimSpace(string(cb.Input))
				if initIn == "{}" || initIn == "null" {
					initIn = ""
				}
				activeToolsByIndex[cbs.Index] = &anthStreamToolAcc{
					ID:           callID,
					Name:         cb.Name,
					InitialInput: initIn,
				}
				return emit(&mgv1.CanonicalStreamChunk{
					Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
					BlockIndex: cbs.Index,
					ToolCallId: callID,
					ToolName:   cb.Name,
				})
			case "redacted_thinking":
				if cb.Data != "" {
					return emit(&mgv1.CanonicalStreamChunk{
						Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING,
						BlockIndex:   cbs.Index,
						RedactedData: cb.Data,
					})
				}
			case "server_tool_use", "mcp_tool_use",
				"web_search_tool_result", "web_fetch_tool_result",
				"code_execution_tool_result", "bash_code_execution_tool_result",
				"text_editor_code_execution_tool_result", "tool_search_tool_result", "mcp_tool_result":
				return emit(&mgv1.CanonicalStreamChunk{
					Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM,
					BlockIndex:     cbs.Index,
					ItemId:         cb.ID,
					NativeItemType: cb.Type,
					NativeItemJson: string(cbs.ContentBlock),
				})
			}

		case "content_block_delta":
			var cbd struct {
				Index uint32 `json:"index"`
				Delta struct {
					Type             string          `json:"type"`
					Text             string          `json:"text"`
					Thinking         string          `json:"thinking"`
					Signature        string          `json:"signature"`
					PartialJSON      string          `json:"partial_json"`
					Citation         json.RawMessage `json:"citation"`
					Content          string          `json:"content"`
					EncryptedContent string          `json:"encrypted_content"`
				} `json:"delta"`
			}
			if json.Unmarshal(trimmed, &cbd) != nil {
				return nil
			}
			switch cbd.Delta.Type {
			case "text_delta":
				if cbd.Delta.Text != "" {
					txt := llmwire.NormalizeLF(cbd.Delta.Text)
					if filterXMLTools {
						txt = xmlFilter.Feed(txt)
						if txt == "" {
							return nil
						}
					}
					return emit(&mgv1.CanonicalStreamChunk{
						Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
						BlockIndex: cbd.Index,
						TextDelta:  txt,
					})
				}
			case "thinking_delta", "signature_delta":
				if cbd.Delta.Thinking != "" || cbd.Delta.Signature != "" {
					return emit(&mgv1.CanonicalStreamChunk{
						Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
						BlockIndex:     cbd.Index,
						ThinkingDelta:  llmwire.NormalizeLF(cbd.Delta.Thinking),
						SignatureDelta: cbd.Delta.Signature,
					})
				}
			case "input_json_delta":
				if cbd.Delta.PartialJSON != "" && activeBlockType[cbd.Index] == "tool_use" {
					acc := activeToolsByIndex[cbd.Index]
					callID := ""
					if acc != nil {
						acc.SawDelta = true
						callID = acc.ID
					}
					return emit(&mgv1.CanonicalStreamChunk{
						Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
						BlockIndex:         cbd.Index,
						ToolCallId:         callID,
						ArgumentsJsonDelta: cbd.Delta.PartialJSON,
					})
				}
			case "citations_delta":
				if len(cbd.Delta.Citation) > 0 {
					return emit(&mgv1.CanonicalStreamChunk{
						Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION,
						BlockIndex:     cbd.Index,
						AnnotationJson: string(cbd.Delta.Citation),
					})
				}
			case "compaction_delta":
				return emit(&mgv1.CanonicalStreamChunk{
					Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION,
					BlockIndex:   cbd.Index,
					TextDelta:    cbd.Delta.Content,
					RedactedData: cbd.Delta.EncryptedContent,
				})
			}

		case "content_block_stop":
			var cbStop struct {
				Index uint32 `json:"index"`
			}
			if json.Unmarshal(trimmed, &cbStop) == nil {
				if acc := activeToolsByIndex[cbStop.Index]; acc != nil && !acc.SawDelta && acc.InitialInput != "" {
					acc.SawDelta = true
					return emit(&mgv1.CanonicalStreamChunk{
						Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
						BlockIndex:         cbStop.Index,
						ToolCallId:         acc.ID,
						ArgumentsJsonDelta: acc.InitialInput,
					})
				}
			}

		case "message_delta":
			var md struct {
				Delta struct {
					StopReason   string `json:"stop_reason"`
					StopSequence string `json:"stop_sequence"`
				} `json:"delta"`
				Usage json.RawMessage `json:"usage"`
			}
			if json.Unmarshal(trimmed, &md) == nil {
				if md.Delta.StopReason != "" {
					stopReason = mapAnthropicStopReason(md.Delta.StopReason)
				}
				stopSeq = md.Delta.StopSequence
				parseAnthropicUsageInto(md.Usage, &usage)
			}

		case "message_stop":
			sawMessageStop = true
			if filterXMLTools {
				if rem := xmlFilter.FlushVisible(); rem != "" {
					if err := emit(&mgv1.CanonicalStreamChunk{
						Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
						TextDelta: rem,
					}); err != nil {
						return err
					}
				}
				if len(activeToolsByIndex) == 0 {
					_, recovered := llmwire.RecoverTextToolCalls(xmlFilter.FullText(), canon.GetTools())
					for i, tc := range recovered {
						idx := uint32(100 + i)
						activeToolsByIndex[idx] = &anthStreamToolAcc{ID: tc.ID, Name: tc.Name, SawDelta: true}
						if err := emit(&mgv1.CanonicalStreamChunk{
							Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
							BlockIndex: idx,
							ToolCallId: tc.ID,
							ToolName:   tc.Name,
						}); err != nil {
							return err
						}
						if err := emit(&mgv1.CanonicalStreamChunk{
							Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
							BlockIndex:         idx,
							ToolCallId:         tc.ID,
							ArgumentsJsonDelta: tc.ArgumentsJSON,
						}); err != nil {
							return err
						}
					}
					if len(recovered) > 0 && stopReason == mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN {
						stopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE
					}
				}
			}
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:  mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE,
				Usage: &usage,
			}); err != nil {
				return err
			}
			return emit(&mgv1.CanonicalStreamChunk{
				Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP,
				StopReason:   stopReason,
				StopSequence: stopSeq,
			})

		case "error":
			var errEv struct {
				Error struct {
					Type    string `json:"type"`
					Message string `json:"message"`
				} `json:"error"`
			}
			_ = json.Unmarshal(trimmed, &errEv)
			msg := errEv.Error.Message
			if msg == "" {
				msg = string(trimmed)
			}
			if !sentStart {
				// The upstream answered 200 and streamed an `error` event: classified by its type, said to be in the body.
				return stream.Send(&mgv1.StreamUpstreamResponse{
					UpstreamError: llmwire.InBodyUpstreamError(errEv.Error.Type, "", msg, false),
				})
			}
			midStreamErr = fmt.Errorf("anthropic mid-stream %s: %s", errEv.Error.Type, msg)
			return midStreamErr
		}
		return nil
	})
	if sseErr != nil && !errors.Is(sseErr, midStreamErr) {
		if filterXMLTools {
			if rem := xmlFilter.FlushVisible(); rem != "" {
				_ = emit(&mgv1.CanonicalStreamChunk{
					Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
					TextDelta: rem,
				})
			}
		}
		_ = stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				Code:      "stream_interrupted",
				Message:   fmt.Sprintf("anthropic stream interrupted: %v", sseErr),
				Retryable: ctx.Err() == nil,
			},
		})
		if sentStart {
			return connect.NewError(connect.CodeUnavailable, fmt.Errorf("anthropic stream interrupted: %w", sseErr))
		}
		return nil
	}
	if midStreamErr != nil {
		_ = stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				Code:      "mid_stream_error",
				Message:   midStreamErr.Error(),
				Retryable: true,
			},
		})
		return connect.NewError(connect.CodeUnavailable, midStreamErr)
	}

	if !sawMessageStop {
		if filterXMLTools {
			if rem := xmlFilter.FlushVisible(); rem != "" {
				_ = emit(&mgv1.CanonicalStreamChunk{
					Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
					TextDelta: rem,
				})
			}
		}
		code := "stream_truncated"
		if !sentStart {
			code = "unexpected_eof"
		}
		cutErr := errors.New("anthropic stream cut: unexpected EOF before message_stop")
		_ = stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				Code:      code,
				Message:   cutErr.Error(),
				Retryable: true,
			},
		})
		return connect.NewError(connect.CodeUnavailable, cutErr)
	}

	return nil
}
