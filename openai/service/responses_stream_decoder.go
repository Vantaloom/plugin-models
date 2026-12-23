package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// upstreamEventError wraps a structured error event emitted inside SSE or WebSocket (`error` / `response.failed`).
// Upstream, when set, is the classified error as it goes to the gateway (llmwire.InBodyUpstreamError).
type upstreamEventError struct {
	Status       int
	Code         string
	Message      string
	RetryAfterMs uint32
	Retryable    bool
	Upstream     *mgv1.DialectUpstreamError
}

func (e *upstreamEventError) Error() string {
	if e.Upstream != nil {
		return e.Upstream.GetMessage()
	}
	if e.Code != "" {
		return e.Code + ": " + e.Message
	}
	return e.Message
}

func (e *upstreamEventError) dialectError() *mgv1.DialectUpstreamError {
	if e.Upstream != nil {
		return e.Upstream
	}
	return &mgv1.DialectUpstreamError{
		HttpStatus:   uint32(e.Status),
		Code:         e.Code,
		Message:      e.Message,
		Retryable:    e.Retryable,
		RetryAfterMs: e.RetryAfterMs,
	}
}

// errorCodeString reads an upstream `error.code`, which is a string on most upstreams and a number on some.
func errorCodeString(v any) string {
	switch c := v.(type) {
	case nil:
		return ""
	case string:
		return c
	default:
		return fmt.Sprint(c)
	}
}

// responsesDecoder decodes OpenAI `/v1/responses` JSON events identically across HTTP SSE, non-streaming JSON, and WebSocket frames.
type responsesDecoder struct {
	fallbackModel  string
	emit           func(ch *mgv1.CanonicalStreamChunk) error
	Yielded        bool
	SentStart      bool
	SentStop       bool
	ResponseID     string
	EffectiveModel string
	StopReason     mgv1.CanonicalStopReason
	IncompleteWhy  string

	toolAcc              llmwire.ToolCallAccumulator
	itemIDToOutIndex     map[string]int
	startedTools         map[int]bool
	missingPrefix        map[int]bool
	doneItems            map[int]json.RawMessage
	emittedRedacted      map[string]bool
	emittedNativeIdx     map[int]bool
	emittedCompactionIdx map[int]bool
	emittedReasoningText bool
	emittedTextDelta     bool
	emittedRefusalDelta  bool
	emittedAnnotations   bool
}

func newResponsesDecoder(fallbackModel string, emit func(ch *mgv1.CanonicalStreamChunk) error) *responsesDecoder {
	return &responsesDecoder{
		fallbackModel:        fallbackModel,
		emit:                 emit,
		StopReason:           mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN,
		itemIDToOutIndex:     make(map[string]int),
		startedTools:         make(map[int]bool),
		missingPrefix:        make(map[int]bool),
		doneItems:            make(map[int]json.RawMessage),
		emittedRedacted:      make(map[string]bool),
		emittedNativeIdx:     make(map[int]bool),
		emittedCompactionIdx: make(map[int]bool),
	}
}

func (d *responsesDecoder) ensureStarted(respID, model string) error {
	if respID != "" {
		d.ResponseID = respID
	}
	if model != "" {
		d.EffectiveModel = model
	}
	if d.SentStart {
		return nil
	}
	d.SentStart = true
	id := defaultIfEmpty(d.ResponseID, "resp_stream")
	m := defaultIfEmpty(d.EffectiveModel, d.fallbackModel)
	return d.emit(&mgv1.CanonicalStreamChunk{
		Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START,
		MessageId:  id,
		ResponseId: id,
		Model:      m,
	})
}

func (d *responsesDecoder) ProcessEvent(eventTypeHint string, rawData []byte) error {
	trimmed := bytes.TrimSpace(rawData)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("[DONE]")) {
		return nil
	}

	var ev struct {
		Type        string          `json:"type"`
		OutputIndex *int            `json:"output_index"`
		ItemID      string          `json:"item_id"`
		CallID      string          `json:"call_id"`
		Name        string          `json:"name"`
		Delta       string          `json:"delta"`
		Text        string          `json:"text"`
		Arguments   string          `json:"arguments"`
		Input       string          `json:"input"`
		Refusal     string          `json:"refusal"`
		Status      int             `json:"status"`
		Code        string          `json:"code"`
		Message     string          `json:"message"`
		Headers     map[string]any  `json:"headers"`
		Annotation  json.RawMessage `json:"annotation"`
		Item        json.RawMessage `json:"item"`
		Error       json.RawMessage `json:"error"`
		Response    json.RawMessage `json:"response"`
	}
	if err := json.Unmarshal(trimmed, &ev); err != nil {
		return nil
	}
	evType := defaultIfEmpty(ev.Type, eventTypeHint)

	switch evType {
	case "response.metadata", "codex.response.metadata":
		turnState := extractHeaderCaseInsensitive(ev.Headers, "x-codex-turn-state")
		effModel := extractHeaderCaseInsensitive(ev.Headers, "openai-model", "x-openai-model")
		if effModel != "" {
			d.EffectiveModel = effModel
		}
		if turnState != "" || effModel != "" {
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA,
				TurnStateToken: turnState,
				Model:          effModel,
			})
		}

	case "codex.rate_limits", "responsesapi.websocket_timing", "response.queued", "response.in_progress":
		return nil

	case "response.created":
		var rMeta struct {
			ID      string         `json:"id"`
			Model   string         `json:"model"`
			Headers map[string]any `json:"headers"`
		}
		_ = json.Unmarshal(ev.Response, &rMeta)
		m := rMeta.Model
		if hModel := extractHeaderCaseInsensitive(rMeta.Headers, "openai-model", "x-openai-model"); hModel != "" {
			m = hModel
		}
		return d.ensureStarted(rMeta.ID, m)

	case "response.output_item.added":
		outIdx := derefInt(ev.OutputIndex, 0)
		var item struct {
			ID        string `json:"id"`
			Type      string `json:"type"`
			CallID    string `json:"call_id"`
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
			Phase     string `json:"phase"`
		}
		if json.Unmarshal(ev.Item, &item) == nil {
			if item.ID != "" {
				d.itemIDToOutIndex[item.ID] = outIdx
			}
			if item.Type == "function_call" || item.Type == "custom_tool_call" {
				if err := d.ensureStarted("", ""); err != nil {
					return err
				}
				isCustom := item.Type == "custom_tool_call"
				callID := defaultIfEmpty(item.CallID, item.ID)
				d.toolAcc.MergeDelta(outIdx, callID, item.ID, item.Name, "", isCustom, "", "")
				if !d.startedTools[outIdx] && item.Name != "" {
					d.startedTools[outIdx] = true
					d.Yielded = true
					return d.emit(&mgv1.CanonicalStreamChunk{
						Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
						BlockIndex:       uint32(outIdx),
						ToolCallId:       callID,
						ItemId:           item.ID,
						ToolName:         item.Name,
						ToolNamespace:    item.Namespace,
						IsCustomFreeform: isCustom,
					})
				}
			}
		}

	case "response.output_text.delta":
		if ev.Delta != "" {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			d.emittedTextDelta = true
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
				ItemId:    ev.ItemID,
				TextDelta: llmwire.NormalizeLF(ev.Delta),
			})
		}

	case "response.output_text.annotation.added":
		if len(ev.Annotation) > 0 {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			d.emittedAnnotations = true
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION,
				ItemId:         ev.ItemID,
				AnnotationJson: string(ev.Annotation),
			})
		}

	case "response.refusal.delta":
		if ev.Delta != "" {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			d.emittedRefusalDelta = true
			d.StopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA,
				ItemId:       ev.ItemID,
				RefusalDelta: llmwire.NormalizeLF(ev.Delta),
			})
		}

	case "response.reasoning_summary_text.delta", "response.reasoning_text.delta":
		if ev.Delta != "" {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			d.emittedReasoningText = true
			norm := llmwire.NormalizeLF(ev.Delta)
			ch := &mgv1.CanonicalStreamChunk{
				Kind:          mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
				ItemId:        ev.ItemID,
				ThinkingDelta: norm,
			}
			if evType == "response.reasoning_summary_text.delta" {
				ch.SummaryTextDelta = norm
			}
			return d.emit(ch)
		}

	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta", "response.mcp_call_arguments.delta":
		if ev.Delta != "" {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			outIdx := d.resolveOutIndex(ev.OutputIndex, ev.ItemID)
			isCustom := evType == "response.custom_tool_call_input.delta"
			// Some relays omit the first argument fragment. A streamed suffix
			// cannot be retracted. Wait for the authoritative object in done.
			s := d.toolAcc.MergeDelta(outIdx, ev.CallID, ev.ItemID, ev.Name, "", isCustom, "", "")
			if s.Completed || d.missingPrefix[outIdx] {
				return nil
			}
			if !isCustom && !s.IsCustomFreeform && s.ArgsBuf.Len() == 0 {
				first := strings.TrimSpace(ev.Delta)
				if first == "" {
					return nil
				}
				if first[0] != '{' {
					d.missingPrefix[outIdx] = true
					return nil
				}
			}
			d.toolAcc.MergeDelta(outIdx, ev.CallID, ev.ItemID, ev.Name, ev.Delta, isCustom, "", "")
			if !d.startedTools[outIdx] && s.Name != "" {
				d.startedTools[outIdx] = true
				d.Yielded = true
				if err := d.emit(&mgv1.CanonicalStreamChunk{
					Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
					BlockIndex:       uint32(outIdx),
					ToolCallId:       defaultIfEmpty(s.ID, s.ItemID),
					ItemId:           s.ItemID,
					ToolName:         s.Name,
					IsCustomFreeform: s.IsCustomFreeform,
				}); err != nil {
					return err
				}
			}
			d.Yielded = true
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
				BlockIndex:         uint32(outIdx),
				ToolCallId:         defaultIfEmpty(s.ID, ev.CallID),
				ItemId:             ev.ItemID,
				ArgumentsJsonDelta: ev.Delta,
				IsCustomFreeform:   isCustom,
			})
		}

	case "response.function_call_arguments.done", "response.custom_tool_call_input.done", "response.mcp_call_arguments.done":
		outIdx := d.resolveOutIndex(ev.OutputIndex, ev.ItemID)
		isCustom := evType == "response.custom_tool_call_input.done"
		fullArgs := ev.Arguments
		if isCustom {
			fullArgs = ev.Input
		}
		if !d.acceptFinalArgs(outIdx, fullArgs) {
			return nil
		}
		s, missingSuffix := d.toolAcc.CompleteAt(outIdx, ev.CallID, ev.ItemID, ev.Name, fullArgs, isCustom)
		if !d.startedTools[outIdx] && s.Name != "" {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.startedTools[outIdx] = true
			d.Yielded = true
			if err := d.emit(&mgv1.CanonicalStreamChunk{
				Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
				BlockIndex:       uint32(outIdx),
				ToolCallId:       defaultIfEmpty(s.ID, s.ItemID),
				ItemId:           s.ItemID,
				ToolName:         s.Name,
				IsCustomFreeform: s.IsCustomFreeform,
			}); err != nil {
				return err
			}
		}
		if missingSuffix != "" {
			d.Yielded = true
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
				BlockIndex:         uint32(outIdx),
				ToolCallId:         defaultIfEmpty(s.ID, ev.CallID),
				ItemId:             ev.ItemID,
				ArgumentsJsonDelta: missingSuffix,
				IsCustomFreeform:   isCustom,
			})
		}

	case "response.audio.delta", "response.audio_transcript.delta":
		if ev.Delta != "" {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			ch := &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_AUDIO_DELTA}
			if evType == "response.audio.delta" {
				ch.AudioDataB64 = ev.Delta
			} else {
				ch.AudioTranscriptDelta = ev.Delta
			}
			return d.emit(ch)
		}

	case "response.output_item.done":
		outIdx := derefInt(ev.OutputIndex, len(d.doneItems))
		if len(ev.Item) > 0 {
			d.doneItems[outIdx] = ev.Item
			return d.processFinalizedOutputItem(outIdx, ev.Item)
		}

	case "response.completed", "response.incomplete":
		return d.handleTerminalResponse(evType, ev.Response)

	case "response.failed":
		return d.parseFailedResponseError(ev.Response)

	case "error":
		return d.parseErrorFrame(ev.Status, ev.Code, ev.Message, ev.Headers, ev.Error)
	}
	return nil
}

func (d *responsesDecoder) acceptFinalArgs(index int, args string) bool {
	if !d.missingPrefix[index] {
		return true
	}
	if !strings.HasPrefix(strings.TrimSpace(args), "{") || !json.Valid([]byte(args)) {
		return false
	}
	delete(d.missingPrefix, index)
	return true
}

func (d *responsesDecoder) processFinalizedOutputItem(outIdx int, rawItem json.RawMessage) error {
	var item struct {
		ID               string          `json:"id"`
		Type             string          `json:"type"`
		CallID           string          `json:"call_id"`
		Name             string          `json:"name"`
		Namespace        string          `json:"namespace"`
		Arguments        string          `json:"arguments"`
		Input            string          `json:"input"`
		EncryptedContent string          `json:"encrypted_content"`
		Phase            string          `json:"phase"`
		Content          json.RawMessage `json:"content"`
		Summary          []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"summary"`
	}
	if json.Unmarshal(rawItem, &item) != nil {
		return nil
	}

	switch item.Type {
	case "reasoning":
		if !d.emittedReasoningText {
			var sumBuf strings.Builder
			for _, s := range item.Summary {
				if s.Text != "" {
					if sumBuf.Len() > 0 {
						sumBuf.WriteByte('\n')
					}
					sumBuf.WriteString(s.Text)
				}
			}
			if sumBuf.Len() == 0 && len(item.Content) > 0 {
				var rParts []struct {
					Text string `json:"text"`
				}
				if json.Unmarshal(item.Content, &rParts) == nil {
					for _, rp := range rParts {
						sumBuf.WriteString(rp.Text)
					}
				}
			}
			if sumBuf.Len() > 0 {
				if err := d.ensureStarted("", ""); err != nil {
					return err
				}
				d.Yielded = true
				d.emittedReasoningText = true
				norm := llmwire.NormalizeLF(sumBuf.String())
				if err := d.emit(&mgv1.CanonicalStreamChunk{
					Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
					BlockIndex:       uint32(outIdx),
					ItemId:           item.ID,
					ThinkingDelta:    norm,
					SummaryTextDelta: norm,
				}); err != nil {
					return err
				}
			}
		}
		if item.EncryptedContent != "" && !d.emittedRedacted[item.ID+":"+item.EncryptedContent] {
			d.emittedRedacted[item.ID+":"+item.EncryptedContent] = true
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING,
				BlockIndex:   uint32(outIdx),
				ItemId:       item.ID,
				RedactedData: item.EncryptedContent,
			})
		}

	case "function_call", "custom_tool_call":
		isCustom := item.Type == "custom_tool_call"
		fullArgs := item.Arguments
		if isCustom {
			fullArgs = item.Input
		}
		callID := defaultIfEmpty(item.CallID, item.ID)
		if !d.acceptFinalArgs(outIdx, fullArgs) {
			return nil
		}
		s, missingSuffix := d.toolAcc.CompleteAt(outIdx, callID, item.ID, item.Name, fullArgs, isCustom)
		if !d.startedTools[outIdx] && s.Name != "" {
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.startedTools[outIdx] = true
			d.Yielded = true
			if err := d.emit(&mgv1.CanonicalStreamChunk{
				Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
				BlockIndex:       uint32(outIdx),
				ToolCallId:       callID,
				ItemId:           item.ID,
				ToolName:         s.Name,
				ToolNamespace:    item.Namespace,
				IsCustomFreeform: isCustom,
			}); err != nil {
				return err
			}
		}
		if missingSuffix != "" {
			d.Yielded = true
			if err := d.emit(&mgv1.CanonicalStreamChunk{
				Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
				BlockIndex:         uint32(outIdx),
				ToolCallId:         callID,
				ItemId:             item.ID,
				ArgumentsJsonDelta: missingSuffix,
				IsCustomFreeform:   isCustom,
			}); err != nil {
				return err
			}
		}

	case "compaction":
		if item.EncryptedContent != "" && !d.emittedCompactionIdx[outIdx] {
			d.emittedCompactionIdx[outIdx] = true
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION,
				BlockIndex:   uint32(outIdx),
				ItemId:       item.ID,
				RedactedData: item.EncryptedContent,
			})
		}

	case "message":
		if len(item.Content) > 0 {
			var parts []struct {
				Type        string            `json:"type"`
				Text        string            `json:"text"`
				Refusal     string            `json:"refusal"`
				Annotations []json.RawMessage `json:"annotations"`
			}
			if json.Unmarshal(item.Content, &parts) == nil {
				wantText := !d.emittedTextDelta
				wantRefusal := !d.emittedRefusalDelta
				wantAnns := !d.emittedAnnotations
				for _, p := range parts {
					if wantText && p.Text != "" {
						if err := d.ensureStarted("", ""); err != nil {
							return err
						}
						d.Yielded = true
						d.emittedTextDelta = true
						if err := d.emit(&mgv1.CanonicalStreamChunk{
							Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
							ItemId:    item.ID,
							TextDelta: llmwire.NormalizeLF(p.Text),
							Phase:     item.Phase,
						}); err != nil {
							return err
						}
					}
					if wantRefusal && (p.Type == "refusal" || p.Refusal != "") && p.Refusal != "" {
						if err := d.ensureStarted("", ""); err != nil {
							return err
						}
						d.Yielded = true
						d.emittedRefusalDelta = true
						d.StopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL
						if err := d.emit(&mgv1.CanonicalStreamChunk{
							Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA,
							ItemId:       item.ID,
							RefusalDelta: llmwire.NormalizeLF(p.Refusal),
						}); err != nil {
							return err
						}
					}
					if wantAnns && len(p.Annotations) > 0 {
						if err := d.ensureStarted("", ""); err != nil {
							return err
						}
						d.Yielded = true
						d.emittedAnnotations = true
						for _, ann := range p.Annotations {
							if len(ann) > 0 {
								if err := d.emit(&mgv1.CanonicalStreamChunk{
									Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION,
									ItemId:         item.ID,
									AnnotationJson: string(ann),
								}); err != nil {
									return err
								}
							}
						}
					}
				}
			}
		}

	default:
		// Server-executed native items (`web_search_call`, `image_generation_call` base64 outputs, `mcp_call`, `code_interpreter_call`, etc.)
		if item.Type != "" && !d.emittedNativeIdx[outIdx] {
			d.emittedNativeIdx[outIdx] = true
			if err := d.ensureStarted("", ""); err != nil {
				return err
			}
			d.Yielded = true
			return d.emit(&mgv1.CanonicalStreamChunk{
				Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM,
				BlockIndex:     uint32(outIdx),
				ItemId:         item.ID,
				NativeItemType: item.Type,
				NativeItemJson: string(rawItem),
			})
		}
	}
	return nil
}

func (d *responsesDecoder) handleTerminalResponse(evType string, rawResp json.RawMessage) error {
	var r struct {
		ID                string `json:"id"`
		Model             string `json:"model"`
		Status            string `json:"status"`
		IncompleteDetails *struct {
			Reason string `json:"reason"`
		} `json:"incomplete_details"`
		Output []json.RawMessage `json:"output"`
		Usage  *struct {
			InputTokens        uint64 `json:"input_tokens"`
			OutputTokens       uint64 `json:"output_tokens"`
			InputTokensDetails *struct {
				CachedTokens     uint64 `json:"cached_tokens"`
				CacheWriteTokens uint64 `json:"cache_write_tokens"`
			} `json:"input_tokens_details"`
			OutputTokensDetails *struct {
				ReasoningTokens uint64 `json:"reasoning_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(rawResp, &r); err != nil {
		return &upstreamEventError{Upstream: llmwire.StatusUpstreamError(502, "invalid_response",
			fmt.Sprintf("上游的 %s 事件不是合法 JSON / upstream %s event is not valid JSON: %v (%s)", evType, evType, err, llmwire.BodyPreview(rawResp)), d.Yielded)}
	}
	if len(r.Output) == 0 && len(d.doneItems) == 0 && r.Usage == nil && !d.Yielded {
		// Nothing streamed, nothing in the final response, no usage: an upstream fault, not an empty success.
		return &upstreamEventError{Upstream: llmwire.StatusUpstreamError(502, "empty_response",
			"上游返回了空的 Response（没有任何输出，也没有用量）/ upstream returned an empty Response (no output, no usage)", false)}
	}
	if err := d.ensureStarted(r.ID, r.Model); err != nil {
		return err
	}

	items := r.Output
	if len(items) == 0 && len(d.doneItems) > 0 {
		indices := make([]int, 0, len(d.doneItems))
		for idx := range d.doneItems {
			indices = append(indices, idx)
		}
		sort.Ints(indices)
		for _, idx := range indices {
			items = append(items, d.doneItems[idx])
		}
	}
	for idx, rawItem := range items {
		if err := d.processFinalizedOutputItem(idx, rawItem); err != nil {
			return err
		}
	}

	if len(d.missingPrefix) > 0 {
		return errors.New("上游缺少工具参数开头，结束时没有返回完整 JSON。请重试或检查渠道的 Responses 流式输出。")
	}

	if r.Usage != nil {
		var cached, cacheWrite, reasonTok uint64
		if r.Usage.InputTokensDetails != nil {
			cached = r.Usage.InputTokensDetails.CachedTokens
			cacheWrite = r.Usage.InputTokensDetails.CacheWriteTokens
		}
		if r.Usage.OutputTokensDetails != nil {
			reasonTok = r.Usage.OutputTokensDetails.ReasoningTokens
		}
		inputTok, promptTok := llmwire.OpenAIUsage(r.Usage.InputTokens, cached, cacheWrite)
		if err := d.emit(&mgv1.CanonicalStreamChunk{
			Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE,
			Usage: &mgv1.CanonicalUsage{
				InputTokens:      inputTok,
				PromptTokens:     promptTok,
				OutputTokens:     r.Usage.OutputTokens,
				CacheReadTokens:  cached,
				CacheWriteTokens: cacheWrite,
				ReasoningTokens:  reasonTok,
			},
		}); err != nil {
			return err
		}
	}

	sr := d.StopReason
	incReason := ""
	if evType == "response.incomplete" || r.Status == "incomplete" {
		if r.IncompleteDetails != nil {
			incReason = r.IncompleteDetails.Reason
		}
		switch incReason {
		case "max_output_tokens":
			sr = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS
		case "content_filter":
			sr = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_CONTENT_FILTER
		case "interrupted":
			sr = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_INTERRUPTED
		case "steered":
			sr = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_STEERED
		default:
			sr = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS
		}
	} else if len(d.startedTools) > 0 && sr == mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN {
		sr = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE
	}

	d.SentStop = true
	d.Yielded = true
	return d.emit(&mgv1.CanonicalStreamChunk{
		Kind:             mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP,
		ResponseId:       d.ResponseID,
		StopReason:       sr,
		IncompleteReason: incReason,
	})
}

func (d *responsesDecoder) parseFailedResponseError(rawResp json.RawMessage) error {
	var r struct {
		Error *struct {
			Type    string `json:"type"`
			Code    any    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	_ = json.Unmarshal(rawResp, &r)
	code := "response_failed"
	msg := "upstream response.failed"
	if r.Error != nil {
		code = defaultIfEmpty(errorCodeString(r.Error.Code), defaultIfEmpty(r.Error.Type, code))
		msg = defaultIfEmpty(r.Error.Message, msg)
	}
	// The upstream answered 200 and failed the response in the body: classified by its code (context_length_exceeded,
	// invalid_prompt, rate_limit_exceeded, server_error…), not stamped 502.
	return &upstreamEventError{Upstream: llmwire.InBodyUpstreamError("", code, msg, d.Yielded)}
}

func (d *responsesDecoder) parseErrorFrame(status int, flatCode, flatMsg string, hdrs map[string]any, rawNested json.RawMessage) error {
	code := flatCode
	msg := flatMsg
	var nested struct {
		Type    string         `json:"type"`
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Headers map[string]any `json:"headers"`
	}
	if len(rawNested) > 0 && json.Unmarshal(rawNested, &nested) == nil {
		if nested.Code != "" {
			code = nested.Code
		} else if code == "" && nested.Type != "" {
			code = nested.Type
		}
		if nested.Message != "" {
			msg = nested.Message
		}
		if len(hdrs) == 0 {
			hdrs = nested.Headers
		}
	}
	code = defaultIfEmpty(code, "upstream_error")
	msg = defaultIfEmpty(msg, code)
	httpHeader := make(http.Header)
	if ra := extractHeaderCaseInsensitive(hdrs, "retry-after"); ra != "" {
		httpHeader.Set("Retry-After", ra)
	}
	if rams := extractHeaderCaseInsensitive(hdrs, "retry-after-ms"); rams != "" {
		httpHeader.Set("Retry-After-Ms", rams)
	}
	var upErr *mgv1.DialectUpstreamError
	if status == 0 {
		// An `error` event without its own status: the upstream answered 200 (or upgraded) and reported in-band.
		upErr = llmwire.InBodyUpstreamError("", code, msg, d.Yielded)
	} else {
		upErr = llmwire.StatusUpstreamError(status, code, msg, d.Yielded)
	}
	upErr.RetryAfterMs = llmwire.ParseRetryAfterMs(httpHeader)
	return &upstreamEventError{Upstream: upErr}
}

func (d *responsesDecoder) resolveOutIndex(explicit *int, itemID string) int {
	if explicit != nil {
		return *explicit
	}
	if itemID != "" {
		if idx, ok := d.itemIDToOutIndex[itemID]; ok {
			return idx
		}
	}
	return 0
}

func derefInt(p *int, def int) int {
	if p != nil {
		return *p
	}
	return def
}

func extractHeaderCaseInsensitive(hdrs map[string]any, names ...string) string {
	if len(hdrs) == 0 {
		return ""
	}
	for k, v := range hdrs {
		for _, want := range names {
			if strings.EqualFold(k, want) {
				switch tv := v.(type) {
				case string:
					return strings.TrimSpace(tv)
				case []any:
					if len(tv) > 0 {
						if s, ok := tv[0].(string); ok {
							return strings.TrimSpace(s)
						}
					}
				}
			}
		}
	}
	return ""
}

// streamResponsesHTTP executes `POST .../responses` over HTTP SSE / JSON with inline 400 self-healing & multi-key rotation.
func (h *Handler) streamResponsesHTTP(
	ctx context.Context,
	target *mgv1.DialectUpstreamTarget,
	canon *mgv1.CanonicalGenerateRequest,
	model string,
	vendor VendorKind,
	emit func(ch *mgv1.CanonicalStreamChunk) error,
	emitErr func(upErr *mgv1.DialectUpstreamError) error,
) error {
	endpoint := resolveResponsesHTTPURL(target.GetBaseUrl(), vendor, "", target)
	routeKey := defaultIfEmpty(target.GetRouteId(), endpoint)
	keys := collectTargetKeys(target)

	var resp *http.Response
	healedOnce := false

	for keyIdx := 0; keyIdx < len(keys); keyIdx++ {
		apiKey := keys[keyIdx]
		quirks := llmwire.DefaultLearner.Snapshot(routeKey, model).WithModelTraits(target.GetModelTraits())
		payloadMap, err := buildResponsesPayload(canon, target, model, vendor, quirks, false, false, false)
		if err != nil {
			return connect.NewError(connect.CodeInvalidArgument, err)
		}
		payloadBytes, err := json.Marshal(payloadMap)
		if err != nil {
			return connect.NewError(connect.CodeInternal, err)
		}

		httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payloadBytes))
		if err != nil {
			return connect.NewError(connect.CodeInternal, err)
		}
		httpReq.Header.Set("Content-Type", "application/json")
		if target.GetDisableStreaming() {
			httpReq.Header.Set("Accept", "application/json")
		} else {
			httpReq.Header.Set("Accept", "text/event-stream")
		}
		applyResponsesHeaders(httpReq.Header, target, apiKey, vendor, false)

		r, doErr := h.clientFor(target).Do(httpReq)
		if doErr != nil {
			return emitErr(&mgv1.DialectUpstreamError{
				Code:      "transport_error",
				Message:   doErr.Error(),
				Retryable: ctx.Err() == nil,
			})
		}
		if r.StatusCode >= 200 && r.StatusCode < 300 {
			resp = r
			break
		}
		errBody := llmwire.ReadBoundedErrorBody(r.Body)
		_ = r.Body.Close()

		if r.StatusCode == http.StatusBadRequest && canon.GetPreviousResponseId() != "" && strings.Contains(errBody, "previous_response_not_found") {
			// Surfaced as is: retrying without previous_response_id would silently drop the context the client left out.
			return emitErr(previousResponseNotFoundError(canon.GetPreviousResponseId(), errBody))
		}

		if (r.StatusCode == http.StatusBadRequest || r.StatusCode == http.StatusUnprocessableEntity) &&
			!healedOnce && llmwire.DefaultLearner.LearnFromHTTP400(routeKey, model, errBody) {
			healedOnce = true
			keyIdx--
			continue
		}

		if r.StatusCode == http.StatusTooManyRequests {
			h.counts.limitProbes(target, vendor, apiKey, llmwire.ParseRetryAfterMs(r.Header))
		}
		if (r.StatusCode == 401 || r.StatusCode == 403 || r.StatusCode == 429) && keyIdx+1 < len(keys) {
			continue
		}

		return emitErr(llmwire.HTTPErrorUpstreamError(r.StatusCode, errBody, llmwire.ParseRetryAfterMs(r.Header)))
	}
	defer resp.Body.Close()

	turnState := strings.TrimSpace(resp.Header.Get("x-codex-turn-state"))
	srvModel := strings.TrimSpace(resp.Header.Get("openai-model"))
	if turnState != "" || srvModel != "" {
		if err := emit(&mgv1.CanonicalStreamChunk{
			Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA,
			TurnStateToken: turnState,
			Model:          srvModel,
		}); err != nil {
			return err
		}
	}

	dec := newResponsesDecoder(model, emit)
	// What the body holds decides how it is read, not Content-Type: relays label SSE as JSON and the other way round.
	br, format, preview, sniffErr := llmwire.SniffResponseBody(resp)
	if sniffErr != nil {
		return emitErr(&mgv1.DialectUpstreamError{
			HttpStatus: 502,
			Code:       "transport_error",
			Message:    "reading the upstream response failed / 读上游回复失败: " + sniffErr.Error(),
			Retryable:  ctx.Err() == nil,
		})
	}
	switch format {
	case llmwire.BodyEmpty:
		return emitErr(llmwire.StatusUpstreamError(502, "empty_response", "上游返回了空的回复体 / upstream returned an empty body (HTTP 200)", false))
	case llmwire.BodyUnknown:
		return emitErr(llmwire.StatusUpstreamError(502, "unreadable_response",
			"上游回复既不是 JSON 也不是 SSE / upstream body is neither JSON nor SSE: "+preview, false))
	case llmwire.BodyJSON:
		rawJSON, rErr := io.ReadAll(io.LimitReader(br, 32<<20))
		if rErr != nil {
			return emitErr(&mgv1.DialectUpstreamError{
				HttpStatus: 502,
				Code:       "transport_error",
				Message:    rErr.Error(),
				Retryable:  true,
			})
		}
		if upErr := dec.decodeJSONResponse(rawJSON); upErr != nil {
			return emitErr(upErr)
		}
		return nil
	}

	sseErr := llmwire.ReadSSEStream(br, 0, func(evType string, data []byte) error {
		return dec.ProcessEvent(evType, data)
	})
	if sseErr != nil {
		if ctx.Err() != nil {
			return sseErr
		}
		var evErr *upstreamEventError
		if errors.As(sseErr, &evErr) {
			return emitErr(evErr.dialectError())
		}
		return emitErr(&mgv1.DialectUpstreamError{
			HttpStatus: 502,
			Code:       "stream_interrupted",
			Message:    "upstream responses SSE stream disconnected mid-output: " + sseErr.Error(),
			Retryable:  !dec.Yielded,
		})
	}

	if !dec.SentStop {
		return emitErr(&mgv1.DialectUpstreamError{
			HttpStatus: 502,
			Code:       "stream_truncated",
			Message:    "upstream responses SSE stream closed prematurely before response.completed",
			Retryable:  !dec.Yielded,
		})
	}
	return nil
}

// decodeJSONResponse reads a non-streaming Responses body. It must be a Response object: an error object or a failed
// response is the upstream's error, anything else (a wrapper such as {"data":…}, a Response with no output and no
// usage) is reported instead of being passed off as an empty success.
func (d *responsesDecoder) decodeJSONResponse(raw []byte) *mgv1.DialectUpstreamError {
	var env struct {
		Object string            `json:"object"`
		ID     string            `json:"id"`
		Status string            `json:"status"`
		Error  json.RawMessage   `json:"error"`
		Output []json.RawMessage `json:"output"`
		Usage  json.RawMessage   `json:"usage"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return llmwire.StatusUpstreamError(502, "invalid_json",
			fmt.Sprintf("上游回复不是合法 JSON / upstream body is not valid JSON: %v (body: %s)", err, llmwire.BodyPreview(raw)), false)
	}
	if env.Status == "failed" || (len(env.Error) > 0 && string(bytes.TrimSpace(env.Error)) != "null") {
		var evErr *upstreamEventError
		if errors.As(d.parseFailedResponseError(raw), &evErr) {
			return evErr.dialectError()
		}
	}
	if env.Output == nil && env.Status == "" && env.Object != "response" {
		return llmwire.StatusUpstreamError(502, "unreadable_response",
			"上游返回的 JSON 不是 Response 对象 / upstream JSON is not a Response object: "+llmwire.BodyPreview(raw), false)
	}
	usage := bytes.TrimSpace(env.Usage)
	if len(env.Output) == 0 && (len(usage) == 0 || string(usage) == "null") {
		return llmwire.StatusUpstreamError(502, "empty_response",
			"上游返回了空的 Response（没有任何输出，也没有用量）/ upstream returned an empty Response (no output, no usage): "+llmwire.BodyPreview(raw), false)
	}
	evType := "response.completed"
	if env.Status == "incomplete" {
		evType = "response.incomplete"
	}
	if err := d.handleTerminalResponse(evType, raw); err != nil {
		var evErr *upstreamEventError
		if errors.As(err, &evErr) {
			return evErr.dialectError()
		}
		return llmwire.StatusUpstreamError(502, "invalid_response", err.Error(), d.Yielded)
	}
	return nil
}

// previousResponseNotFoundError: the upstream no longer has the response the client chained onto. Not retried without
// previous_response_id — a client that sent only the new input would silently lose the conversation.
func previousResponseNotFoundError(prevID, body string) *mgv1.DialectUpstreamError {
	return &mgv1.DialectUpstreamError{
		HttpStatus: 400,
		Code:       "previous_response_not_found",
		Message: fmt.Sprintf("上游找不到 previous_response_id %q 指向的回复，请不带它重发完整对话 / "+
			"upstream has no response %q for previous_response_id; resend the full conversation without it: %s", prevID, prevID, body),
	}
}
