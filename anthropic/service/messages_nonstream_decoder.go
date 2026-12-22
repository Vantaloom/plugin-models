package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func decodeNonStreamingAnthropicUpstream(
	resp *http.Response,
	fallbackModel string,
	canon *mgv1.CanonicalGenerateRequest,
	stream *connect.ServerStream[mgv1.StreamUpstreamResponse],
) error {
	raw, err := llmwire.ReadHTTPBodyBounded(resp, 32<<20)
	if err != nil {
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				Code:      "stream_interrupted",
				Message:   fmt.Sprintf("failed reading non-streaming anthropic response: %v", err),
				Retryable: true,
			},
		})
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				Code:      "empty_response",
				Message:   "upstream returned an empty HTTP 200 JSON body",
				Retryable: true,
			},
		})
	}

	var parsed struct {
		ID           string            `json:"id"`
		Type         string            `json:"type"`
		Model        string            `json:"model"`
		StopReason   string            `json:"stop_reason"`
		StopSequence string            `json:"stop_sequence"`
		Content      []json.RawMessage `json:"content"`
		Usage        json.RawMessage   `json:"usage"`
		Error        *struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if uErr := json.Unmarshal(trimmed, &parsed); uErr != nil {
		return stream.Send(&mgv1.StreamUpstreamResponse{
			UpstreamError: &mgv1.DialectUpstreamError{
				Code:      "invalid_json",
				Message:   fmt.Sprintf("invalid JSON from non-streaming anthropic upstream: %v (body: %s)", uErr, string(trimmed[:min(len(trimmed), 512)])),
				Retryable: false,
			},
		})
	}
	if parsed.Type == "error" || (parsed.Error != nil && (parsed.Error.Message != "" || parsed.Error.Type != "")) {
		code := "upstream_error"
		msg := string(trimmed)
		if parsed.Error != nil {
			if parsed.Error.Type != "" {
				code = parsed.Error.Type
			}
			if parsed.Error.Message != "" {
				msg = parsed.Error.Message
			}
		}
		// HTTP 200 with an error object: classified by its type, said to be in the body.
		return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: llmwire.InBodyUpstreamError(code, "", msg, false)})
	}

	emit := func(ch *mgv1.CanonicalStreamChunk) error {
		return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: ch})
	}

	mName := strings.TrimSpace(parsed.Model)
	if mName == "" {
		mName = fallbackModel
	}
	msgID := strings.TrimSpace(parsed.ID)
	if msgID == "" {
		msgID = "msg_nonstream"
	}
	if err := emit(&mgv1.CanonicalStreamChunk{
		Kind:      mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START,
		MessageId: msgID,
		Model:     mName,
	}); err != nil {
		return err
	}

	stopReason := mapAnthropicStopReason(parsed.StopReason)
	hasToolUse := false

	for idx, rawBlk := range parsed.Content {
		var blk struct {
			Type             string            `json:"type"`
			ID               string            `json:"id"`
			Name             string            `json:"name"`
			Text             string            `json:"text"`
			Thinking         string            `json:"thinking"`
			Signature        string            `json:"signature"`
			Data             string            `json:"data"`
			Content          string            `json:"content"`
			EncryptedContent string            `json:"encrypted_content"`
			Input            json.RawMessage   `json:"input"`
			Citations        []json.RawMessage `json:"citations"`
		}
		if json.Unmarshal(rawBlk, &blk) != nil {
			continue
		}
		bIdx := uint32(idx)
		switch blk.Type {
		case "thinking":
			if blk.Thinking != "" || blk.Signature != "" {
				if err := emit(&mgv1.CanonicalStreamChunk{
					Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA,
					BlockIndex:     bIdx,
					ThinkingDelta:  llmwire.NormalizeLF(blk.Thinking),
					SignatureDelta: blk.Signature,
				}); err != nil {
					return err
				}
			}
		case "redacted_thinking":
			if blk.Data != "" {
				if err := emit(&mgv1.CanonicalStreamChunk{
					Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING,
					BlockIndex:   bIdx,
					RedactedData: blk.Data,
				}); err != nil {
					return err
				}
			}
		case "text":
			txt := llmwire.NormalizeLF(blk.Text)
			if len(canon.GetTools()) > 0 && strings.Contains(txt, "<") {
				cleaned, recovered := llmwire.RecoverTextToolCalls(txt, canon.GetTools())
				if len(recovered) > 0 {
					hasToolUse = true
					if cleaned != "" {
						if err := emit(&mgv1.CanonicalStreamChunk{
							Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
							BlockIndex: bIdx,
							TextDelta:  cleaned,
						}); err != nil {
							return err
						}
					}
					for tIdx, tc := range recovered {
						tcBlock := uint32(100 + tIdx)
						if err := emit(&mgv1.CanonicalStreamChunk{
							Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
							BlockIndex: tcBlock,
							ToolCallId: tc.ID,
							ToolName:   tc.Name,
						}); err != nil {
							return err
						}
						if err := emit(&mgv1.CanonicalStreamChunk{
							Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
							BlockIndex:         tcBlock,
							ToolCallId:         tc.ID,
							ArgumentsJsonDelta: tc.ArgumentsJSON,
						}); err != nil {
							return err
						}
					}
					continue
				}
			}
			if txt != "" {
				if stopReason == mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL {
					if err := emit(&mgv1.CanonicalStreamChunk{
						Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA,
						BlockIndex:   bIdx,
						RefusalDelta: txt,
					}); err != nil {
						return err
					}
				} else {
					if err := emit(&mgv1.CanonicalStreamChunk{
						Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA,
						BlockIndex: bIdx,
						TextDelta:  txt,
					}); err != nil {
						return err
					}
				}
			}
			for _, cit := range blk.Citations {
				if len(cit) > 0 {
					if err := emit(&mgv1.CanonicalStreamChunk{
						Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION,
						BlockIndex:     bIdx,
						AnnotationJson: string(cit),
					}); err != nil {
						return err
					}
				}
			}
		case "tool_use":
			hasToolUse = true
			callID := strings.TrimSpace(blk.ID)
			if callID == "" {
				callID = fmt.Sprintf("toolu_nonstream_%d", idx)
			}
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:       mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
				BlockIndex: bIdx,
				ToolCallId: callID,
				ToolName:   blk.Name,
			}); err != nil {
				return err
			}
			args := strings.TrimSpace(string(blk.Input))
			if args == "" || args == "null" {
				args = "{}"
			}
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
				BlockIndex:         bIdx,
				ToolCallId:         callID,
				ArgumentsJsonDelta: args,
			}); err != nil {
				return err
			}
		case "compaction":
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION,
				BlockIndex:   bIdx,
				TextDelta:    blk.Content,
				RedactedData: blk.EncryptedContent,
			}); err != nil {
				return err
			}
		default:
			if blk.Type != "" {
				if err := emit(&mgv1.CanonicalStreamChunk{
					Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM,
					BlockIndex:     bIdx,
					ItemId:         blk.ID,
					NativeItemType: blk.Type,
					NativeItemJson: string(rawBlk),
				}); err != nil {
					return err
				}
			}
		}
	}

	var usage mgv1.CanonicalUsage
	parseAnthropicUsageInto(parsed.Usage, &usage)
	if err := emit(&mgv1.CanonicalStreamChunk{
		Kind:  mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE,
		Usage: &usage,
	}); err != nil {
		return err
	}

	if hasToolUse && stopReason == mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN {
		stopReason = mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE
	}
	return emit(&mgv1.CanonicalStreamChunk{
		Kind:         mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP,
		StopReason:   stopReason,
		StopSequence: parsed.StopSequence,
	})
}
