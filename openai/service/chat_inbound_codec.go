package service

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func decodeChatV1Inbound(raw []byte) (*mgv1.CanonicalGenerateRequest, bool, error) {
	var body struct {
		Model               string            `json:"model"`
		Stream              bool              `json:"stream"`
		MaxTokens           uint32            `json:"max_tokens"`
		MaxCompletionTokens uint32            `json:"max_completion_tokens"`
		Temperature         *float64          `json:"temperature"`
		TopP                *float64          `json:"top_p"`
		FrequencyPenalty    *float64          `json:"frequency_penalty"`
		PresencePenalty     *float64          `json:"presence_penalty"`
		Seed                *int64            `json:"seed"`
		Logprobs            *bool             `json:"logprobs"`
		TopLogprobs         *uint32           `json:"top_logprobs"`
		Stop                json.RawMessage   `json:"stop"`
		ReasoningEffort     string            `json:"reasoning_effort"`
		Verbosity           string            `json:"verbosity"`
		ServiceTier         string            `json:"service_tier"`
		PromptCacheKey      string            `json:"prompt_cache_key"`
		PromptCacheRet      string            `json:"prompt_cache_retention"`
		SafetyIdentifier    string            `json:"safety_identifier"`
		ParallelToolCalls   *bool             `json:"parallel_tool_calls"`
		Store               *bool             `json:"store"`
		Modalities          []string          `json:"modalities"`
		Metadata            map[string]string `json:"metadata"`
		Thinking            *struct {
			Type          string `json:"type"`
			ClearThinking *bool  `json:"clear_thinking"`
		} `json:"thinking"`
		Reasoning *struct {
			Enabled   *bool  `json:"enabled"`
			Effort    string `json:"effort"`
			MaxTokens uint32 `json:"max_tokens"`
			Exclude   bool   `json:"exclude"`
		} `json:"reasoning"`
		EnableThinking *bool  `json:"enable_thinking"`
		ThinkingBudget uint32 `json:"thinking_budget"`
		ExtraBody      *struct {
			Google *struct {
				ThinkingConfig *struct {
					ThinkingBudget  *int   `json:"thinking_budget"`
					ThinkingLevel   string `json:"thinking_level"`
					IncludeThoughts *bool  `json:"include_thoughts"`
				} `json:"thinking_config"`
			} `json:"google"`
		} `json:"extra_body"`
		ResponseFormat *struct {
			Type       string `json:"type"`
			JSONSchema *struct {
				Name   string          `json:"name"`
				Strict *bool           `json:"strict"`
				Schema json.RawMessage `json:"schema"`
			} `json:"json_schema"`
		} `json:"response_format"`
		Messages []struct {
			Role             string          `json:"role"`
			Name             string          `json:"name"`
			Content          json.RawMessage `json:"content"`
			Refusal          string          `json:"refusal"`
			ReasoningContent string          `json:"reasoning_content"`
			Reasoning        string          `json:"reasoning"`
			ReasoningDetails json.RawMessage `json:"reasoning_details"`
			ExtraContent     json.RawMessage `json:"extra_content"`
			ToolCallID       string          `json:"tool_call_id"`
			ToolCalls        []struct {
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
		} `json:"messages"`
		Tools []struct {
			Type     string `json:"type"`
			Function struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Parameters  json.RawMessage `json:"parameters"`
				Strict      *bool           `json:"strict"`
			} `json:"function"`
			Custom struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Format      json.RawMessage `json:"format"`
			} `json:"custom"`
		} `json:"tools"`
		ToolChoice json.RawMessage `json:"tool_choice"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, false, err
	}

	maxOut := body.MaxCompletionTokens
	if maxOut == 0 {
		maxOut = body.MaxTokens
	}
	canon := &mgv1.CanonicalGenerateRequest{
		Model:                body.Model,
		MaxOutputTokens:      maxOut,
		Temperature:          body.Temperature,
		TopP:                 body.TopP,
		FrequencyPenalty:     body.FrequencyPenalty,
		PresencePenalty:      body.PresencePenalty,
		Seed:                 body.Seed,
		Logprobs:             body.Logprobs,
		TopLogprobs:          body.TopLogprobs,
		PromptCacheKey:       body.PromptCacheKey,
		PromptCacheRetention: normalizeCacheRetention(body.PromptCacheRet),
		SafetyIdentifier:     body.SafetyIdentifier,
		ParallelToolCalls:    body.ParallelToolCalls,
		Store:                body.Store,
		Modalities:           body.Modalities,
		Metadata:             body.Metadata,
	}
	switch strings.ToLower(body.Verbosity) {
	case "low":
		canon.Verbosity = mgv1.OutputVerbosity_OUTPUT_VERBOSITY_LOW
	case "medium":
		canon.Verbosity = mgv1.OutputVerbosity_OUTPUT_VERBOSITY_MEDIUM
	case "high":
		canon.Verbosity = mgv1.OutputVerbosity_OUTPUT_VERBOSITY_HIGH
	}
	switch strings.ToLower(body.ServiceTier) {
	case "auto":
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_AUTO
	case "default":
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_DEFAULT
	case "flex":
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_FLEX
	case "priority":
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_PRIORITY
	case "fast":
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_FAST
	}

	var thCfg *mgv1.CanonicalThinkingConfig
	ensureThinking := func() *mgv1.CanonicalThinkingConfig {
		if thCfg == nil {
			thCfg = &mgv1.CanonicalThinkingConfig{}
		}
		return thCfg
	}
	if body.ReasoningEffort != "" {
		t := ensureThinking()
		t.Effort = wireStringToEffort(body.ReasoningEffort)
		t.Enabled = t.Effort != mgv1.ReasoningEffort_REASONING_EFFORT_NONE
		if !t.Enabled {
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_DISABLED
		} else {
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ENABLED
		}
	}
	if body.Thinking != nil {
		t := ensureThinking()
		switch body.Thinking.Type {
		case "disabled":
			t.Enabled = false
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_DISABLED
		case "auto":
			t.Enabled = true
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_AUTO
		case "adaptive":
			t.Enabled = true
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ADAPTIVE
		default:
			t.Enabled = true
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ENABLED
		}
		t.ClearThinking = body.Thinking.ClearThinking
	}
	if body.Reasoning != nil {
		t := ensureThinking()
		if body.Reasoning.Enabled != nil && !*body.Reasoning.Enabled {
			t.Enabled = false
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_DISABLED
		} else {
			t.Enabled = true
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ENABLED
		}
		if body.Reasoning.Effort != "" {
			t.Effort = wireStringToEffort(body.Reasoning.Effort)
		}
		if body.Reasoning.MaxTokens > 0 {
			t.BudgetTokens = body.Reasoning.MaxTokens
		}
		if body.Reasoning.Exclude {
			t.Display = mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED
		}
	}
	if body.EnableThinking != nil {
		t := ensureThinking()
		t.Enabled = *body.EnableThinking
		if *body.EnableThinking {
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ENABLED
			t.BudgetTokens = body.ThinkingBudget
		} else {
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_DISABLED
		}
	}
	if body.ExtraBody != nil && body.ExtraBody.Google != nil && body.ExtraBody.Google.ThinkingConfig != nil {
		gtc := body.ExtraBody.Google.ThinkingConfig
		t := ensureThinking()
		if gtc.ThinkingBudget != nil && *gtc.ThinkingBudget == 0 {
			t.Enabled = false
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_DISABLED
		} else {
			t.Enabled = true
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ENABLED
			if gtc.ThinkingBudget != nil && *gtc.ThinkingBudget > 0 {
				t.BudgetTokens = uint32(*gtc.ThinkingBudget)
			}
			if gtc.ThinkingLevel != "" {
				t.Effort = wireStringToEffort(gtc.ThinkingLevel)
			}
		}
		if gtc.IncludeThoughts != nil {
			if *gtc.IncludeThoughts {
				t.Display = mgv1.ThinkingDisplay_THINKING_DISPLAY_SUMMARIZED
			} else {
				t.Display = mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED
			}
		}
	}
	canon.Thinking = thCfg

	if len(body.Stop) > 0 {
		var single string
		var list []string
		if json.Unmarshal(body.Stop, &single) == nil && single != "" {
			canon.StopSequences = []string{single}
		} else if json.Unmarshal(body.Stop, &list) == nil {
			canon.StopSequences = list
		}
	}
	if body.ResponseFormat != nil {
		canon.ResponseFormatType = body.ResponseFormat.Type
		if body.ResponseFormat.JSONSchema != nil && len(body.ResponseFormat.JSONSchema.Schema) > 0 {
			canon.ResponseSchemaName = body.ResponseFormat.JSONSchema.Name
			canon.ResponseSchemaStrict = body.ResponseFormat.JSONSchema.Strict
			canon.ResponseJsonSchema = string(body.ResponseFormat.JSONSchema.Schema)
		}
	}

	for _, m := range body.Messages {
		switch m.Role {
		case "system":
			if txt := extractPlainOrPartsText(m.Content); txt != "" {
				canon.System = append(canon.System, &mgv1.CanonicalContentBlock{
					Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
					Text: txt,
				})
			}
		case "developer":
			if txt := extractPlainOrPartsText(m.Content); txt != "" {
				canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
					Role: mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER,
					Blocks: []*mgv1.CanonicalContentBlock{
						{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: txt},
					},
				})
			}
		case "tool":
			canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
				Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL,
				Blocks: []*mgv1.CanonicalContentBlock{{
					Kind:       mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT,
					ToolCallId: m.ToolCallID,
					Text:       extractPlainOrPartsText(m.Content),
				}},
			})
		case "assistant":
			var blocks []*mgv1.CanonicalContentBlock
			rTxt := defaultIfEmpty(m.ReasoningContent, m.Reasoning)
			if rTxt != "" || len(m.ReasoningDetails) > 0 {
				blocks = append(blocks, &mgv1.CanonicalContentBlock{
					Kind:                 mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING,
					Thinking:             rTxt,
					ReasoningDetailsJson: string(m.ReasoningDetails),
				})
			}
			if txt := extractPlainOrPartsText(m.Content); txt != "" {
				blocks = append(blocks, &mgv1.CanonicalContentBlock{
					Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
					Text: txt,
				})
			}
			if m.Refusal != "" {
				blocks = append(blocks, &mgv1.CanonicalContentBlock{
					Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL,
					Text: m.Refusal,
				})
			}
			for _, tc := range m.ToolCalls {
				isCustom := tc.Type == "custom" || tc.Custom.Name != ""
				nm := tc.Function.Name
				args := tc.Function.Arguments
				if isCustom {
					nm = tc.Custom.Name
					args = tc.Custom.Input
				}
				blocks = append(blocks, &mgv1.CanonicalContentBlock{
					Kind:             mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE,
					ToolCallId:       tc.ID,
					ToolName:         nm,
					ArgumentsJson:    args,
					IsCustomFreeform: isCustom,
					ThoughtSignature: extractGoogleThoughtSignature(tc.ExtraContent),
					ExtraContentJson: string(tc.ExtraContent),
				})
			}
			canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
				Role:             mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
				Blocks:           blocks,
				ExtraContentJson: string(m.ExtraContent),
				Name:             m.Name,
			})
		default:
			canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: decodeOpenAIUserBlocks(m.Content),
				Name:   m.Name,
			})
		}
	}

	for _, t := range body.Tools {
		if t.Type == "custom" {
			canon.Tools = append(canon.Tools, &mgv1.CanonicalToolDefinition{
				Kind:             mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM,
				Name:             t.Custom.Name,
				Description:      t.Custom.Description,
				CustomFormatJson: string(t.Custom.Format),
			})
			continue
		}
		td := &mgv1.CanonicalToolDefinition{
			Kind:            mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION,
			Name:            t.Function.Name,
			Description:     t.Function.Description,
			InputSchemaJson: string(t.Function.Parameters),
		}
		if t.Function.Strict != nil {
			td.Strict = *t.Function.Strict
			td.StrictMode = t.Function.Strict
		}
		canon.Tools = append(canon.Tools, td)
	}
	decodeOpenAIToolChoice(body.ToolChoice, canon)
	return canon, body.Stream, nil
}

func decodeOpenAIUserBlocks(raw json.RawMessage) []*mgv1.CanonicalContentBlock {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []*mgv1.CanonicalContentBlock{
			{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: s},
		}
	}
	var parts []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ImageURL struct {
			URL    string `json:"url"`
			Detail string `json:"detail"`
		} `json:"image_url"`
		InputAudio struct {
			Data   string `json:"data"`
			Format string `json:"format"`
		} `json:"input_audio"`
		File struct {
			FileID   string `json:"file_id"`
			Filename string `json:"filename"`
			FileData string `json:"file_data"`
		} `json:"file"`
	}
	if json.Unmarshal(raw, &parts) != nil {
		return nil
	}
	var out []*mgv1.CanonicalContentBlock
	for _, p := range parts {
		switch p.Type {
		case "image_url":
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind:     mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE,
				MediaUrl: p.ImageURL.URL,
				Detail:   p.ImageURL.Detail,
			})
		case "input_audio":
			rawBytes, _ := base64.StdEncoding.DecodeString(p.InputAudio.Data)
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind:        mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_AUDIO,
				MediaBytes:  rawBytes,
				MediaFormat: p.InputAudio.Format,
			})
		case "file":
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind:     mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT,
				FileId:   p.File.FileID,
				Filename: p.File.Filename,
				MediaUrl: p.File.FileData,
			})
		default:
			if p.Text != "" {
				out = append(out, &mgv1.CanonicalContentBlock{
					Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
					Text: p.Text,
				})
			}
		}
	}
	return out
}

func extractPlainOrPartsText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(raw, &parts) == nil {
		var b strings.Builder
		for _, p := range parts {
			b.WriteString(p.Text)
		}
		return b.String()
	}
	return ""
}

func decodeOpenAIToolChoice(raw json.RawMessage, canon *mgv1.CanonicalGenerateRequest) {
	if len(raw) == 0 {
		return
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		switch s {
		case "auto":
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_AUTO
		case "none":
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NONE
		case "required":
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_REQUIRED
		}
		return
	}
	var obj struct {
		Type     string `json:"type"`
		Name     string `json:"name"`
		Function struct {
			Name string `json:"name"`
		} `json:"function"`
		AllowedTools struct {
			Tools []struct {
				Name     string `json:"name"`
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tools"`
		} `json:"allowed_tools"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		if obj.Type == "allowed_tools" {
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_ALLOWED_TOOLS
			for _, t := range obj.AllowedTools.Tools {
				if nm := defaultIfEmpty(t.Function.Name, t.Name); nm != "" {
					canon.AllowedToolNames = append(canon.AllowedToolNames, nm)
				}
			}
			return
		}
		if nm := defaultIfEmpty(obj.Function.Name, obj.Name); nm != "" {
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NAMED
			canon.ToolChoiceName = nm
		}
	}
}

type chatInboundToolAcc struct {
	obj      map[string]any
	argsBuf  strings.Builder
	isCustom bool
}

type chatEncoderState struct {
	ID            string               `json:"id"`
	Model         string               `json:"model"`
	LatestUsage   *mgv1.CanonicalUsage `json:"latestUsage,omitempty"`
	CustomByIndex map[uint32]bool      `json:"customByIndex,omitempty"`
	IndexByCallID map[string]uint32    `json:"indexByCallId,omitempty"`
}

func stopReasonToOAIFinish(sr mgv1.CanonicalStopReason) string {
	switch sr {
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS,
		mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MODEL_CONTEXT_WINDOW_EXCEEDED:
		return "length"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE:
		return "tool_calls"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_CONTENT_FILTER,
		mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL:
		return "content_filter"
	default:
		return "stop"
	}
}

func encodeChatV1Inbound(req *mgv1.EncodeInboundStreamRequest) (*mgv1.EncodeInboundStreamResponse, error) {
	model := req.GetRequestedModel()
	if !req.GetStream() {
		var textAcc, reasonAcc, refusalAcc strings.Builder
		var annotations []any
		var nativeItems []any
		var audioID, audioB64, audioTranscript string

		var toolOrder []*chatInboundToolAcc
		toolsByIdx := make(map[uint32]*chatInboundToolAcc)
		toolsByID := make(map[string]*chatInboundToolAcc)

		usage := &mgv1.CanonicalUsage{}
		finish := "stop"
		msgID := "chatcmpl-vantaloom"

		for _, ch := range req.GetChunks() {
			switch ch.GetKind() {
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
				if ch.GetMessageId() != "" {
					msgID = ch.GetMessageId()
				}
				if ch.GetModel() != "" {
					model = ch.GetModel()
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
				reasonAcc.WriteString(defaultIfEmpty(ch.GetThinkingDelta(), ch.GetSummaryTextDelta()))
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
				textAcc.WriteString(ch.GetTextDelta())
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
				refusalAcc.WriteString(ch.GetRefusalDelta())
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
				if ch.GetAnnotationJson() != "" {
					var ann any
					if json.Unmarshal([]byte(ch.GetAnnotationJson()), &ann) == nil {
						annotations = append(annotations, ann)
					}
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_AUDIO_DELTA:
				if ch.GetAudioId() != "" {
					audioID = ch.GetAudioId()
				}
				audioB64 += ch.GetAudioDataB64()
				audioTranscript += ch.GetAudioTranscriptDelta()
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
				if ch.GetNativeItemJson() != "" {
					var raw any
					if json.Unmarshal([]byte(ch.GetNativeItemJson()), &raw) == nil {
						nativeItems = append(nativeItems, raw)
					}
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
				acc := &chatInboundToolAcc{isCustom: ch.GetIsCustomFreeform()}
				if acc.isCustom {
					acc.obj = map[string]any{
						"id":     ch.GetToolCallId(),
						"type":   "custom",
						"custom": map[string]any{"name": ch.GetToolName(), "input": ""},
					}
				} else {
					acc.obj = map[string]any{
						"id":       ch.GetToolCallId(),
						"type":     "function",
						"function": map[string]any{"name": ch.GetToolName(), "arguments": ""},
					}
				}
				if ch.GetExtraContentJson() != "" {
					var ec any
					if json.Unmarshal([]byte(ch.GetExtraContentJson()), &ec) == nil {
						acc.obj["extra_content"] = ec
					}
				} else if ch.GetThoughtSignature() != "" {
					acc.obj["extra_content"] = map[string]any{
						"google": map[string]any{"thought_signature": ch.GetThoughtSignature()},
					}
				}
				toolOrder = append(toolOrder, acc)
				toolsByIdx[ch.GetBlockIndex()] = acc
				if ch.GetToolCallId() != "" {
					toolsByID[ch.GetToolCallId()] = acc
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
				var acc *chatInboundToolAcc
				if ch.GetToolCallId() != "" {
					acc = toolsByID[ch.GetToolCallId()]
				}
				if acc == nil {
					acc = toolsByIdx[ch.GetBlockIndex()]
				}
				if acc == nil && len(toolOrder) > 0 {
					acc = toolOrder[len(toolOrder)-1]
				}
				if acc != nil {
					acc.argsBuf.WriteString(ch.GetArgumentsJsonDelta())
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
				if ch.GetUsage() != nil {
					usage = ch.GetUsage()
				}
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
				finish = stopReasonToOAIFinish(ch.GetStopReason())
			}
		}

		toolCalls := make([]map[string]any, 0, len(toolOrder))
		for _, acc := range toolOrder {
			if acc.isCustom {
				acc.obj["custom"].(map[string]any)["input"] = acc.argsBuf.String()
			} else {
				acc.obj["function"].(map[string]any)["arguments"] = llmwire.WireSafeToolArguments(acc.argsBuf.String())
			}
			toolCalls = append(toolCalls, acc.obj)
		}

		msgObj := map[string]any{
			"role":    "assistant",
			"content": textAcc.String(),
		}
		if reasonAcc.Len() > 0 {
			msgObj["reasoning_content"] = reasonAcc.String()
		}
		if refusalAcc.Len() > 0 {
			msgObj["refusal"] = refusalAcc.String()
		}
		if len(annotations) > 0 {
			msgObj["annotations"] = annotations
		}
		if audioID != "" || audioB64 != "" || audioTranscript != "" {
			msgObj["audio"] = map[string]any{
				"id":         audioID,
				"data":       audioB64,
				"transcript": audioTranscript,
			}
		}
		if len(nativeItems) > 0 {
			msgObj["native_items"] = nativeItems
		}
		if len(toolCalls) > 0 {
			msgObj["tool_calls"] = toolCalls
		}
		respObj := map[string]any{
			"id":      msgID,
			"object":  "chat.completion",
			"model":   model,
			"choices": []map[string]any{{"index": 0, "message": msgObj, "finish_reason": finish}},
			"usage":   buildOAIUsageMap(usage),
		}
		b, err := json.Marshal(respObj)
		return &mgv1.EncodeInboundStreamResponse{Payload: b, ContentType: "application/json"}, err
	}

	var st chatEncoderState
	if len(req.GetEncoderState()) > 0 {
		_ = json.Unmarshal(req.GetEncoderState(), &st)
	}
	if st.ID == "" {
		st.ID = "chatcmpl-vantaloom"
	}
	if st.Model == "" {
		st.Model = model
	}
	if st.CustomByIndex == nil {
		st.CustomByIndex = make(map[uint32]bool)
	}
	if st.IndexByCallID == nil {
		st.IndexByCallID = make(map[string]uint32)
	}

	var out bytes.Buffer
	writeFrame := func(delta map[string]any, finish any, usageObj any) {
		frame := map[string]any{
			"id":     st.ID,
			"object": "chat.completion.chunk",
			"model":  st.Model,
		}
		if delta == nil && finish == nil {
			frame["choices"] = []any{}
		} else {
			frame["choices"] = []map[string]any{{
				"index":         0,
				"delta":         delta,
				"finish_reason": finish,
			}}
		}
		if usageObj != nil {
			frame["usage"] = usageObj
		}
		b, _ := json.Marshal(frame)
		out.WriteString("data: ")
		out.Write(b)
		out.WriteString("\n\n")
	}

	for _, ch := range req.GetChunks() {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
			if ch.GetMessageId() != "" {
				st.ID = ch.GetMessageId()
			}
			if ch.GetModel() != "" {
				st.Model = ch.GetModel()
			}
			writeFrame(map[string]any{"role": "assistant", "content": ""}, nil, nil)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
			if thTxt := defaultIfEmpty(ch.GetThinkingDelta(), ch.GetSummaryTextDelta()); thTxt != "" {
				writeFrame(map[string]any{"reasoning_content": thTxt}, nil, nil)
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			if ch.GetTextDelta() != "" {
				writeFrame(map[string]any{"content": ch.GetTextDelta()}, nil, nil)
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
			if ch.GetRefusalDelta() != "" {
				writeFrame(map[string]any{"refusal": ch.GetRefusalDelta()}, nil, nil)
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
			if ch.GetAnnotationJson() != "" {
				var ann any
				if json.Unmarshal([]byte(ch.GetAnnotationJson()), &ann) == nil {
					writeFrame(map[string]any{"annotations": []any{ann}}, nil, nil)
				}
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_AUDIO_DELTA:
			writeFrame(map[string]any{"audio": map[string]any{
				"id":         ch.GetAudioId(),
				"data":       ch.GetAudioDataB64(),
				"transcript": ch.GetAudioTranscriptDelta(),
			}}, nil, nil)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
			if ch.GetNativeItemJson() != "" {
				var raw any
				if json.Unmarshal([]byte(ch.GetNativeItemJson()), &raw) == nil {
					writeFrame(map[string]any{"native_item": raw}, nil, nil)
				}
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			idx := ch.GetBlockIndex()
			st.CustomByIndex[idx] = ch.GetIsCustomFreeform()
			if ch.GetToolCallId() != "" {
				st.IndexByCallID[ch.GetToolCallId()] = idx
			}
			tcDelta := map[string]any{
				"index": idx,
				"id":    ch.GetToolCallId(),
			}
			if ch.GetIsCustomFreeform() {
				tcDelta["type"] = "custom"
				tcDelta["custom"] = map[string]any{"name": ch.GetToolName(), "input": ""}
			} else {
				tcDelta["type"] = "function"
				tcDelta["function"] = map[string]any{"name": ch.GetToolName(), "arguments": ""}
			}
			if ch.GetExtraContentJson() != "" {
				var ec any
				if json.Unmarshal([]byte(ch.GetExtraContentJson()), &ec) == nil {
					tcDelta["extra_content"] = ec
				}
			} else if ch.GetThoughtSignature() != "" {
				tcDelta["extra_content"] = map[string]any{
					"google": map[string]any{"thought_signature": ch.GetThoughtSignature()},
				}
			}
			writeFrame(map[string]any{"tool_calls": []map[string]any{tcDelta}}, nil, nil)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			idx := ch.GetBlockIndex()
			if ch.GetToolCallId() != "" {
				if mapped, ok := st.IndexByCallID[ch.GetToolCallId()]; ok {
					idx = mapped
				}
			}
			isCustom := ch.GetIsCustomFreeform() || st.CustomByIndex[idx]
			tcDelta := map[string]any{"index": idx}
			if isCustom {
				tcDelta["custom"] = map[string]any{"input": ch.GetArgumentsJsonDelta()}
			} else {
				tcDelta["function"] = map[string]any{"arguments": ch.GetArgumentsJsonDelta()}
			}
			writeFrame(map[string]any{"tool_calls": []map[string]any{tcDelta}}, nil, nil)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
			if ch.GetUsage() != nil {
				st.LatestUsage = ch.GetUsage()
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			writeFrame(map[string]any{}, stopReasonToOAIFinish(ch.GetStopReason()), nil)
			if st.LatestUsage != nil {
				writeFrame(nil, nil, buildOAIUsageMap(st.LatestUsage))
			}
			out.WriteString("data: [DONE]\n\n")
		}
	}

	nextState, _ := json.Marshal(st)
	return &mgv1.EncodeInboundStreamResponse{
		Payload:          out.Bytes(),
		ContentType:      "text/event-stream; charset=utf-8",
		NextEncoderState: nextState,
	}, nil
}

func buildOAIUsageMap(u *mgv1.CanonicalUsage) map[string]any {
	if u == nil {
		return map[string]any{"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
	}
	promptTok := max(u.GetPromptTokens(), u.GetInputTokens())
	return map[string]any{
		"prompt_tokens":     promptTok,
		"completion_tokens": u.GetOutputTokens(),
		"total_tokens":      promptTok + u.GetOutputTokens(),
		"prompt_tokens_details": map[string]any{
			"cached_tokens": u.GetCacheReadTokens(),
			"audio_tokens":  u.GetAudioInputTokens(),
		},
		"completion_tokens_details": map[string]any{
			"reasoning_tokens": u.GetReasoningTokens(),
			"audio_tokens":     u.GetAudioOutputTokens(),
		},
	}
}
