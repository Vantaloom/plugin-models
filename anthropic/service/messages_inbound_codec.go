package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func (h *Handler) DecodeInboundRequest(
	_ context.Context,
	req *connect.Request[mgv1.DecodeInboundRequestRequest],
) (*connect.Response[mgv1.DecodeInboundRequestResponse], error) {
	var body struct {
		Model         string          `json:"model"`
		Stream        bool            `json:"stream"`
		MaxTokens     uint32          `json:"max_tokens"`
		Temperature   *float64        `json:"temperature"`
		TopP          *float64        `json:"top_p"`
		TopK          *uint32         `json:"top_k"`
		StopSequences []string        `json:"stop_sequences"`
		ServiceTier   string          `json:"service_tier"`
		Speed         string          `json:"speed"`
		System        json.RawMessage `json:"system"`
		CacheControl  *struct {
			Type string `json:"type"`
			TTL  string `json:"ttl"`
		} `json:"cache_control"`
		Thinking *struct {
			Type         string `json:"type"`
			BudgetTokens uint32 `json:"budget_tokens"`
			Display      string `json:"display"`
		} `json:"thinking"`
		OutputConfig *struct {
			Effort string `json:"effort"`
			Format *struct {
				Type   string          `json:"type"`
				Schema json.RawMessage `json:"schema"`
			} `json:"format"`
		} `json:"output_config"`
		OutputFormat *struct {
			Type   string          `json:"type"`
			Schema json.RawMessage `json:"schema"`
		} `json:"output_format"`
		Metadata          map[string]string `json:"metadata"`
		Container         json.RawMessage   `json:"container"`
		MCPServers        json.RawMessage   `json:"mcp_servers"`
		ContextManagement json.RawMessage   `json:"context_management"`
		Compaction        json.RawMessage   `json:"compaction"`
		Messages          []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		Tools      []json.RawMessage `json:"tools"`
		ToolChoice *struct {
			Type                   string `json:"type"`
			Name                   string `json:"name"`
			DisableParallelToolUse *bool  `json:"disable_parallel_tool_use"`
		} `json:"tool_choice"`
	}
	if err := json.Unmarshal(req.Msg.GetRawBody(), &body); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	canon := &mgv1.CanonicalGenerateRequest{
		Model:                 body.Model,
		MaxOutputTokens:       body.MaxTokens,
		Temperature:           body.Temperature,
		TopP:                  body.TopP,
		TopK:                  body.TopK,
		StopSequences:         body.StopSequences,
		Metadata:              body.Metadata,
		ContainerJson:         string(body.Container),
		McpServersJson:        string(body.MCPServers),
		ContextManagementJson: string(body.ContextManagement),
		CompactionJson:        string(body.Compaction),
	}
	if body.Speed == "fast" {
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_FAST
	} else if body.ServiceTier == "standard_only" {
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_STANDARD_ONLY
	} else if body.ServiceTier == "auto" {
		canon.ServiceTier = mgv1.ServiceTierMode_SERVICE_TIER_MODE_AUTO
	}
	if body.CacheControl != nil && body.CacheControl.Type == "ephemeral" {
		canon.CacheControl = mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL
		if body.CacheControl.TTL == "1h" {
			canon.CacheTtl = mgv1.CacheTtl_CACHE_TTL_1H
		} else if body.CacheControl.TTL == "5m" {
			canon.CacheTtl = mgv1.CacheTtl_CACHE_TTL_5M
		}
	}

	var thCfg *mgv1.CanonicalThinkingConfig
	ensureTh := func() *mgv1.CanonicalThinkingConfig {
		if thCfg == nil {
			thCfg = &mgv1.CanonicalThinkingConfig{}
		}
		return thCfg
	}
	if body.Thinking != nil {
		t := ensureTh()
		switch body.Thinking.Type {
		case "adaptive":
			t.Enabled = true
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ADAPTIVE
		case "enabled":
			t.Enabled = true
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_ENABLED
			t.BudgetTokens = body.Thinking.BudgetTokens
		case "between_tools":
			t.Enabled = false
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_BETWEEN_TOOLS
		case "disabled":
			t.Enabled = false
			t.Mode = mgv1.ThinkingMode_THINKING_MODE_DISABLED
		}
		switch body.Thinking.Display {
		case "summarized":
			t.Display = mgv1.ThinkingDisplay_THINKING_DISPLAY_SUMMARIZED
		case "omitted":
			t.Display = mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED
		}
	}
	if body.OutputConfig != nil {
		if body.OutputConfig.Effort != "" {
			t := ensureTh()
			switch strings.ToLower(body.OutputConfig.Effort) {
			case "low":
				t.Effort = mgv1.ReasoningEffort_REASONING_EFFORT_LOW
			case "medium":
				t.Effort = mgv1.ReasoningEffort_REASONING_EFFORT_MEDIUM
			case "high":
				t.Effort = mgv1.ReasoningEffort_REASONING_EFFORT_HIGH
			case "xhigh":
				t.Effort = mgv1.ReasoningEffort_REASONING_EFFORT_XHIGH
			case "max":
				t.Effort = mgv1.ReasoningEffort_REASONING_EFFORT_MAX
			}
		}
		if body.OutputConfig.Format != nil && len(body.OutputConfig.Format.Schema) > 0 {
			canon.ResponseFormatType = "json_schema"
			canon.ResponseJsonSchema = string(body.OutputConfig.Format.Schema)
		}
	}
	if body.OutputFormat != nil && len(body.OutputFormat.Schema) > 0 && canon.ResponseJsonSchema == "" {
		canon.ResponseFormatType = "json_schema"
		canon.ResponseJsonSchema = string(body.OutputFormat.Schema)
	}
	canon.Thinking = thCfg

	var sysStr string
	if json.Unmarshal(body.System, &sysStr) == nil && sysStr != "" {
		canon.System = append(canon.System, &mgv1.CanonicalContentBlock{
			Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
			Text: sysStr,
		})
	} else {
		var sysArr []struct {
			Text         string `json:"text"`
			CacheControl *struct {
				Type string `json:"type"`
				TTL  string `json:"ttl"`
			} `json:"cache_control"`
		}
		if json.Unmarshal(body.System, &sysArr) == nil {
			for _, sb := range sysArr {
				b := &mgv1.CanonicalContentBlock{
					Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
					Text: sb.Text,
				}
				if sb.CacheControl != nil && sb.CacheControl.Type == "ephemeral" {
					b.CacheControl = mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL
					if sb.CacheControl.TTL == "1h" {
						b.CacheTtl = mgv1.CacheTtl_CACHE_TTL_1H
					}
				}
				canon.System = append(canon.System, b)
			}
		}
	}

	for _, m := range body.Messages {
		role := mgv1.CanonicalRole_CANONICAL_ROLE_USER
		if m.Role == "assistant" {
			role = mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT
		}
		var plain string
		if json.Unmarshal(m.Content, &plain) == nil {
			canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
				Role: role,
				Blocks: []*mgv1.CanonicalContentBlock{
					{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: plain},
				},
			})
			continue
		}
		var rawBlocks []json.RawMessage
		if json.Unmarshal(m.Content, &rawBlocks) != nil {
			continue
		}
		var blocks []*mgv1.CanonicalContentBlock
		for _, rb := range rawBlocks {
			if cb := decodeAnthropicInboundBlock(rb); cb != nil {
				blocks = append(blocks, cb)
			}
		}
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role:   role,
			Blocks: blocks,
		})
	}

	for _, rawT := range body.Tools {
		var t struct {
			Type        string          `json:"type"`
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"input_schema"`
			Strict      *bool           `json:"strict"`
			DeferLoad   bool            `json:"defer_loading"`
			CacheCtrl   *struct {
				Type string `json:"type"`
				TTL  string `json:"ttl"`
			} `json:"cache_control"`
		}
		if json.Unmarshal(rawT, &t) != nil {
			continue
		}
		if t.Type == "" || t.Type == "custom" {
			td := &mgv1.CanonicalToolDefinition{
				Kind:            mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION,
				Name:            t.Name,
				Description:     t.Description,
				InputSchemaJson: string(t.InputSchema),
				DeferLoading:    t.DeferLoad,
				SourceDialectId: "anthropic-v1",
				RawToolJson:     string(rawT),
			}
			if t.Strict != nil {
				td.Strict = *t.Strict
				td.StrictMode = t.Strict
			}
			if t.CacheCtrl != nil && t.CacheCtrl.Type == "ephemeral" {
				td.CacheControl = mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL
				if t.CacheCtrl.TTL == "1h" {
					td.CacheTtl = mgv1.CacheTtl_CACHE_TTL_1H
				}
			}
			canon.Tools = append(canon.Tools, td)
		} else {
			kind := mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_MCP
			switch {
			case strings.HasPrefix(t.Type, "web_search"):
				kind = mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH
			case strings.HasPrefix(t.Type, "web_fetch"):
				kind = mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_FETCH
			case strings.HasPrefix(t.Type, "code_execution"):
				kind = mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CODE_EXECUTION
			case strings.HasPrefix(t.Type, "computer"):
				kind = mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_COMPUTER_USE
			case strings.HasPrefix(t.Type, "bash"):
				kind = mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_SHELL
			case strings.HasPrefix(t.Type, "text_editor"):
				kind = mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_APPLY_PATCH
			}
			canon.Tools = append(canon.Tools, &mgv1.CanonicalToolDefinition{
				Kind:            kind,
				Name:            t.Name,
				RawToolJson:     string(rawT),
				SourceDialectId: "anthropic-v1",
			})
		}
	}
	if body.ToolChoice != nil {
		if body.ToolChoice.DisableParallelToolUse != nil {
			parallel := !*body.ToolChoice.DisableParallelToolUse
			canon.ParallelToolCalls = &parallel
		}
		switch body.ToolChoice.Type {
		case "auto":
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_AUTO
		case "none":
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NONE
		case "any":
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_REQUIRED
		case "tool":
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NAMED
			canon.ToolChoiceName = body.ToolChoice.Name
		}
	}

	return connect.NewResponse(&mgv1.DecodeInboundRequestResponse{
		Request: canon,
		Stream:  body.Stream,
	}), nil
}

func decodeAnthropicInboundBlock(rb json.RawMessage) *mgv1.CanonicalContentBlock {
	var b struct {
		Type             string          `json:"type"`
		Text             string          `json:"text"`
		Thinking         string          `json:"thinking"`
		Signature        string          `json:"signature"`
		Data             string          `json:"data"`
		ID               string          `json:"id"`
		Name             string          `json:"name"`
		Input            json.RawMessage `json:"input"`
		ToolUseID        string          `json:"tool_use_id"`
		IsError          bool            `json:"is_error"`
		Content          json.RawMessage `json:"content"`
		EncryptedContent string          `json:"encrypted_content"`
		Title            string          `json:"title"`
		Context          string          `json:"context"`
		Citations        json.RawMessage `json:"citations"`
		Source           *struct {
			Type      string `json:"type"`
			MediaType string `json:"media_type"`
			Data      string `json:"data"`
			URL       string `json:"url"`
			FileID    string `json:"file_id"`
		} `json:"source"`
		CacheControl *struct {
			Type string `json:"type"`
			TTL  string `json:"ttl"`
		} `json:"cache_control"`
	}
	if json.Unmarshal(rb, &b) != nil {
		return nil
	}
	out := &mgv1.CanonicalContentBlock{}
	if b.CacheControl != nil && b.CacheControl.Type == "ephemeral" {
		out.CacheControl = mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL
		if b.CacheControl.TTL == "1h" {
			out.CacheTtl = mgv1.CacheTtl_CACHE_TTL_1H
		}
	}

	switch b.Type {
	case "text":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT
		out.Text = b.Text
		if len(b.Citations) > 0 && string(b.Citations) != "null" {
			out.CitationsJson = string(b.Citations)
		}
	case "thinking":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING
		out.Thinking = b.Thinking
		out.Signature = b.Signature
		out.SourceDialectId = "anthropic-v1"
	case "redacted_thinking":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING
		out.RedactedData = b.Data
		out.SourceDialectId = "anthropic-v1"
	case "image":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE
		if b.Source != nil {
			out.MediaType = b.Source.MediaType
			out.MediaUrl = b.Source.URL
			out.FileId = b.Source.FileID
			if b.Source.Type == "base64" && b.Source.Data != "" {
				out.MediaBytes, _ = base64.StdEncoding.DecodeString(b.Source.Data)
			}
		}
	case "document":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT
		out.Title = b.Title
		out.ContextText = b.Context
		if len(b.Citations) > 0 && strings.Contains(string(b.Citations), "true") {
			out.CitationsEnabled = true
		}
		if b.Source != nil {
			out.MediaType = b.Source.MediaType
			out.MediaUrl = b.Source.URL
			out.FileId = b.Source.FileID
			if b.Source.Type == "base64" && b.Source.Data != "" {
				out.MediaBytes, _ = base64.StdEncoding.DecodeString(b.Source.Data)
			} else if b.Source.Type == "text" {
				out.MediaType = "text/plain"
				out.Text = b.Source.Data
			}
		}
	case "tool_use":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE
		out.ToolCallId = b.ID
		out.ToolName = b.Name
		out.ArgumentsJson = string(b.Input)
	case "tool_result":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT
		out.ToolCallId = b.ToolUseID
		out.IsError = b.IsError
		var s string
		if json.Unmarshal(b.Content, &s) == nil {
			out.Text = s
		} else {
			var subArr []json.RawMessage
			if json.Unmarshal(b.Content, &subArr) == nil {
				for _, sr := range subArr {
					if sb := decodeAnthropicInboundBlock(sr); sb != nil {
						out.NestedBlocks = append(out.NestedBlocks, sb)
					}
				}
			}
		}
	case "compaction":
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION
		var s string
		_ = json.Unmarshal(b.Content, &s)
		out.Text = s
		out.RedactedData = b.EncryptedContent
		out.Signature = b.Signature
	default:
		out.Kind = mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM
		out.NativeItemType = b.Type
		out.RawJson = string(rb)
		out.SourceDialectId = "anthropic-v1"
	}
	return out
}

type anthropicOpenToolBlock struct {
	BlockIndex     uint32 `json:"blockIndex"`
	ToolCallID     string `json:"toolCallId"`
	ToolName       string `json:"toolName"`
	AnthropicIndex int    `json:"anthropicIndex"`
	HadJSONDelta   bool   `json:"hadJsonDelta"`
}

type anthropicEncoderState struct {
	ID           string                    `json:"id"`
	Model        string                    `json:"model"`
	ActiveKind   string                    `json:"activeKind"` // "" | "thinking" | "text"
	NextIndex    int                       `json:"nextIndex"`
	CurrentIndex int                       `json:"currentIndex"`
	OpenTools    []*anthropicOpenToolBlock `json:"openTools,omitempty"`
	SawRefusal   bool                      `json:"sawRefusal,omitempty"`
	LatestUsage  *mgv1.CanonicalUsage      `json:"latestUsage,omitempty"`
}

type anthNonStreamToolAcc struct {
	ID      string
	Name    string
	ArgsBuf strings.Builder
}

func nativeItemToAnthropicBlock(ch *mgv1.CanonicalStreamChunk) map[string]any {
	var rawObj map[string]any
	if raw := strings.TrimSpace(ch.GetNativeItemJson()); raw != "" {
		_ = json.Unmarshal([]byte(raw), &rawObj)
	}
	if rawObj == nil {
		rawObj = map[string]any{}
	}
	if _, hasType := rawObj["type"]; !hasType {
		typ := strings.TrimSpace(ch.GetNativeItemType())
		if typ == "" {
			typ = "native_item"
		}
		rawObj["type"] = typ
	}
	if ch.GetItemId() != "" {
		if _, hasID := rawObj["id"]; !hasID {
			rawObj["id"] = ch.GetItemId()
		}
	}
	return rawObj
}

func (h *Handler) EncodeInboundStream(
	_ context.Context,
	req *connect.Request[mgv1.EncodeInboundStreamRequest],
) (*connect.Response[mgv1.EncodeInboundStreamResponse], error) {
	in := req.Msg
	model := in.GetRequestedModel()
	if !in.GetStream() {
		return encodeNonStreamAnthropicInbound(in, model)
	}
	return encodeStreamAnthropicInbound(in, model)
}

func encodeNonStreamAnthropicInbound(in *mgv1.EncodeInboundStreamRequest, model string) (*connect.Response[mgv1.EncodeInboundStreamResponse], error) {
	var content []map[string]any
	var thinkBuf, sigBuf, textBuf strings.Builder
	var textCitations []json.RawMessage

	toolsByKey := make(map[string]*anthNonStreamToolAcc)
	blockIdxToKey := make(map[uint32]string)
	var toolOrder []string
	lastToolKey := ""

	usage := &mgv1.CanonicalUsage{}
	stopReason := "end_turn"
	var stopSequence any
	sawRefusal := false
	msgID := "msg_vantaloom"

	flushThink := func() {
		if thinkBuf.Len() > 0 || sigBuf.Len() > 0 {
			content = append(content, map[string]any{
				"type":      "thinking",
				"thinking":  thinkBuf.String(),
				"signature": sigBuf.String(),
			})
			thinkBuf.Reset()
			sigBuf.Reset()
		}
	}
	flushText := func() {
		if textBuf.Len() > 0 || len(textCitations) > 0 {
			tb := map[string]any{
				"type": "text",
				"text": textBuf.String(),
			}
			if len(textCitations) > 0 {
				tb["citations"] = textCitations
			}
			content = append(content, tb)
			textBuf.Reset()
			textCitations = nil
		}
	}
	flushTools := func() {
		if len(toolOrder) == 0 {
			return
		}
		for _, k := range toolOrder {
			acc := toolsByKey[k]
			if acc == nil {
				continue
			}
			var inputObj map[string]any
			if json.Unmarshal([]byte(llmwire.WireSafeToolArguments(acc.ArgsBuf.String())), &inputObj) != nil || inputObj == nil {
				inputObj = map[string]any{}
			}
			content = append(content, map[string]any{
				"type":  "tool_use",
				"id":    acc.ID,
				"name":  acc.Name,
				"input": inputObj,
			})
		}
		clear(toolsByKey)
		clear(blockIdxToKey)
		toolOrder = nil
		lastToolKey = ""
	}

	resolveOrCreateTool := func(blockIdx uint32, callID, name string, forceNew bool) *anthNonStreamToolAcc {
		trimmedID := strings.TrimSpace(callID)
		if !forceNew {
			if trimmedID != "" {
				if acc, ok := toolsByKey["id:"+trimmedID]; ok {
					if name != "" && acc.Name == "" {
						acc.Name = name
					}
					return acc
				}
			}
			if key, ok := blockIdxToKey[blockIdx]; ok {
				if acc, exists := toolsByKey[key]; exists {
					if trimmedID != "" && acc.ID == "" {
						acc.ID = trimmedID
					}
					if name != "" && acc.Name == "" {
						acc.Name = name
					}
					return acc
				}
			}
			if trimmedID == "" && blockIdx == 0 && lastToolKey != "" {
				if acc, exists := toolsByKey[lastToolKey]; exists {
					return acc
				}
			}
		}
		idVal := trimmedID
		if idVal == "" {
			idVal = fmt.Sprintf("toolu_%d", len(toolOrder))
		}
		key := "id:" + idVal
		if _, collision := toolsByKey[key]; collision {
			key = fmt.Sprintf("idx:%d:%s:%d", blockIdx, idVal, len(toolOrder))
		}
		acc := &anthNonStreamToolAcc{ID: idVal, Name: name}
		toolsByKey[key] = acc
		blockIdxToKey[blockIdx] = key
		toolOrder = append(toolOrder, key)
		lastToolKey = key
		return acc
	}

	for _, ch := range in.GetChunks() {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
			if ch.GetMessageId() != "" {
				msgID = ch.GetMessageId()
			}
			if ch.GetModel() != "" {
				model = ch.GetModel()
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
			flushText()
			flushTools()
			td := ch.GetThinkingDelta()
			if td == "" {
				td = ch.GetSummaryTextDelta()
			}
			thinkBuf.WriteString(td)
			sigBuf.WriteString(ch.GetSignatureDelta())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
			flushThink()
			flushText()
			flushTools()
			content = append(content, map[string]any{
				"type": "redacted_thinking",
				"data": ch.GetRedactedData(),
			})
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			flushThink()
			flushTools()
			textBuf.WriteString(ch.GetTextDelta())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
			flushThink()
			flushTools()
			sawRefusal = true
			rd := ch.GetRefusalDelta()
			if rd == "" {
				rd = ch.GetTextDelta()
			}
			textBuf.WriteString(rd)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
			if rawAnn := strings.TrimSpace(ch.GetAnnotationJson()); rawAnn != "" && json.Valid([]byte(rawAnn)) {
				flushThink()
				flushTools()
				textCitations = append(textCitations, json.RawMessage(rawAnn))
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			flushThink()
			flushText()
			_ = resolveOrCreateTool(ch.GetBlockIndex(), ch.GetToolCallId(), ch.GetToolName(), true)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			flushThink()
			flushText()
			acc := resolveOrCreateTool(ch.GetBlockIndex(), ch.GetToolCallId(), ch.GetToolName(), false)
			acc.ArgsBuf.WriteString(ch.GetArgumentsJsonDelta())
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION:
			flushThink()
			flushText()
			flushTools()
			var cVal any = ch.GetTextDelta()
			if ch.GetTextDelta() == "" {
				cVal = nil
			}
			content = append(content, map[string]any{
				"type":              "compaction",
				"content":           cVal,
				"encrypted_content": ch.GetRedactedData(),
			})
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
			flushThink()
			flushText()
			flushTools()
			content = append(content, nativeItemToAnthropicBlock(ch))
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
			if ch.GetUsage() != nil {
				usage = ch.GetUsage()
			}
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			stopReason = stopReasonToAnthropicWire(ch.GetStopReason())
			if ch.GetStopSequence() != "" {
				stopSequence = ch.GetStopSequence()
			}
		}
	}
	flushThink()
	flushText()
	flushTools()
	if sawRefusal && stopReason == "end_turn" {
		stopReason = "refusal"
	}

	respObj := map[string]any{
		"id":            msgID,
		"type":          "message",
		"role":          "assistant",
		"model":         model,
		"content":       content,
		"stop_reason":   stopReason,
		"stop_sequence": stopSequence,
		"usage": map[string]any{
			"input_tokens":                usage.GetInputTokens(),
			"output_tokens":               usage.GetOutputTokens(),
			"cache_read_input_tokens":     usage.GetCacheReadTokens(),
			"cache_creation_input_tokens": usage.GetCacheWriteTokens(),
			"output_tokens_details":       map[string]any{"thinking_tokens": usage.GetReasoningTokens()},
		},
	}
	b, err := json.Marshal(respObj)
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&mgv1.EncodeInboundStreamResponse{Payload: b, ContentType: "application/json"}), nil
}

func encodeStreamAnthropicInbound(in *mgv1.EncodeInboundStreamRequest, model string) (*connect.Response[mgv1.EncodeInboundStreamResponse], error) {
	var st anthropicEncoderState
	if len(in.GetEncoderState()) > 0 {
		_ = json.Unmarshal(in.GetEncoderState(), &st)
	}
	if st.ID == "" {
		st.ID = "msg_vantaloom"
	}
	if st.Model == "" {
		st.Model = model
	}

	var out bytes.Buffer
	writeSSE := func(evType string, payload map[string]any) {
		payload["type"] = evType
		b, _ := json.Marshal(payload)
		out.WriteString("event: ")
		out.WriteString(evType)
		out.WriteString("\ndata: ")
		out.Write(b)
		out.WriteString("\n\n")
	}

	closeNonToolBlock := func() {
		if st.ActiveKind == "" {
			return
		}
		writeSSE("content_block_stop", map[string]any{"index": st.CurrentIndex})
		st.ActiveKind = ""
	}

	closeAllToolBlocks := func() {
		for _, tb := range st.OpenTools {
			if !tb.HadJSONDelta {
				writeSSE("content_block_delta", map[string]any{
					"index": tb.AnthropicIndex,
					"delta": map[string]any{"type": "input_json_delta", "partial_json": "{}"},
				})
			}
			writeSSE("content_block_stop", map[string]any{"index": tb.AnthropicIndex})
		}
		st.OpenTools = nil
	}

	openNonToolBlock := func(kind string, skeleton map[string]any) {
		closeAllToolBlocks()
		if st.ActiveKind == kind {
			return
		}
		closeNonToolBlock()
		st.CurrentIndex = st.NextIndex
		st.NextIndex++
		st.ActiveKind = kind
		writeSSE("content_block_start", map[string]any{
			"index":         st.CurrentIndex,
			"content_block": skeleton,
		})
	}

	findOpenTool := func(blockIdx uint32, callID string) *anthropicOpenToolBlock {
		trimmedID := strings.TrimSpace(callID)
		if trimmedID != "" {
			for _, tb := range st.OpenTools {
				if tb.ToolCallID == trimmedID {
					return tb
				}
			}
		}
		for _, tb := range st.OpenTools {
			if tb.BlockIndex == blockIdx {
				return tb
			}
		}
		if trimmedID == "" && blockIdx == 0 && len(st.OpenTools) > 0 {
			return st.OpenTools[len(st.OpenTools)-1]
		}
		return nil
	}

	openToolBlock := func(blockIdx uint32, callID, toolName string) *anthropicOpenToolBlock {
		closeNonToolBlock()
		idVal := strings.TrimSpace(callID)
		if idVal == "" {
			idVal = fmt.Sprintf("toolu_%d", st.NextIndex)
		}
		anthIdx := st.NextIndex
		st.NextIndex++
		tb := &anthropicOpenToolBlock{
			BlockIndex:     blockIdx,
			ToolCallID:     idVal,
			ToolName:       toolName,
			AnthropicIndex: anthIdx,
		}
		st.OpenTools = append(st.OpenTools, tb)
		writeSSE("content_block_start", map[string]any{
			"index": anthIdx,
			"content_block": map[string]any{
				"type":  "tool_use",
				"id":    idVal,
				"name":  toolName,
				"input": map[string]any{},
			},
		})
		return tb
	}

	for _, ch := range in.GetChunks() {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
			if ch.GetMessageId() != "" {
				st.ID = ch.GetMessageId()
			}
			if ch.GetModel() != "" {
				st.Model = ch.GetModel()
			}
			writeSSE("message_start", map[string]any{
				"message": map[string]any{
					"id":            st.ID,
					"type":          "message",
					"role":          "assistant",
					"model":         st.Model,
					"content":       []any{},
					"stop_reason":   nil,
					"stop_sequence": nil,
					"usage":         map[string]any{"input_tokens": 0, "output_tokens": 0},
				},
			})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
			td := ch.GetThinkingDelta()
			if td == "" {
				td = ch.GetSummaryTextDelta()
			}
			if td != "" || ch.GetSignatureDelta() != "" {
				openNonToolBlock("thinking", map[string]any{"type": "thinking", "thinking": "", "signature": ""})
				if td != "" {
					writeSSE("content_block_delta", map[string]any{
						"index": st.CurrentIndex,
						"delta": map[string]any{"type": "thinking_delta", "thinking": td},
					})
				}
				if ch.GetSignatureDelta() != "" {
					writeSSE("content_block_delta", map[string]any{
						"index": st.CurrentIndex,
						"delta": map[string]any{"type": "signature_delta", "signature": ch.GetSignatureDelta()},
					})
				}
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
			closeAllToolBlocks()
			closeNonToolBlock()
			idx := st.NextIndex
			st.NextIndex++
			writeSSE("content_block_start", map[string]any{
				"index":         idx,
				"content_block": map[string]any{"type": "redacted_thinking", "data": ch.GetRedactedData()},
			})
			writeSSE("content_block_stop", map[string]any{"index": idx})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			if ch.GetTextDelta() != "" {
				openNonToolBlock("text", map[string]any{"type": "text", "text": ""})
				writeSSE("content_block_delta", map[string]any{
					"index": st.CurrentIndex,
					"delta": map[string]any{"type": "text_delta", "text": ch.GetTextDelta()},
				})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
			rd := ch.GetRefusalDelta()
			if rd == "" {
				rd = ch.GetTextDelta()
			}
			if rd != "" {
				st.SawRefusal = true
				openNonToolBlock("text", map[string]any{"type": "text", "text": ""})
				writeSSE("content_block_delta", map[string]any{
					"index": st.CurrentIndex,
					"delta": map[string]any{"type": "text_delta", "text": rd},
				})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
			if rawAnn := strings.TrimSpace(ch.GetAnnotationJson()); rawAnn != "" && json.Valid([]byte(rawAnn)) {
				openNonToolBlock("text", map[string]any{"type": "text", "text": ""})
				writeSSE("content_block_delta", map[string]any{
					"index": st.CurrentIndex,
					"delta": map[string]any{"type": "citations_delta", "citation": json.RawMessage(rawAnn)},
				})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			_ = openToolBlock(ch.GetBlockIndex(), ch.GetToolCallId(), ch.GetToolName())

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			if ch.GetArgumentsJsonDelta() != "" {
				tb := findOpenTool(ch.GetBlockIndex(), ch.GetToolCallId())
				if tb == nil {
					tb = openToolBlock(ch.GetBlockIndex(), ch.GetToolCallId(), ch.GetToolName())
				}
				tb.HadJSONDelta = true
				writeSSE("content_block_delta", map[string]any{
					"index": tb.AnthropicIndex,
					"delta": map[string]any{"type": "input_json_delta", "partial_json": ch.GetArgumentsJsonDelta()},
				})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION:
			closeAllToolBlocks()
			closeNonToolBlock()
			idx := st.NextIndex
			st.NextIndex++
			writeSSE("content_block_start", map[string]any{
				"index":         idx,
				"content_block": map[string]any{"type": "compaction", "content": nil, "encrypted_content": ""},
			})
			writeSSE("content_block_delta", map[string]any{
				"index": idx,
				"delta": map[string]any{
					"type":              "compaction_delta",
					"content":           ch.GetTextDelta(),
					"encrypted_content": ch.GetRedactedData(),
				},
			})
			writeSSE("content_block_stop", map[string]any{"index": idx})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
			closeAllToolBlocks()
			closeNonToolBlock()
			idx := st.NextIndex
			st.NextIndex++
			writeSSE("content_block_start", map[string]any{
				"index":         idx,
				"content_block": nativeItemToAnthropicBlock(ch),
			})
			writeSSE("content_block_stop", map[string]any{"index": idx})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
			if ch.GetUsage() != nil {
				st.LatestUsage = ch.GetUsage()
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			closeAllToolBlocks()
			closeNonToolBlock()
			u := st.LatestUsage
			if u == nil {
				u = &mgv1.CanonicalUsage{}
			}
			sr := stopReasonToAnthropicWire(ch.GetStopReason())
			if st.SawRefusal && sr == "end_turn" {
				sr = "refusal"
			}
			var stopSeq any
			if ch.GetStopSequence() != "" {
				stopSeq = ch.GetStopSequence()
			}
			writeSSE("message_delta", map[string]any{
				"delta": map[string]any{
					"stop_reason":   sr,
					"stop_sequence": stopSeq,
				},
				"usage": map[string]any{
					"input_tokens":                u.GetInputTokens(),
					"output_tokens":               u.GetOutputTokens(),
					"cache_read_input_tokens":     u.GetCacheReadTokens(),
					"cache_creation_input_tokens": u.GetCacheWriteTokens(),
					"output_tokens_details":       map[string]any{"thinking_tokens": u.GetReasoningTokens()},
				},
			})
			writeSSE("message_stop", map[string]any{})
		}
	}

	nextState, _ := json.Marshal(st)
	return connect.NewResponse(&mgv1.EncodeInboundStreamResponse{
		Payload:          out.Bytes(),
		ContentType:      "text/event-stream; charset=utf-8",
		NextEncoderState: nextState,
	}), nil
}
