package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// sourceResponses marks what came from a Responses client (raw tools, native items, opaque reasoning), so encoders
// pass it through raw only to a Responses upstream.
const sourceResponses = DialectOpenAIResponses

func decodeResponsesInbound(raw []byte) (*mgv1.CanonicalGenerateRequest, bool, error) {
	var body struct {
		Model              string            `json:"model"`
		Instructions       string            `json:"instructions"`
		Stream             bool              `json:"stream"`
		StreamID           string            `json:"stream_id"`
		Generate           *bool             `json:"generate"`
		Store              *bool             `json:"store"`
		PreviousResponseID string            `json:"previous_response_id"`
		Conversation       json.RawMessage   `json:"conversation"`
		ContextManagement  json.RawMessage   `json:"context_management"`
		MaxOutputTokens    uint32            `json:"max_output_tokens"`
		Temperature        *float64          `json:"temperature"`
		TopP               *float64          `json:"top_p"`
		Truncation         string            `json:"truncation"`
		Include            []string          `json:"include"`
		ServiceTier        string            `json:"service_tier"`
		PromptCacheKey     string            `json:"prompt_cache_key"`
		PromptCacheRet     string            `json:"prompt_cache_retention"`
		SafetyIdentifier   string            `json:"safety_identifier"`
		ParallelToolCalls  *bool             `json:"parallel_tool_calls"`
		Metadata           map[string]string `json:"metadata"`
		ToolChoice         json.RawMessage   `json:"tool_choice"`
		Reasoning          *struct {
			Effort  json.RawMessage `json:"effort"`
			Summary string          `json:"summary"`
		} `json:"reasoning"`
		Text *struct {
			Verbosity string `json:"verbosity"`
			Format    *struct {
				Type   string          `json:"type"`
				Name   string          `json:"name"`
				Strict *bool           `json:"strict"`
				Schema json.RawMessage `json:"schema"`
			} `json:"format"`
		} `json:"text"`
		Input json.RawMessage   `json:"input"`
		Tools []json.RawMessage `json:"tools"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return nil, false, err
	}

	canon := &mgv1.CanonicalGenerateRequest{
		Model:                 body.Model,
		MaxOutputTokens:       body.MaxOutputTokens,
		Temperature:           body.Temperature,
		TopP:                  body.TopP,
		PreviousResponseId:    body.PreviousResponseID,
		StreamId:              body.StreamID,
		Generate:              body.Generate,
		Store:                 body.Store,
		Truncation:            body.Truncation,
		Include:               body.Include,
		PromptCacheKey:        body.PromptCacheKey,
		PromptCacheRetention:  normalizeCacheRetention(body.PromptCacheRet),
		SafetyIdentifier:      body.SafetyIdentifier,
		ParallelToolCalls:     body.ParallelToolCalls,
		Metadata:              body.Metadata,
		ContextManagementJson: string(body.ContextManagement),
	}
	if len(body.Conversation) > 0 {
		var convStr string
		var convObj struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(body.Conversation, &convStr) == nil && convStr != "" {
			canon.ConversationId = convStr
		} else if json.Unmarshal(body.Conversation, &convObj) == nil && convObj.ID != "" {
			canon.ConversationId = convObj.ID
		}
	}
	if body.Instructions != "" {
		canon.System = append(canon.System, &mgv1.CanonicalContentBlock{
			Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
			Text: body.Instructions,
		})
	}
	if body.Reasoning != nil {
		effort := ""
		if trimmed := bytes.TrimSpace(body.Reasoning.Effort); len(trimmed) > 0 && string(trimmed) != "null" {
			if json.Unmarshal(trimmed, &effort) != nil {
				// Codex serialises a custom effort level as a number; there is no such level on any upstream.
				return nil, false, fmt.Errorf("reasoning.effort 是 %s，网关只认 none / minimal / low / medium / high / xhigh 这样的档位名 / "+
					"reasoning.effort is %s; the gateway takes a level name (none, minimal, low, medium, high, xhigh)", trimmed, trimmed)
			}
		}
		if effort != "" || body.Reasoning.Summary != "" {
			th := &mgv1.CanonicalThinkingConfig{
				Effort:  wireStringToEffort(effort),
				Enabled: effort != "none",
			}
			if th.Enabled {
				th.Mode = mgv1.ThinkingMode_THINKING_MODE_ENABLED
			} else {
				th.Mode = mgv1.ThinkingMode_THINKING_MODE_DISABLED
			}
			switch body.Reasoning.Summary {
			case "concise":
				th.SummaryMode = mgv1.ReasoningSummaryMode_REASONING_SUMMARY_MODE_CONCISE
			case "detailed":
				th.SummaryMode = mgv1.ReasoningSummaryMode_REASONING_SUMMARY_MODE_DETAILED
			case "auto":
				th.SummaryMode = mgv1.ReasoningSummaryMode_REASONING_SUMMARY_MODE_AUTO
			}
			canon.Thinking = th
		}
	}
	if body.Text != nil {
		switch body.Text.Verbosity {
		case "low":
			canon.Verbosity = mgv1.OutputVerbosity_OUTPUT_VERBOSITY_LOW
		case "medium":
			canon.Verbosity = mgv1.OutputVerbosity_OUTPUT_VERBOSITY_MEDIUM
		case "high":
			canon.Verbosity = mgv1.OutputVerbosity_OUTPUT_VERBOSITY_HIGH
		}
		if body.Text.Format != nil {
			canon.ResponseFormatType = body.Text.Format.Type
			if len(body.Text.Format.Schema) > 0 {
				canon.ResponseSchemaName = body.Text.Format.Name
				canon.ResponseSchemaStrict = body.Text.Format.Strict
				canon.ResponseJsonSchema = string(body.Text.Format.Schema)
			}
		}
	}
	decodeResponsesToolChoice(body.ToolChoice, canon)

	var plainInput string
	if json.Unmarshal(body.Input, &plainInput) == nil && plainInput != "" {
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER,
			Blocks: []*mgv1.CanonicalContentBlock{
				{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: plainInput},
			},
		})
	} else {
		var items []map[string]json.RawMessage
		if json.Unmarshal(body.Input, &items) == nil {
			for _, rawItem := range items {
				decodeResponsesInputItem(rawItem, canon)
			}
		}
	}

	canon.Tools = append(canon.Tools, decodeResponsesTools(body.Tools)...)
	return canon, body.Stream, nil
}

// decodeResponsesInputItem turns one Responses input item into canonical messages / tools.
func decodeResponsesInputItem(rawItem map[string]json.RawMessage, canon *mgv1.CanonicalGenerateRequest) {
	var itemType, role, phase string
	_ = json.Unmarshal(rawItem["type"], &itemType)
	_ = json.Unmarshal(rawItem["role"], &role)
	_ = json.Unmarshal(rawItem["phase"], &phase)
	str := func(key string) string {
		var s string
		_ = json.Unmarshal(rawItem[key], &s)
		return s
	}

	switch itemType {
	case "reasoning":
		var sums []struct {
			Text string `json:"text"`
		}
		_ = json.Unmarshal(rawItem["summary"], &sums)
		var sumTexts []string
		for _, s := range sums {
			sumTexts = append(sumTexts, s.Text)
		}
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role:   mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
			Blocks: decodeReasoningItem(str("id"), str("encrypted_content"), sumTexts),
		})
	case "function_call":
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
			Blocks: []*mgv1.CanonicalContentBlock{{
				Kind:          mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE,
				ToolCallId:    str("call_id"),
				ItemId:        str("id"),
				ToolName:      str("name"),
				ArgumentsJson: str("arguments"),
				ToolNamespace: str("namespace"),
			}},
		})
	case "custom_tool_call":
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
			Blocks: []*mgv1.CanonicalContentBlock{{
				Kind:             mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE,
				ToolCallId:       str("call_id"),
				ItemId:           str("id"),
				ToolName:         str("name"),
				ArgumentsJson:    str("input"),
				ToolNamespace:    str("namespace"),
				IsCustomFreeform: true,
			}},
		})
	case "function_call_output", "custom_tool_call_output":
		callID := str("call_id")
		var result *mgv1.CanonicalContentBlock
		var outStr string
		if json.Unmarshal(rawItem["output"], &outStr) == nil {
			result = &mgv1.CanonicalContentBlock{
				Kind:             mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT,
				ToolCallId:       callID,
				Text:             outStr,
				IsCustomFreeform: itemType == "custom_tool_call_output",
			}
		} else {
			result = &mgv1.CanonicalContentBlock{
				Kind:             mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT,
				ToolCallId:       callID,
				NestedBlocks:     decodeResponsesContentParts(rawItem["output"]),
				IsCustomFreeform: itemType == "custom_tool_call_output",
			}
		}
		if strings.TrimSpace(callID) == "" {
			// An output no call is waiting for (Codex heartbeats / injected notes): kept as user text instead of being
			// dropped as an orphan result (L76 §4 #17e).
			canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
				Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
				Blocks: orphanOutputAsUserBlocks(result),
			})
			return
		}
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role:   mgv1.CanonicalRole_CANONICAL_ROLE_TOOL,
			Blocks: []*mgv1.CanonicalContentBlock{result},
		})
	case "compaction":
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
			Blocks: []*mgv1.CanonicalContentBlock{{
				Kind:         mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION,
				RedactedData: str("encrypted_content"),
			}},
		})
	case "additional_tools":
		// Responses-Lite puts tools in an input item instead of the top level; every upstream gets them as tools.
		var tools []json.RawMessage
		_ = json.Unmarshal(rawItem["tools"], &tools)
		canon.Tools = append(canon.Tools, decodeResponsesTools(tools)...)
	case "agent_message":
		// A message between Codex agents. A Responses upstream gets the item as it was; every other upstream gets it as
		// user text naming who wrote it to whom (L76 §4 #17d).
		rawBytes, _ := json.Marshal(rawItem)
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER,
			Blocks: []*mgv1.CanonicalContentBlock{{
				Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM,
				NativeItemType:  itemType,
				RawJson:         string(rawBytes),
				Text:            agentMessageText(rawItem),
				SourceDialectId: sourceResponses,
			}},
		})
	default:
		if role != "" {
			blocks := decodeResponsesContentParts(rawItem["content"])
			cRole := mgv1.CanonicalRole_CANONICAL_ROLE_USER
			switch role {
			case "assistant":
				cRole = mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT
			case "system":
				cRole = mgv1.CanonicalRole_CANONICAL_ROLE_SYSTEM
			case "developer":
				cRole = mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER
			}
			canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
				Role:   cRole,
				Blocks: blocks,
				Phase:  phase,
			})
			return
		}
		rawBytes, _ := json.Marshal(rawItem)
		canon.Messages = append(canon.Messages, &mgv1.CanonicalMessage{
			Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
			Blocks: []*mgv1.CanonicalContentBlock{{
				Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM,
				NativeItemType:  itemType,
				RawJson:         string(rawBytes),
				SourceDialectId: sourceResponses,
			}},
		})
	}
}

// orphanOutputAsUserBlocks is a call-id-less output as user content: its text (and any images) as they were.
func orphanOutputAsUserBlocks(result *mgv1.CanonicalContentBlock) []*mgv1.CanonicalContentBlock {
	var out []*mgv1.CanonicalContentBlock
	if result.GetText() != "" {
		out = append(out, &mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: result.GetText()})
	}
	out = append(out, result.GetNestedBlocks()...)
	if len(out) == 0 {
		out = append(out, &mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "(empty tool output)"})
	}
	return out
}

// agentMessageText renders an agent_message item: who wrote it to whom, then its text.
func agentMessageText(rawItem map[string]json.RawMessage) string {
	var author, recipient string
	_ = json.Unmarshal(rawItem["author"], &author)
	_ = json.Unmarshal(rawItem["recipient"], &recipient)
	var text strings.Builder
	for _, b := range decodeResponsesContentParts(rawItem["content"]) {
		if b.GetText() != "" {
			if text.Len() > 0 {
				text.WriteString("\n")
			}
			text.WriteString(b.GetText())
		}
	}
	if text.Len() == 0 {
		var s string
		if json.Unmarshal(rawItem["message"], &s) == nil {
			text.WriteString(s)
		}
	}
	header := "[agent message"
	if author != "" {
		header += " from " + author
	}
	if recipient != "" {
		header += " to " + recipient
	}
	return header + "]\n" + text.String()
}

// decodeResponsesToolChoice reads `tool_choice`: "auto" / "none" / "required", {"type":"function"|"custom","name"},
// {"type":"allowed_tools","mode","tools":[…]}. A hosted-tool choice ({"type":"web_search"}) is left as auto.
func decodeResponsesToolChoice(raw json.RawMessage, canon *mgv1.CanonicalGenerateRequest) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return
	}
	var mode string
	if json.Unmarshal(trimmed, &mode) == nil {
		switch mode {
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
		Type  string `json:"type"`
		Name  string `json:"name"`
		Mode  string `json:"mode"`
		Tools []struct {
			Type string `json:"type"`
			Name string `json:"name"`
		} `json:"tools"`
	}
	if json.Unmarshal(trimmed, &obj) != nil {
		return
	}
	switch obj.Type {
	case "function", "custom":
		if obj.Name != "" {
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NAMED
			canon.ToolChoiceName = obj.Name
		}
	case "allowed_tools":
		for _, t := range obj.Tools {
			if t.Name != "" {
				canon.AllowedToolNames = append(canon.AllowedToolNames, t.Name)
			}
		}
		if len(canon.AllowedToolNames) > 0 {
			canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_ALLOWED_TOOLS
		}
	default:
		canon.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_AUTO
	}
}

// decodeResponsesTools reads a Responses tool list (top-level `tools`, or an `additional_tools` item's).
func decodeResponsesTools(raws []json.RawMessage) []*mgv1.CanonicalToolDefinition {
	var out []*mgv1.CanonicalToolDefinition
	for _, rawT := range raws {
		var tObj struct {
			Type         string          `json:"type"`
			Name         string          `json:"name"`
			Description  string          `json:"description"`
			Parameters   json.RawMessage `json:"parameters"`
			Strict       *bool           `json:"strict"`
			Format       json.RawMessage `json:"format"`
			DeferLoading bool            `json:"defer_loading"`
			Function     *struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				Parameters  json.RawMessage `json:"parameters"`
				Strict      *bool           `json:"strict"`
			} `json:"function"`
		}
		if json.Unmarshal(rawT, &tObj) != nil {
			continue
		}
		var td []*mgv1.CanonicalToolDefinition
		switch tObj.Type {
		case "function":
			nm, desc, params, st := tObj.Name, tObj.Description, tObj.Parameters, tObj.Strict
			if nm == "" && tObj.Function != nil {
				nm, desc, params, st = tObj.Function.Name, tObj.Function.Description, tObj.Function.Parameters, tObj.Function.Strict
			}
			fn := &mgv1.CanonicalToolDefinition{
				Kind:            mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION,
				Name:            nm,
				Description:     desc,
				InputSchemaJson: string(params),
				DeferLoading:    tObj.DeferLoading,
				RawToolJson:     string(rawT),
			}
			if st != nil {
				fn.Strict = *st
				fn.StrictMode = st
			}
			td = append(td, fn)
		case "custom":
			td = append(td, &mgv1.CanonicalToolDefinition{
				Kind:             mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM,
				Name:             tObj.Name,
				Description:      tObj.Description,
				CustomFormatJson: string(tObj.Format),
				RawToolJson:      string(rawT),
			})
		case "web_search", "web_search_preview", "web_search_2025_08_26":
			td = append(td, &mgv1.CanonicalToolDefinition{
				Kind:        mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH,
				Name:        "web_search",
				RawToolJson: string(rawT),
			})
		case "tool_search":
			td = append(td, &mgv1.CanonicalToolDefinition{
				Kind:        mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_TOOL_SEARCH,
				Name:        "tool_search",
				RawToolJson: string(rawT),
			})
		case "image_generation":
			td = append(td, &mgv1.CanonicalToolDefinition{
				Kind:        mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_IMAGE_GENERATION,
				Name:        "image_generation",
				RawToolJson: string(rawT),
			})
		case "namespace":
			td = append(td, decodeResponsesNamespaceTool(tObj.Name, tObj.Description, rawT)...)
		default:
			td = append(td, &mgv1.CanonicalToolDefinition{
				Kind:        mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_MCP,
				Name:        defaultIfEmpty(tObj.Name, tObj.Type),
				RawToolJson: string(rawT),
			})
		}
		for _, d := range td {
			d.SourceDialectId = sourceResponses
		}
		out = append(out, td...)
	}
	return out
}

// decodeReasoningItem reads a replayed reasoning item:
//   - a sealed envelope (llmwire.OpenReasoning) is the reasoning another kind of upstream produced, restored with its
//     signature / redacted data and origin, so it goes back to that kind of upstream intact (L76 §6-4);
//   - an OpenAI encrypted_content is opaque reasoning only a Responses upstream can read, its summary alongside;
//   - a summary alone is thinking text (DeepSeek / Kimi want it back as reasoning_content in a tool loop).
func decodeReasoningItem(id, encrypted string, summaries []string) []*mgv1.CanonicalContentBlock {
	if env, ok := llmwire.OpenReasoning(encrypted); ok {
		var out []*mgv1.CanonicalContentBlock
		if env.Thinking != "" || env.Signature != "" {
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING,
				ItemId:          id,
				Thinking:        env.Thinking,
				Signature:       env.Signature,
				SourceDialectId: env.Dialect,
				SourceRouteId:   env.Route,
			})
		}
		if env.Redacted != "" {
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING,
				ItemId:          id,
				RedactedData:    env.Redacted,
				SourceDialectId: env.Dialect,
				SourceRouteId:   env.Route,
			})
		}
		return out
	}
	if encrypted == "" {
		if text := strings.TrimSpace(strings.Join(summaries, "\n")); text != "" {
			return []*mgv1.CanonicalContentBlock{{
				Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING,
				ItemId:          id,
				Thinking:        text,
				SourceDialectId: sourceResponses,
			}}
		}
		return nil
	}
	return []*mgv1.CanonicalContentBlock{{
		Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING,
		ItemId:          id,
		RedactedData:    encrypted,
		SummaryTexts:    summaries,
		SourceDialectId: sourceResponses,
	}}
}

func decodeResponsesContentParts(raw json.RawMessage) []*mgv1.CanonicalContentBlock {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: s}}
	}
	var parts []struct {
		Type        string          `json:"type"`
		Text        string          `json:"text"`
		Refusal     string          `json:"refusal"`
		ImageURL    string          `json:"image_url"`
		FileID      string          `json:"file_id"`
		Filename    string          `json:"filename"`
		FileData    string          `json:"file_data"`
		FileURL     string          `json:"file_url"`
		Detail      string          `json:"detail"`
		Annotations json.RawMessage `json:"annotations"`
	}
	if json.Unmarshal(raw, &parts) != nil {
		return nil
	}
	var out []*mgv1.CanonicalContentBlock
	for _, p := range parts {
		switch p.Type {
		case "input_image":
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind:     mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE,
				MediaUrl: p.ImageURL,
				FileId:   p.FileID,
				Detail:   p.Detail,
			})
		case "input_file":
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind:     mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT,
				FileId:   p.FileID,
				Filename: p.Filename,
				MediaUrl: defaultIfEmpty(p.FileData, p.FileURL),
			})
		case "refusal":
			out = append(out, &mgv1.CanonicalContentBlock{
				Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL,
				Text: p.Refusal,
			})
		default:
			if p.Text != "" {
				blk := &mgv1.CanonicalContentBlock{
					Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
					Text: p.Text,
				}
				if trimmedAnns := strings.TrimSpace(string(p.Annotations)); trimmedAnns != "" && trimmedAnns != "[]" && trimmedAnns != "null" {
					blk.CitationsJson = trimmedAnns
				}
				out = append(out, blk)
			}
		}
	}
	return out
}

type respInboundToolAcc struct {
	item     map[string]any
	argsBuf  strings.Builder
	isCustom bool
}

type responsesActiveToolState struct {
	OutputIndex int            `json:"outputIndex"`
	BlockIndex  uint32         `json:"blockIndex"`
	CallID      string         `json:"callId"`
	Item        map[string]any `json:"item"`
	Args        string         `json:"args"`
	IsCustom    bool           `json:"isCustom"`
	Closed      bool           `json:"closed"`
}

// reasoningSeal gathers one reasoning item's opaque parts: an OpenAI encrypted_content goes back as it is, an Anthropic
// signature / redacted data is sealed into the item's encrypted_content (llmwire.SealReasoning) so the Responses client
// replays it to us and the next turn can send it back to its own kind of upstream (L76 §6-4).
type reasoningSeal struct {
	Think    string `json:"think,omitempty"`
	Sig      string `json:"sig,omitempty"`
	Redacted string `json:"redacted,omitempty"`
	Enc      string `json:"enc,omitempty"`
	Source   string `json:"source,omitempty"`
	Route    string `json:"route,omitempty"`
}

func (r *reasoningSeal) noteSource(ch *mgv1.CanonicalStreamChunk) {
	if r.Source == "" {
		r.Source = ch.GetSourceDialectId()
	}
	if r.Route == "" {
		r.Route = ch.GetSourceRouteId()
	}
}

func (r *reasoningSeal) noteThinking(ch *mgv1.CanonicalStreamChunk) {
	r.noteSource(ch)
	r.Think += ch.GetThinkingDelta()
	r.Sig += ch.GetSignatureDelta()
}

func (r *reasoningSeal) noteRedacted(ch *mgv1.CanonicalStreamChunk) {
	r.noteSource(ch)
	if isResponsesSource(ch.GetSourceDialectId()) {
		r.Enc = ch.GetRedactedData()
	} else {
		r.Redacted = ch.GetRedactedData()
	}
}

// holdsForeignOpaque: the item already carries another family's signature / redacted data (a second one starts a new item).
func (r *reasoningSeal) holdsForeignOpaque() bool {
	return !isResponsesSource(r.Source) && (r.Sig != "" || r.Redacted != "")
}

func (r *reasoningSeal) encryptedContent() string {
	if llmwire.NeedsReasoningEnvelope(r.Source, r.Sig, r.Redacted) {
		return llmwire.SealReasoning(llmwire.ReasoningEnvelope{
			Thinking:  r.Think,
			Signature: r.Sig,
			Redacted:  r.Redacted,
			Dialect:   r.Source,
			Route:     r.Route,
		})
	}
	return r.Enc
}

func isResponsesSource(dialect string) bool {
	return dialect == "" || dialect == DialectOpenAIResponses
}

// responsesItemID is a unique item id within a response (and across responses: it carries the response's id), the
// same for the streamed and the non-streamed answer (L76 §4 #42).
func responsesItemID(prefix, responseID string, outIdx int) string {
	suffix := strings.TrimPrefix(responseID, "resp_")
	var b strings.Builder
	for _, c := range suffix {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			b.WriteRune(c)
		}
	}
	if b.Len() > 40 {
		return fmt.Sprintf("%s_%s_%d", prefix, b.String()[:40], outIdx)
	}
	return fmt.Sprintf("%s_%s_%d", prefix, b.String(), outIdx)
}

type responsesEncoderState struct {
	ID               string                      `json:"id"`
	Model            string                      `json:"model"`
	Seq              int                         `json:"seq"`
	NextOutputIndex  int                         `json:"nextOutputIndex"`
	OutputItemsByIdx map[int]map[string]any      `json:"outputItemsByIdx,omitempty"`
	ReasoningOpened  bool                        `json:"reasoningOpened"`
	ReasoningIdx     int                         `json:"reasoningIdx"`
	ReasoningID      string                      `json:"reasoningId,omitempty"`
	ReasoningBuf     string                      `json:"reasoningBuf,omitempty"`
	ReasoningPart    bool                        `json:"reasoningPart,omitempty"`
	Seal             reasoningSeal               `json:"seal"`
	MsgOpened        bool                        `json:"msgOpened"`
	MsgIdx           int                         `json:"msgIdx"`
	MsgID            string                      `json:"msgId,omitempty"`
	TextBuf          string                      `json:"textBuf,omitempty"`
	RefusalBuf       string                      `json:"refusalBuf,omitempty"`
	Annotations      []any                       `json:"annotations,omitempty"`
	ActiveTools      []*responsesActiveToolState `json:"activeTools,omitempty"`
	LatestUsage      *mgv1.CanonicalUsage        `json:"latestUsage,omitempty"`
}

func encodeResponsesInbound(req *mgv1.EncodeInboundStreamRequest) (*mgv1.EncodeInboundStreamResponse, error) {
	model := req.GetRequestedModel()
	if !req.GetStream() {
		return encodeResponsesInboundNonStream(req, model)
	}
	return encodeResponsesInboundStream(req, model)
}

func encodeResponsesInboundNonStream(req *mgv1.EncodeInboundStreamRequest, model string) (*mgv1.EncodeInboundStreamResponse, error) {
	type orderedSlot struct {
		direct map[string]any
		tool   *respInboundToolAcc
	}
	var slots []orderedSlot
	toolsByIdx := make(map[uint32]*respInboundToolAcc)
	toolsByID := make(map[string]*respInboundToolAcc)

	var textAcc, refusalAcc, thinkAcc strings.Builder
	var reasoningID string
	var seal reasoningSeal
	var annotations []any
	usage := &mgv1.CanonicalUsage{}
	respID := "resp_vantaloom"
	for _, ch := range req.GetChunks() {
		if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START {
			respID = defaultIfEmpty(ch.GetResponseId(), defaultIfEmpty(ch.GetMessageId(), respID))
			break
		}
	}
	status := "completed"
	var incompleteDetails any

	flushReasoning := func() {
		enc := seal.encryptedContent()
		if thinkAcc.Len() == 0 && enc == "" {
			return
		}
		summaries := []any{}
		if thinkAcc.Len() > 0 {
			summaries = []any{map[string]any{"type": "summary_text", "text": thinkAcc.String()}}
		}
		rItem := map[string]any{
			"id":      defaultIfEmpty(reasoningID, responsesItemID("rs", respID, len(slots))),
			"type":    "reasoning",
			"status":  "completed",
			"summary": summaries,
		}
		if enc != "" {
			rItem["encrypted_content"] = enc
		}
		slots = append(slots, orderedSlot{direct: rItem})
		thinkAcc.Reset()
		reasoningID = ""
		seal = reasoningSeal{}
	}

	flushMessage := func() {
		if textAcc.Len() == 0 && refusalAcc.Len() == 0 && len(annotations) == 0 {
			return
		}
		var content []map[string]any
		if textAcc.Len() > 0 || len(annotations) > 0 {
			anns := annotations
			if anns == nil {
				anns = []any{}
			}
			content = append(content, map[string]any{
				"type":        "output_text",
				"text":        textAcc.String(),
				"annotations": anns,
			})
		}
		if refusalAcc.Len() > 0 {
			content = append(content, map[string]any{
				"type":    "refusal",
				"refusal": refusalAcc.String(),
			})
		}
		slots = append(slots, orderedSlot{direct: map[string]any{
			"id":      responsesItemID("msg", respID, len(slots)),
			"type":    "message",
			"status":  "completed",
			"role":    "assistant",
			"content": content,
		}})
		textAcc.Reset()
		refusalAcc.Reset()
		annotations = nil
	}

	for _, ch := range req.GetChunks() {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
			model = defaultIfEmpty(ch.GetModel(), model)

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
			if seal.holdsForeignOpaque() && ch.GetThinkingDelta() != "" {
				flushReasoning() // a new thinking block after a signed one
			}
			if thTxt := defaultIfEmpty(ch.GetSummaryTextDelta(), ch.GetThinkingDelta()); thTxt != "" {
				thinkAcc.WriteString(thTxt)
			}
			seal.noteThinking(ch)
			if ch.GetItemId() != "" && reasoningID == "" {
				reasoningID = ch.GetItemId()
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
			if ch.GetRedactedData() != "" {
				if seal.Enc != "" || seal.holdsForeignOpaque() {
					flushReasoning()
				}
				reasoningID = defaultIfEmpty(ch.GetItemId(), reasoningID)
				seal.noteRedacted(ch)
				flushReasoning()
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			flushReasoning()
			textAcc.WriteString(ch.GetTextDelta())

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
			flushReasoning()
			refusalAcc.WriteString(ch.GetRefusalDelta())

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
			if ch.GetAnnotationJson() != "" {
				var ann any
				if json.Unmarshal([]byte(ch.GetAnnotationJson()), &ann) == nil {
					annotations = append(annotations, ann)
				}
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION:
			flushReasoning()
			flushMessage()
			if ch.GetRedactedData() != "" {
				slots = append(slots, orderedSlot{direct: map[string]any{
					"id":                defaultIfEmpty(ch.GetItemId(), responsesItemID("cmp", respID, len(slots))),
					"type":              "compaction",
					"encrypted_content": ch.GetRedactedData(),
				}})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
			flushReasoning()
			flushMessage()
			var rawItem map[string]any
			if ch.GetNativeItemJson() != "" && json.Unmarshal([]byte(ch.GetNativeItemJson()), &rawItem) == nil && rawItem != nil {
				slots = append(slots, orderedSlot{direct: rawItem})
			} else if ch.GetNativeItemType() != "" {
				slots = append(slots, orderedSlot{direct: map[string]any{
					"id":     defaultIfEmpty(ch.GetItemId(), responsesItemID("nat", respID, len(slots))),
					"type":   ch.GetNativeItemType(),
					"status": "completed",
				}})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			flushReasoning()
			flushMessage()
			acc := &respInboundToolAcc{isCustom: ch.GetIsCustomFreeform()}
			if acc.isCustom {
				acc.item = map[string]any{
					"id":      defaultIfEmpty(ch.GetItemId(), "ctc_"+ch.GetToolCallId()),
					"type":    "custom_tool_call",
					"status":  "completed",
					"call_id": ch.GetToolCallId(),
					"name":    ch.GetToolName(),
				}
			} else {
				acc.item = map[string]any{
					"id":      defaultIfEmpty(ch.GetItemId(), "fc_"+ch.GetToolCallId()),
					"type":    "function_call",
					"status":  "completed",
					"call_id": ch.GetToolCallId(),
					"name":    ch.GetToolName(),
				}
			}
			if ns := ch.GetToolNamespace(); ns != "" {
				acc.item["namespace"] = ns
			}
			toolsByIdx[ch.GetBlockIndex()] = acc
			if ch.GetToolCallId() != "" {
				toolsByID[ch.GetToolCallId()] = acc
			}
			slots = append(slots, orderedSlot{tool: acc})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			var acc *respInboundToolAcc
			if ch.GetToolCallId() != "" {
				acc = toolsByID[ch.GetToolCallId()]
			}
			if acc == nil {
				acc = toolsByIdx[ch.GetBlockIndex()]
			}
			if acc == nil {
				for i := len(slots) - 1; i >= 0; i-- {
					if slots[i].tool != nil {
						acc = slots[i].tool
						break
					}
				}
			}
			if acc != nil {
				acc.argsBuf.WriteString(ch.GetArgumentsJsonDelta())
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
			if ch.GetUsage() != nil {
				usage = ch.GetUsage()
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			switch ch.GetStopReason() {
			case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS:
				status = "incomplete"
				incompleteDetails = map[string]any{"reason": defaultIfEmpty(ch.GetIncompleteReason(), "max_output_tokens")}
			case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_CONTENT_FILTER:
				status = "incomplete"
				incompleteDetails = map[string]any{"reason": "content_filter"}
			}
		}
	}
	flushReasoning()
	flushMessage()

	outputItems := make([]map[string]any, 0, len(slots))
	for _, s := range slots {
		if s.tool != nil {
			if s.tool.isCustom {
				s.tool.item["input"] = s.tool.argsBuf.String()
			} else {
				s.tool.item["arguments"] = llmwire.WireSafeToolArguments(s.tool.argsBuf.String())
			}
			outputItems = append(outputItems, s.tool.item)
		} else if s.direct != nil {
			outputItems = append(outputItems, s.direct)
		}
	}

	respObj := map[string]any{
		"id":                 respID,
		"object":             "response",
		"status":             status,
		"incomplete_details": incompleteDetails,
		"model":              model,
		"output":             outputItems,
		"usage":              buildResponsesUsageMap(usage),
	}
	b, err := json.Marshal(respObj)
	return &mgv1.EncodeInboundStreamResponse{Payload: b, ContentType: "application/json"}, err
}

func encodeResponsesInboundStream(req *mgv1.EncodeInboundStreamRequest, model string) (*mgv1.EncodeInboundStreamResponse, error) {
	var st responsesEncoderState
	if len(req.GetEncoderState()) > 0 {
		_ = json.Unmarshal(req.GetEncoderState(), &st)
	}
	if st.ID == "" {
		st.ID = "resp_vantaloom"
	}
	if st.Model == "" {
		st.Model = model
	}
	if st.OutputItemsByIdx == nil {
		st.OutputItemsByIdx = make(map[int]map[string]any)
	}

	var out bytes.Buffer
	emitSSE := func(evType string, payload map[string]any) {
		payload["type"] = evType
		payload["sequence_number"] = st.Seq
		st.Seq++
		b, _ := json.Marshal(payload)
		out.WriteString("event: ")
		out.WriteString(evType)
		out.WriteString("\ndata: ")
		out.Write(b)
		out.WriteString("\n\n")
	}

	allocOutIdx := func() int {
		idx := st.NextOutputIndex
		st.NextOutputIndex++
		return idx
	}

	openReasoning := func(itemID string) {
		if st.ReasoningOpened {
			return
		}
		st.ReasoningIdx = allocOutIdx()
		st.ReasoningID = defaultIfEmpty(itemID, responsesItemID("rs", st.ID, st.ReasoningIdx))
		st.ReasoningOpened = true
		emitSSE("response.output_item.added", map[string]any{
			"output_index": st.ReasoningIdx,
			"item": map[string]any{
				"id":      st.ReasoningID,
				"type":    "reasoning",
				"status":  "in_progress",
				"summary": []any{},
			},
		})
	}

	closeOpenReasoning := func() {
		if !st.ReasoningOpened {
			return
		}
		summaries := []any{}
		if st.ReasoningBuf != "" {
			emitSSE("response.reasoning_summary_text.done", map[string]any{
				"item_id":       st.ReasoningID,
				"output_index":  st.ReasoningIdx,
				"summary_index": 0,
				"text":          st.ReasoningBuf,
			})
			part := map[string]any{"type": "summary_text", "text": st.ReasoningBuf}
			emitSSE("response.reasoning_summary_part.done", map[string]any{
				"item_id":       st.ReasoningID,
				"output_index":  st.ReasoningIdx,
				"summary_index": 0,
				"part":          part,
			})
			summaries = []any{part}
		}
		rItem := map[string]any{
			"id":      st.ReasoningID,
			"type":    "reasoning",
			"status":  "completed",
			"summary": summaries,
		}
		if enc := st.Seal.encryptedContent(); enc != "" {
			rItem["encrypted_content"] = enc
		}
		emitSSE("response.output_item.done", map[string]any{
			"output_index": st.ReasoningIdx,
			"item":         rItem,
		})
		st.OutputItemsByIdx[st.ReasoningIdx] = rItem
		st.ReasoningOpened = false
		st.ReasoningBuf = ""
		st.ReasoningPart = false
		st.Seal = reasoningSeal{}
		st.ReasoningID = ""
	}

	ensureOpenMessage := func() {
		if st.MsgOpened {
			return
		}
		st.MsgIdx = allocOutIdx()
		st.MsgID = responsesItemID("msg", st.ID, st.MsgIdx)
		st.MsgOpened = true
		emitSSE("response.output_item.added", map[string]any{
			"output_index": st.MsgIdx,
			"item": map[string]any{
				"id":      st.MsgID,
				"type":    "message",
				"status":  "in_progress",
				"role":    "assistant",
				"content": []any{},
			},
		})
		emitSSE("response.content_part.added", map[string]any{
			"item_id":       st.MsgID,
			"output_index":  st.MsgIdx,
			"content_index": 0,
			"part":          map[string]any{"type": "output_text", "text": "", "annotations": []any{}},
		})
	}

	closeOpenMessage := func() {
		if !st.MsgOpened {
			return
		}
		var content []map[string]any
		if st.TextBuf != "" || len(st.Annotations) > 0 || st.RefusalBuf == "" {
			anns := st.Annotations
			if anns == nil {
				anns = []any{}
			}
			part := map[string]any{
				"type":        "output_text",
				"text":        st.TextBuf,
				"annotations": anns,
			}
			content = append(content, part)
			emitSSE("response.output_text.done", map[string]any{
				"item_id":       st.MsgID,
				"output_index":  st.MsgIdx,
				"content_index": 0,
				"text":          st.TextBuf,
			})
			emitSSE("response.content_part.done", map[string]any{
				"item_id":       st.MsgID,
				"output_index":  st.MsgIdx,
				"content_index": 0,
				"part":          part,
			})
		}
		if st.RefusalBuf != "" {
			content = append(content, map[string]any{
				"type":    "refusal",
				"refusal": st.RefusalBuf,
			})
			emitSSE("response.refusal.done", map[string]any{
				"item_id":       st.MsgID,
				"output_index":  st.MsgIdx,
				"content_index": len(content) - 1,
				"refusal":       st.RefusalBuf,
			})
		}
		msgItem := map[string]any{
			"id":      st.MsgID,
			"type":    "message",
			"status":  "completed",
			"role":    "assistant",
			"content": content,
		}
		emitSSE("response.output_item.done", map[string]any{
			"output_index": st.MsgIdx,
			"item":         msgItem,
		})
		st.OutputItemsByIdx[st.MsgIdx] = msgItem
		st.MsgOpened = false
		st.TextBuf = ""
		st.RefusalBuf = ""
		st.Annotations = nil
	}

	closeAllActiveTools := func() {
		for _, t := range st.ActiveTools {
			if t.Closed {
				continue
			}
			t.Closed = true
			if t.IsCustom {
				t.Item["input"] = t.Args
				emitSSE("response.custom_tool_call_input.done", map[string]any{
					"item_id":      t.Item["id"],
					"output_index": t.OutputIndex,
					"call_id":      t.Item["call_id"],
					"input":        t.Args,
				})
			} else {
				safeArgs := llmwire.WireSafeToolArguments(t.Args)
				t.Item["arguments"] = safeArgs
				emitSSE("response.function_call_arguments.done", map[string]any{
					"item_id":      t.Item["id"],
					"output_index": t.OutputIndex,
					"call_id":      t.Item["call_id"],
					"name":         t.Item["name"],
					"arguments":    safeArgs,
				})
			}
			t.Item["status"] = "completed"
			emitSSE("response.output_item.done", map[string]any{
				"output_index": t.OutputIndex,
				"item":         t.Item,
			})
			st.OutputItemsByIdx[t.OutputIndex] = t.Item
		}
		st.ActiveTools = nil
	}

	findActiveTool := func(blockIdx uint32, callID string) *responsesActiveToolState {
		if callID != "" {
			for _, t := range st.ActiveTools {
				if !t.Closed && t.CallID == callID {
					return t
				}
			}
		}
		for _, t := range st.ActiveTools {
			if !t.Closed && t.BlockIndex == blockIdx {
				return t
			}
		}
		for i := len(st.ActiveTools) - 1; i >= 0; i-- {
			if !st.ActiveTools[i].Closed {
				return st.ActiveTools[i]
			}
		}
		return nil
	}

	for _, ch := range req.GetChunks() {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
			st.ID = defaultIfEmpty(ch.GetResponseId(), defaultIfEmpty(ch.GetMessageId(), st.ID))
			st.Model = defaultIfEmpty(ch.GetModel(), st.Model)
			resp := map[string]any{
				"id":     st.ID,
				"object": "response",
				"status": "in_progress",
				"model":  st.Model,
				"output": []any{},
			}
			emitSSE("response.created", map[string]any{"response": resp})
			emitSSE("response.in_progress", map[string]any{"response": resp})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
			delta := defaultIfEmpty(ch.GetSummaryTextDelta(), ch.GetThinkingDelta())
			if delta == "" && ch.GetSignatureDelta() == "" {
				continue
			}
			if st.ReasoningOpened && st.Seal.holdsForeignOpaque() && ch.GetThinkingDelta() != "" {
				closeOpenReasoning() // a new thinking block after a signed one
			}
			openReasoning(ch.GetItemId())
			st.Seal.noteThinking(ch)
			if delta != "" {
				if !st.ReasoningPart {
					st.ReasoningPart = true
					emitSSE("response.reasoning_summary_part.added", map[string]any{
						"item_id":       st.ReasoningID,
						"output_index":  st.ReasoningIdx,
						"summary_index": 0,
						"part":          map[string]any{"type": "summary_text", "text": ""},
					})
				}
				st.ReasoningBuf += delta
				emitSSE("response.reasoning_summary_text.delta", map[string]any{
					"item_id":       st.ReasoningID,
					"output_index":  st.ReasoningIdx,
					"summary_index": 0,
					"delta":         delta,
				})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
			if ch.GetRedactedData() != "" {
				if st.ReasoningOpened && (st.Seal.Enc != "" || st.Seal.holdsForeignOpaque()) {
					closeOpenReasoning()
				}
				openReasoning(ch.GetItemId())
				st.Seal.noteRedacted(ch)
				closeOpenReasoning()
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
			if ch.GetTextDelta() != "" {
				closeOpenReasoning()
				closeAllActiveTools()
				ensureOpenMessage()
				st.TextBuf += ch.GetTextDelta()
				emitSSE("response.output_text.delta", map[string]any{
					"item_id":       st.MsgID,
					"output_index":  st.MsgIdx,
					"content_index": 0,
					"delta":         ch.GetTextDelta(),
				})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
			if ch.GetRefusalDelta() != "" {
				closeOpenReasoning()
				closeAllActiveTools()
				ensureOpenMessage()
				st.RefusalBuf += ch.GetRefusalDelta()
				emitSSE("response.refusal.delta", map[string]any{
					"item_id":       st.MsgID,
					"output_index":  st.MsgIdx,
					"content_index": 0,
					"delta":         ch.GetRefusalDelta(),
				})
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
			if ch.GetAnnotationJson() != "" {
				var ann any
				if json.Unmarshal([]byte(ch.GetAnnotationJson()), &ann) == nil {
					closeOpenReasoning()
					ensureOpenMessage()
					st.Annotations = append(st.Annotations, ann)
					emitSSE("response.output_text.annotation.added", map[string]any{
						"item_id":          st.MsgID,
						"output_index":     st.MsgIdx,
						"content_index":    0,
						"annotation_index": len(st.Annotations) - 1,
						"annotation":       ann,
					})
				}
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION:
			if ch.GetRedactedData() != "" {
				closeOpenReasoning()
				closeOpenMessage()
				closeAllActiveTools()
				idx := allocOutIdx()
				cmpItem := map[string]any{
					"id":                defaultIfEmpty(ch.GetItemId(), responsesItemID("cmp", st.ID, idx)),
					"type":              "compaction",
					"encrypted_content": ch.GetRedactedData(),
				}
				emitSSE("response.output_item.added", map[string]any{"output_index": idx, "item": cmpItem})
				emitSSE("response.output_item.done", map[string]any{"output_index": idx, "item": cmpItem})
				st.OutputItemsByIdx[idx] = cmpItem
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
			closeOpenReasoning()
			closeOpenMessage()
			var natItem map[string]any
			if ch.GetNativeItemJson() != "" {
				_ = json.Unmarshal([]byte(ch.GetNativeItemJson()), &natItem)
			}
			idx := st.NextOutputIndex
			if natItem == nil && ch.GetNativeItemType() != "" {
				natItem = map[string]any{
					"id":     defaultIfEmpty(ch.GetItemId(), responsesItemID("nat", st.ID, idx)),
					"type":   ch.GetNativeItemType(),
					"status": "completed",
				}
			}
			if natItem != nil {
				idx = allocOutIdx()
				emitSSE("response.output_item.added", map[string]any{"output_index": idx, "item": natItem})
				emitSSE("response.output_item.done", map[string]any{"output_index": idx, "item": natItem})
				st.OutputItemsByIdx[idx] = natItem
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			closeOpenReasoning()
			closeOpenMessage()
			// Do NOT close existing active parallel tools — each parallel tool gets its own stable `output_index`!
			outIdx := allocOutIdx()
			itemID := defaultIfEmpty(ch.GetItemId(), "fc_"+ch.GetToolCallId())
			itemType := "function_call"
			if ch.GetIsCustomFreeform() {
				itemType = "custom_tool_call"
				itemID = defaultIfEmpty(ch.GetItemId(), "ctc_"+ch.GetToolCallId())
			}
			itemMap := map[string]any{
				"id":      itemID,
				"type":    itemType,
				"status":  "in_progress",
				"call_id": ch.GetToolCallId(),
				"name":    ch.GetToolName(),
			}
			if ns := ch.GetToolNamespace(); ns != "" {
				itemMap["namespace"] = ns
			}
			tState := &responsesActiveToolState{
				OutputIndex: outIdx,
				BlockIndex:  ch.GetBlockIndex(),
				CallID:      ch.GetToolCallId(),
				Item:        itemMap,
				IsCustom:    ch.GetIsCustomFreeform(),
			}
			st.ActiveTools = append(st.ActiveTools, tState)
			emitSSE("response.output_item.added", map[string]any{
				"output_index": outIdx,
				"item":         itemMap,
			})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			tState := findActiveTool(ch.GetBlockIndex(), ch.GetToolCallId())
			outIdx := 0
			itemID := ""
			isCustom := ch.GetIsCustomFreeform()
			callID := ch.GetToolCallId()
			if tState != nil {
				tState.Args += ch.GetArgumentsJsonDelta()
				outIdx = tState.OutputIndex
				itemID, _ = tState.Item["id"].(string)
				isCustom = isCustom || tState.IsCustom
				if callID == "" {
					callID = tState.CallID
				}
			}
			evName := "response.function_call_arguments.delta"
			if isCustom {
				evName = "response.custom_tool_call_input.delta"
			}
			emitSSE(evName, map[string]any{
				"item_id":      itemID,
				"output_index": outIdx,
				"call_id":      callID,
				"delta":        ch.GetArgumentsJsonDelta(),
			})

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
			if ch.GetUsage() != nil {
				st.LatestUsage = ch.GetUsage()
			}

		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			closeOpenReasoning()
			closeOpenMessage()
			closeAllActiveTools()
			termEv := "response.completed"
			status := "completed"
			var incDetails any
			switch ch.GetStopReason() {
			case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS:
				termEv = "response.incomplete"
				status = "incomplete"
				incDetails = map[string]any{"reason": defaultIfEmpty(ch.GetIncompleteReason(), "max_output_tokens")}
			case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_CONTENT_FILTER:
				termEv = "response.incomplete"
				status = "incomplete"
				incDetails = map[string]any{"reason": "content_filter"}
			}
			items := make([]map[string]any, 0, st.NextOutputIndex)
			for idx := 0; idx < st.NextOutputIndex; idx++ {
				if it, ok := st.OutputItemsByIdx[idx]; ok && it != nil {
					items = append(items, it)
				}
			}
			emitSSE(termEv, map[string]any{
				"response": map[string]any{
					"id":                 st.ID,
					"object":             "response",
					"status":             status,
					"incomplete_details": incDetails,
					"model":              st.Model,
					"output":             items,
					"usage":              buildResponsesUsageMap(st.LatestUsage),
				},
			})
		}
	}

	nextState, _ := json.Marshal(st)
	return &mgv1.EncodeInboundStreamResponse{
		Payload:          out.Bytes(),
		ContentType:      "text/event-stream; charset=utf-8",
		NextEncoderState: nextState,
	}, nil
}

func buildResponsesUsageMap(u *mgv1.CanonicalUsage) map[string]any {
	if u == nil {
		return map[string]any{"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}
	}
	promptTok := max(u.GetPromptTokens(), u.GetInputTokens())
	return map[string]any{
		"input_tokens":  promptTok,
		"output_tokens": u.GetOutputTokens(),
		"total_tokens":  promptTok + u.GetOutputTokens(),
		"input_tokens_details": map[string]any{
			"cached_tokens":      u.GetCacheReadTokens(),
			"cache_write_tokens": u.GetCacheWriteTokens(),
		},
		"output_tokens_details": map[string]any{
			"reasoning_tokens": u.GetReasoningTokens(),
		},
	}
}
