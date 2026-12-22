package service

import (
	"encoding/base64"
	"encoding/json"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// buildChatV1Payload constructs a `/v1/chat/completions` JSON body tailored to the exact target vendor + learned quirks.
func buildChatV1Payload(
	canon *mgv1.CanonicalGenerateRequest,
	target *mgv1.DialectUpstreamTarget,
	model string,
	vendor VendorKind,
	quirks llmwire.LearnedQuirks,
) ([]byte, error) {
	// What the catalog says the model does not accept (system messages, prefill, forced tool use) is reshaped first.
	canon = llmwire.AdaptRequestToModelTraits(canon, target.GetModelTraits())
	if quirks.RejectsNativeTools && len(canon.GetTools()) > 0 {
		canon = llmwire.DowngradeCanonicalRequestToXMLTools(canon)
	}
	routeScope := target.GetRouteId()
	if routeScope == "" {
		routeScope = canon.GetSourceRouteId()
	}
	systemBlocks, transcript := canon.GetSystem(), canon.GetMessages()
	if !isOpenAIEndpoint(vendor) {
		// Only OpenAI's own API takes developer messages and system messages mid-conversation.
		systemBlocks, transcript = llmwire.PlaceSystemTurns(systemBlocks, transcript)
	}
	sanitizedMsgs := llmwire.SanitizeCanonicalTranscript(transcript, llmwire.SanitizeOptions{
		ToolIDPrefix:                "call_",
		MergeConsecutiveUser:        true,
		MergeAdjacentAssistantTurns: true,
		ActiveRouteID:               routeScope,
	})

	if err := llmwire.CheckStatelessUpstream(canon, "OpenAI Chat Completions"); err != nil {
		return nil, err
	}
	// Namespace members go by `ns__name`; two tools landing on one upstream name is the request's error, not a guess.
	if _, err := llmwire.WireToolNames(canon.GetTools()); err != nil {
		return nil, err
	}
	nativeCustomTools := vendor == VendorOpenAI && strings.Contains(strings.ToLower(target.GetBaseUrl()), "api.openai.com")

	lastUserIdx := -1
	for i, m := range sanitizedMsgs {
		if m.GetRole() == mgv1.CanonicalRole_CANONICAL_ROLE_USER {
			lastUserIdx = i
		}
	}

	systemRole := "system"
	if vendor == VendorOpenAI && isOpenAIReasoningModel(model) {
		mLower := strings.ToLower(model)
		if strings.HasPrefix(mLower, "o1-mini") || strings.HasPrefix(mLower, "o1-preview") {
			systemRole = "user"
		} else {
			systemRole = "developer"
		}
	}

	var msgs []map[string]any
	if len(systemBlocks) > 0 {
		var sysParts []string
		for _, b := range systemBlocks {
			if b.GetText() != "" {
				sysParts = append(sysParts, llmwire.ReplaceLoneUTF16Surrogates(b.GetText()))
			}
		}
		if len(sysParts) > 0 {
			msgs = append(msgs, map[string]any{
				"role":    systemRole,
				"content": strings.Join(sysParts, "\n\n"),
			})
		}
	}

	th := canon.GetThinking()
	glmKeepAllThinking := vendor == VendorGLM && th != nil && th.ClearThinking != nil && !th.GetClearThinking()
	minimaxSplit := vendor == VendorMiniMax && !quirks.StrippedParams["reasoning_split"] && !isThinkingExplicitlyDisabled(th)

	for msgIdx, m := range sanitizedMsgs {
		inActiveToolLoop := msgIdx > lastUserIdx

		switch m.GetRole() {
		case mgv1.CanonicalRole_CANONICAL_ROLE_SYSTEM, mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER:
			role := "system"
			if vendor == VendorOpenAI && (m.GetRole() == mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER || isOpenAIReasoningModel(model)) {
				mLower := strings.ToLower(model)
				if !strings.HasPrefix(mLower, "o1-mini") && !strings.HasPrefix(mLower, "o1-preview") {
					role = "developer"
				} else {
					role = "user"
				}
			}
			var txt strings.Builder
			for _, b := range m.GetBlocks() {
				txt.WriteString(b.GetText())
			}
			msgs = append(msgs, map[string]any{"role": role, "content": txt.String()})

		case mgv1.CanonicalRole_CANONICAL_ROLE_TOOL:
			var hoistedUserParts []map[string]any
			for _, b := range m.GetBlocks() {
				if b.GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT {
					continue
				}
				var txtParts []string
				if b.GetText() != "" {
					txtParts = append(txtParts, b.GetText())
				}
				for _, nb := range b.GetNestedBlocks() {
					switch nb.GetKind() {
					case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT:
						if nb.GetText() != "" {
							txtParts = append(txtParts, nb.GetText())
						}
					case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE:
						hoistedUserParts = append(hoistedUserParts, buildChatImagePart(nb))
					case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT:
						if part := buildChatFilePart(nb); part != nil {
							hoistedUserParts = append(hoistedUserParts, part)
						}
					}
				}
				toolTxt := strings.Join(txtParts, "\n")
				if toolTxt == "" && len(hoistedUserParts) > 0 {
					toolTxt = "[multimodal attachment]"
				}
				if toolTxt == "" && !isOpenAIEndpoint(vendor) {
					// Some upstreams reject an empty tool message (L76 §4 #10).
					toolTxt = "(no output)"
				}
				msgs = append(msgs, map[string]any{
					"role":         "tool",
					"tool_call_id": b.GetToolCallId(),
					"content":      toolTxt,
				})
			}
			if len(hoistedUserParts) > 0 {
				msgs = append(msgs, map[string]any{
					"role":    "user",
					"content": hoistedUserParts,
				})
			}

		case mgv1.CanonicalRole_CANONICAL_ROLE_USER:
			hasRichPart := false
			var parts []map[string]any
			var plain strings.Builder
			for _, b := range m.GetBlocks() {
				switch b.GetKind() {
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE:
					hasRichPart = true
					parts = append(parts, buildChatImagePart(b))
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_AUDIO:
					hasRichPart = true
					rawB64 := extractRawAudioBase64(b)
					fmtStr := strings.ToLower(strings.TrimSpace(b.GetMediaFormat()))
					if fmtStr == "" {
						fmtStr = "wav"
					}
					parts = append(parts, map[string]any{
						"type": "input_audio",
						"input_audio": map[string]any{
							"data":   rawB64,
							"format": fmtStr,
						},
					})
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT:
					if fp := buildChatFilePart(b); fp != nil {
						hasRichPart = true
						parts = append(parts, fp)
					}
				default:
					if b.GetText() != "" {
						plain.WriteString(b.GetText())
						parts = append(parts, map[string]any{
							"type": "text",
							"text": b.GetText(),
						})
					}
				}
			}
			if len(parts) > 0 {
				userMsg := map[string]any{"role": "user"}
				if hasRichPart {
					userMsg["content"] = parts
				} else {
					userMsg["content"] = plain.String()
				}
				if m.GetName() != "" {
					userMsg["name"] = m.GetName()
				}
				msgs = append(msgs, userMsg)
			}

		case mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT:
			var textAcc, reasoningAcc, refusalAcc strings.Builder
			var reasoningDetailsRaw string
			var audioID string
			var toolCalls []map[string]any

			for _, b := range m.GetBlocks() {
				switch b.GetKind() {
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT:
					textAcc.WriteString(b.GetText())
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING:
					reasoningAcc.WriteString(b.GetThinking())
					if b.GetReasoningDetailsJson() != "" && reasoningDetailsRaw == "" {
						reasoningDetailsRaw = b.GetReasoningDetailsJson()
					}
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL:
					refusalAcc.WriteString(b.GetText())
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_AUDIO:
					if b.GetAudioId() != "" {
						audioID = b.GetAudioId()
					}
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM:
					if b.GetNativeItemType() == "compaction_trigger" {
						return nil, llmwire.ErrRemoteCompactionUnsupported
					}
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE:
					tcIdx := len(toolCalls)
					var tc map[string]any
					// Namespace members go by `ns__name`, a freeform call by its `{"input"}` wrapper (same as the tools).
					wireName := llmwire.FlattenToolName(b.GetToolNamespace(), b.GetToolName())
					switch {
					case b.GetIsCustomFreeform() && nativeCustomTools && b.GetToolNamespace() == "":
						tc = map[string]any{
							"id":   b.GetToolCallId(),
							"type": "custom",
							"custom": map[string]any{
								"name":  b.GetToolName(),
								"input": b.GetArgumentsJson(),
							},
						}
					case b.GetIsCustomFreeform():
						tc = map[string]any{
							"id":   b.GetToolCallId(),
							"type": "function",
							"function": map[string]any{
								"name":      wireName,
								"arguments": llmwire.WrapCustomToolInput(b.GetArgumentsJson()),
							},
						}
					default:
						tc = map[string]any{
							"id":   b.GetToolCallId(),
							"type": "function",
							"function": map[string]any{
								"name":      wireName,
								"arguments": llmwire.WireSafeToolArguments(b.GetArgumentsJson()),
							},
						}
					}
					if vendor == VendorGemini && tcIdx == 0 {
						if b.GetExtraContentJson() != "" {
							var ec any
							if json.Unmarshal([]byte(b.GetExtraContentJson()), &ec) == nil {
								tc["extra_content"] = ec
							}
						} else if b.GetThoughtSignature() != "" {
							tc["extra_content"] = map[string]any{
								"google": map[string]any{"thought_signature": b.GetThoughtSignature()},
							}
						} else {
							tc["extra_content"] = map[string]any{
								"google": map[string]any{"thought_signature": geminiSkipThoughtValidator},
							}
						}
					}
					toolCalls = append(toolCalls, tc)
				}
			}

			outMsg := map[string]any{
				"role":    "assistant",
				"content": textAcc.String(),
			}
			if refusalAcc.Len() > 0 {
				outMsg["refusal"] = refusalAcc.String()
			}
			if audioID != "" {
				outMsg["audio"] = map[string]any{"id": audioID}
			}
			if len(toolCalls) > 0 {
				outMsg["tool_calls"] = toolCalls
			}
			if vendor == VendorGemini && m.GetExtraContentJson() != "" {
				var ec any
				if json.Unmarshal([]byte(m.GetExtraContentJson()), &ec) == nil {
					outMsg["extra_content"] = ec
				}
			}

			if !quirks.RejectsReasoningInput {
				rText := reasoningAcc.String()
				switch vendor {
				case VendorDeepSeek:
					if inActiveToolLoop && (rText != "" || len(toolCalls) > 0) {
						outMsg["reasoning_content"] = rText
					}
				case VendorKimi:
					if len(toolCalls) > 0 || (inActiveToolLoop && rText != "") {
						outMsg["reasoning_content"] = rText
					}
				case VendorGLM:
					if glmKeepAllThinking || (inActiveToolLoop && (rText != "" || len(toolCalls) > 0)) {
						outMsg["reasoning_content"] = rText
					}
				case VendorVolcengine:
					if inActiveToolLoop && rText != "" {
						outMsg["reasoning_content"] = rText
					}
				case VendorMiniMax, VendorOpenRouter:
					if (inActiveToolLoop || vendor == VendorOpenRouter) && (reasoningDetailsRaw != "" || rText != "") {
						var details any
						if reasoningDetailsRaw != "" && json.Unmarshal([]byte(reasoningDetailsRaw), &details) == nil {
							outMsg["reasoning_details"] = details
						} else if rText != "" && (minimaxSplit || vendor == VendorOpenRouter) {
							outMsg["reasoning_details"] = []map[string]any{{
								"type":  "reasoning.text",
								"index": 0,
								"text":  rText,
							}}
						}
					}
				}
			}
			msgs = append(msgs, outMsg)
		}
	}

	isStream := !target.GetDisableStreaming()
	body := map[string]any{
		"model":    model,
		"messages": msgs,
		"stream":   isStream,
	}
	if isStream && !quirks.StrippedParams["stream_options"] {
		body["stream_options"] = map[string]any{"include_usage": true}
	}

	officialDeepSeek := isOfficialDeepSeekUpstream(target)
	baseLower := ""
	if target != nil {
		baseLower = strings.ToLower(strings.TrimSpace(target.GetBaseUrl()))
	}
	var tools []map[string]any
	hasNativeWebSearchTool := false
	for _, t := range canon.GetTools() {
		if t.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
			if target == nil || !target.GetEnableNativeWebSearch() {
				continue
			}
			hasNativeWebSearchTool = true
			switch {
			case vendor == VendorDeepSeek && officialDeepSeek:
				tools = append(tools,
					map[string]any{"type": "deepseek_web_search", "name": "deepseek_web_search"},
					map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"},
				)
			case vendor == VendorGLM && (strings.Contains(baseLower, "bigmodel.cn") || strings.Contains(baseLower, "api.z.ai")):
				tools = append(tools, map[string]any{"type": "web_search", "web_search": map[string]any{"enable": true}})
			case vendor == VendorKimi && (strings.Contains(baseLower, "moonshot") || strings.Contains(baseLower, "kimi.com")):
				tools = append(tools, map[string]any{"type": "builtin_function", "function": map[string]any{"name": "$web_search"}})
			}
			continue
		}
		if t.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM {
			if nativeCustomTools && t.GetNamespace() == "" {
				// OpenAI's own chat API takes freeform tools as they are.
				customObj := map[string]any{
					"name":        t.GetName(),
					"description": t.GetDescription(),
				}
				if t.GetCustomFormatJson() != "" {
					var cf any
					if json.Unmarshal([]byte(t.GetCustomFormatJson()), &cf) == nil {
						customObj["format"] = cf
					}
				}
				tools = append(tools, map[string]any{
					"type":   "custom",
					"custom": customObj,
				})
				continue
			}
			// Everywhere else a freeform tool (apply_patch, a namespace's `exec`) is a function taking {"input"}; the
			// gateway turns its calls back into custom calls (L76 §6-6).
			tools = append(tools, map[string]any{
				"type": "function",
				"function": map[string]any{
					"name":        llmwire.FlattenToolName(t.GetNamespace(), t.GetName()),
					"description": llmwire.CustomToolDescription(t.GetDescription(), t.GetCustomFormatJson()),
					"parameters":  json.RawMessage(llmwire.CustomToolInputSchema),
				},
			})
			continue
		}
		switch t.GetKind() {
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_UNSPECIFIED, mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION:
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_NAMESPACE:
			continue // its members are listed on their own
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_TOOL_SEARCH:
			continue // chat has no deferred loading: every tool is sent, so there is nothing to search
		default:
			return nil, llmwire.UnsupportedToolError(t, "OpenAI Chat Completions")
		}
		if strings.TrimSpace(t.GetName()) == "" {
			continue
		}
		var schema any = map[string]any{"type": "object", "properties": map[string]any{}}
		if s := strings.TrimSpace(t.GetInputSchemaJson()); s != "" {
			var raw json.RawMessage = []byte(s)
			schema = raw
		}
		fn := map[string]any{
			"name":        llmwire.FlattenToolName(t.GetNamespace(), t.GetName()),
			"description": t.GetDescription(),
			"parameters":  schema,
		}
		if t.GetStrictMode() || (t.StrictMode == nil && t.GetStrict()) {
			fn["strict"] = true
		} else if t.StrictMode != nil && isOpenAIEndpoint(vendor) {
			// `strict:false` is the default; some other upstreams refuse the field (magpie strict_refused).
			fn["strict"] = false
		}
		tools = append(tools, map[string]any{
			"type":     "function",
			"function": fn,
		})
	}
	if target != nil && target.GetEnableNativeWebSearch() && !hasNativeWebSearchTool {
		switch {
		case vendor == VendorDeepSeek && officialDeepSeek:
			tools = append(tools,
				map[string]any{"type": "deepseek_web_search", "name": "deepseek_web_search"},
				map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"},
			)
		case vendor == VendorGLM && (strings.EqualFold(target.GetVendorHint(), "glm") || strings.Contains(strings.ToLower(target.GetBaseUrl()), "bigmodel.cn") || strings.Contains(strings.ToLower(target.GetBaseUrl()), "api.z.ai")):
			tools = append(tools, map[string]any{"type": "web_search", "web_search": map[string]any{"enable": true}})
		case vendor == VendorKimi && (strings.EqualFold(target.GetVendorHint(), "kimi") || strings.Contains(strings.ToLower(target.GetBaseUrl()), "moonshot") || strings.Contains(strings.ToLower(target.GetBaseUrl()), "kimi.com")):
			tools = append(tools, map[string]any{"type": "builtin_function", "function": map[string]any{"name": "$web_search"}})
		case vendor == VendorQwen && (strings.EqualFold(target.GetVendorHint(), "qwen") || strings.Contains(strings.ToLower(target.GetBaseUrl()), "dashscope")):
			body["enable_search"] = true
		case vendor == VendorOpenRouter:
			body["plugins"] = []map[string]any{{"id": "web"}}
		case vendor == VendorOpenAI, vendor == VendorAzure:
			if canon.GetWebSearchOptionsJson() == "" && !quirks.StrippedParams["web_search_options"] {
				body["web_search_options"] = map[string]any{}
			}
		}
	}
	if len(tools) > 0 {
		body["tools"] = tools

		switch canon.GetToolChoiceMode() {
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_AUTO:
			body["tool_choice"] = "auto"
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NONE:
			body["tool_choice"] = "none"
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_REQUIRED:
			body["tool_choice"] = "required"
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NAMED:
			if canon.GetToolChoiceName() != "" {
				body["tool_choice"] = map[string]any{
					"type":     "function",
					"function": map[string]any{"name": canon.GetToolChoiceName()},
				}
			}
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_ALLOWED_TOOLS:
			if len(canon.GetAllowedToolNames()) > 0 {
				allowed := make([]map[string]any, 0, len(canon.GetAllowedToolNames()))
				for _, nm := range canon.GetAllowedToolNames() {
					allowed = append(allowed, map[string]any{
						"type":     "function",
						"function": map[string]any{"name": nm},
					})
				}
				body["tool_choice"] = map[string]any{
					"type": "allowed_tools",
					"allowed_tools": map[string]any{
						"mode":  "auto",
						"tools": allowed,
					},
				}
			}
		}
		if canon.ParallelToolCalls != nil && !quirks.StrippedParams["parallel_tool_calls"] {
			body["parallel_tool_calls"] = canon.GetParallelToolCalls()
		}
	}

	applyChatThinkingAndSampling(body, canon, model, vendor, quirks)
	applyChatExtendedControls(body, canon, vendor, quirks)

	if err := mergeExtraBodyJSON(body, canon.GetExtraBodyJson()); err != nil {
		return nil, err
	}
	return json.Marshal(body)
}

func applyChatThinkingAndSampling(
	body map[string]any,
	canon *mgv1.CanonicalGenerateRequest,
	model string,
	vendor VendorKind,
	quirks llmwire.LearnedQuirks,
) {
	th := canon.GetThinking()
	effStr := ""
	if th != nil {
		effStr = effortToWireString(th.GetEffort())
	}
	if quirks.EffortCeiling == "high" && (effStr == "xhigh" || effStr == "max") {
		effStr = "high"
	} else if quirks.EffortCeiling == "omit" {
		effStr = ""
	}
	wantThinking := isThinkingRequested(th)
	disableThinking := isThinkingExplicitlyDisabled(th)
	minimaxSplit := vendor == VendorMiniMax && !quirks.StrippedParams["reasoning_split"] && !disableThinking

	switch vendor {
	case VendorGeneric:
		// Only when the request asked for it; "none" is not sent, and above "high" only to an OpenAI reasoning model.
		if effStr != "" && effStr != "none" && !quirks.StrippedParams["reasoning_effort"] {
			switch {
			case effStr == "minimal" && !isOpenAIReasoningModel(model):
				effStr = "low"
			case effStr == "xhigh" && !isOpenAIReasoningModel(model):
				effStr = "high"
			}
			body["reasoning_effort"] = effStr
		}
	case VendorOpenAI, VendorAzure:
		if effStr != "" && !quirks.StrippedParams["reasoning_effort"] {
			mLower := strings.ToLower(model)
			if !strings.HasPrefix(mLower, "o1-mini") && !strings.HasPrefix(mLower, "o1-preview") {
				if effStr == "xhigh" && !strings.HasPrefix(mLower, "gpt-5.2") && !strings.HasPrefix(mLower, "gpt-5.3") && !strings.HasPrefix(mLower, "gpt-5.4") && !strings.HasPrefix(mLower, "gpt-6") {
					effStr = "high"
				}
				body["reasoning_effort"] = effStr
			}
		}
	case VendorDeepSeek:
		if (wantThinking || disableThinking) && !quirks.StrippedParams["thinking"] {
			tType := "enabled"
			if disableThinking {
				tType = "disabled"
			}
			body["thinking"] = map[string]any{"type": tType}
		}
		if effStr != "" && !disableThinking && !quirks.StrippedParams["reasoning_effort"] && strings.Contains(strings.ToLower(model), "v4") {
			if effStr == "minimal" || effStr == "low" {
				body["reasoning_effort"] = "low"
			} else {
				body["reasoning_effort"] = "high"
			}
		}
	case VendorMiniMax:
		if minimaxSplit {
			body["reasoning_split"] = true
		}
	case VendorGLM:
		if (wantThinking || disableThinking || (th != nil && th.ClearThinking != nil)) && !quirks.StrippedParams["thinking"] {
			tObj := map[string]any{"type": "enabled"}
			if disableThinking {
				tObj["type"] = "disabled"
			}
			if th != nil && th.ClearThinking != nil {
				tObj["clear_thinking"] = th.GetClearThinking()
			}
			body["thinking"] = tObj
		}
	case VendorKimi:
		if (wantThinking || disableThinking) && !quirks.StrippedParams["thinking"] {
			tType := "enabled"
			if disableThinking {
				tType = "disabled"
			}
			body["thinking"] = map[string]any{"type": tType}
		}
	case VendorStepFun:
		if !quirks.StrippedParams["reasoning_format"] {
			body["reasoning_format"] = "deepseek-style"
		}
		if effStr != "" && effStr != "none" && !quirks.StrippedParams["reasoning_effort"] {
			if effStr == "minimal" {
				effStr = "low"
			} else if effStr == "xhigh" {
				effStr = "high"
			}
			body["reasoning_effort"] = effStr
		}
	case VendorGemini:
		if th != nil && (th.GetBudgetTokens() > 0 || wantThinking || disableThinking) {
			tc := map[string]any{
				"include_thoughts": th.GetDisplay() != mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED && !disableThinking,
			}
			if isGemini3Model(model) {
				lvl := effStr
				if lvl == "" || lvl == "none" {
					if disableThinking && strings.Contains(strings.ToLower(model), "flash") {
						lvl = "minimal"
					} else {
						lvl = "high"
					}
				} else if lvl == "xhigh" {
					lvl = "high"
				}
				tc["thinking_level"] = lvl
			} else {
				if disableThinking {
					if strings.Contains(strings.ToLower(model), "flash") {
						tc["thinking_budget"] = 0
					} else {
						tc["thinking_budget"] = -1
					}
				} else if th.GetBudgetTokens() > 0 {
					tc["thinking_budget"] = th.GetBudgetTokens()
				} else {
					tc["thinking_budget"] = -1
				}
			}
			body["extra_body"] = map[string]any{
				"google": map[string]any{"thinking_config": tc},
			}
		}
	case VendorVolcengine:
		if (wantThinking || disableThinking) && !quirks.StrippedParams["thinking"] {
			tType := "enabled"
			if disableThinking {
				tType = "disabled"
			} else if th != nil && th.GetMode() == mgv1.ThinkingMode_THINKING_MODE_AUTO {
				tType = "auto"
			}
			body["thinking"] = map[string]any{"type": tType}
		}
		if effStr != "" && effStr != "none" && !quirks.StrippedParams["reasoning_effort"] {
			if effStr == "xhigh" {
				effStr = "high"
			}
			body["reasoning_effort"] = effStr
		}
	case VendorQwen:
		if (wantThinking || disableThinking) && !quirks.StrippedParams["enable_thinking"] {
			body["enable_thinking"] = !disableThinking
			if !disableThinking && th != nil && th.GetBudgetTokens() > 0 && !quirks.StrippedParams["thinking_budget"] {
				body["thinking_budget"] = th.GetBudgetTokens()
			}
		}
	case VendorOpenRouter:
		if (wantThinking || disableThinking) && !quirks.StrippedParams["reasoning"] {
			rObj := map[string]any{
				"enabled": !disableThinking,
				"exclude": th != nil && th.GetDisplay() == mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED,
			}
			if !disableThinking && th != nil && th.GetBudgetTokens() > 0 {
				rObj["max_tokens"] = th.GetBudgetTokens()
			} else if effStr != "" {
				rObj["effort"] = effStr
			}
			body["reasoning"] = rObj
		}
	case VendorXAI:
		mLower := strings.ToLower(model)
		if strings.HasPrefix(mLower, "grok-3-mini") && effStr != "" && effStr != "none" && !quirks.StrippedParams["reasoning_effort"] {
			if effStr == "low" || effStr == "minimal" {
				body["reasoning_effort"] = "low"
			} else {
				body["reasoning_effort"] = "high"
			}
		}
	}

	openAIModel := usesOpenAIModelRules(vendor, model) && isOpenAIReasoningModel(model)
	if canon.GetMaxOutputTokens() > 0 && canon.GetPredictionText() == "" {
		if openAIModel {
			body["max_completion_tokens"] = canon.GetMaxOutputTokens()
		} else {
			body["max_tokens"] = canon.GetMaxOutputTokens()
		}
	}

	allowSampling := !quirks.RejectsSampling
	if openAIModel {
		if !(supportsOpenAINoneEffortSampling(model) && effStr == "none") {
			allowSampling = false
		}
	}
	if vendor == VendorXAI && strings.HasPrefix(strings.ToLower(model), "grok-4") {
		allowSampling = true
	}

	if vendor == VendorKimi && strings.HasPrefix(strings.ToLower(model), "kimi-k2.5") {
		if disableThinking {
			body["temperature"] = 0.6
		} else {
			body["temperature"] = 1.0
		}
		body["top_p"] = 0.95
	} else if vendor == VendorKimi && strings.EqualFold(model, "kimi-k2.6") {
		body["temperature"] = 1.0
	} else if allowSampling {
		if canon.Temperature != nil && !quirks.StrippedParams["temperature"] {
			temp := canon.GetTemperature()
			if vendor == VendorMiniMax {
				if temp <= 0 {
					temp = 0.01
				} else if temp > 1.0 {
					temp = 1.0
				}
			}
			body["temperature"] = temp
		}
		if canon.TopP != nil && !quirks.StrippedParams["top_p"] {
			tp := canon.GetTopP()
			if vendor == VendorGLM && tp >= 1.0 {
				tp = 0.99
			}
			body["top_p"] = tp
		}
	}

	isXaiGrok4 := vendor == VendorXAI && strings.HasPrefix(strings.ToLower(model), "grok-4")
	isOpenAIActiveReasoning := openAIModel && !(supportsOpenAINoneEffortSampling(model) && effStr == "none")
	isDeepSeekThinking := vendor == VendorDeepSeek && (strings.Contains(strings.ToLower(model), "reasoner") || wantThinking)

	if len(canon.GetStopSequences()) > 0 && !isOpenAIActiveReasoning && !isXaiGrok4 {
		body["stop"] = canon.GetStopSequences()
	}
	if canon.FrequencyPenalty != nil && !isOpenAIActiveReasoning && !isXaiGrok4 && vendor != VendorKimi && !quirks.StrippedParams["frequency_penalty"] {
		body["frequency_penalty"] = canon.GetFrequencyPenalty()
	}
	if canon.PresencePenalty != nil && !isOpenAIActiveReasoning && !isXaiGrok4 && vendor != VendorKimi && !quirks.StrippedParams["presence_penalty"] {
		body["presence_penalty"] = canon.GetPresencePenalty()
	}
	if canon.Logprobs != nil && canon.GetLogprobs() && !isOpenAIActiveReasoning && !isDeepSeekThinking && !quirks.StrippedParams["logprobs"] {
		body["logprobs"] = true
		if canon.TopLogprobs != nil && !quirks.StrippedParams["top_logprobs"] {
			body["top_logprobs"] = canon.GetTopLogprobs()
		}
	}
	if canon.Seed != nil {
		body["seed"] = canon.GetSeed()
	}
}

func applyChatExtendedControls(
	body map[string]any,
	canon *mgv1.CanonicalGenerateRequest,
	vendor VendorKind,
	quirks llmwire.LearnedQuirks,
) {
	if rfType := canon.GetResponseFormatType(); rfType == "json_object" {
		body["response_format"] = map[string]any{"type": "json_object"}
	} else if s := strings.TrimSpace(canon.GetResponseJsonSchema()); s != "" {
		var rawSchema json.RawMessage = []byte(s)
		strictVal := true
		if canon.ResponseSchemaStrict != nil {
			strictVal = canon.GetResponseSchemaStrict()
		}
		name := defaultIfEmpty(canon.GetResponseSchemaName(), "structured_output")
		body["response_format"] = map[string]any{
			"type": "json_schema",
			"json_schema": map[string]any{
				"name":   name,
				"strict": strictVal,
				"schema": rawSchema,
			},
		}
	}

	if (vendor == VendorOpenAI || vendor == VendorAzure) && canon.GetVerbosity() != mgv1.OutputVerbosity_OUTPUT_VERBOSITY_UNSPECIFIED && !quirks.StrippedParams["verbosity"] {
		body["verbosity"] = verbosityToWire(canon.GetVerbosity())
	}
	if st := serviceTierToWire(canon.GetServiceTier()); st != "" && (vendor == VendorOpenAI || vendor == VendorAzure) && !quirks.StrippedParams["service_tier"] {
		body["service_tier"] = st
	}
	if canon.GetPromptCacheKey() != "" && (vendor == VendorOpenAI || vendor == VendorAzure) && !quirks.StrippedParams["prompt_cache_key"] {
		body["prompt_cache_key"] = canon.GetPromptCacheKey()
	}
	if ret := normalizeCacheRetention(canon.GetPromptCacheRetention()); ret != "" && (vendor == VendorOpenAI || vendor == VendorAzure) && !quirks.StrippedParams["prompt_cache_retention"] {
		body["prompt_cache_retention"] = ret
	}
	if canon.GetSafetyIdentifier() != "" && (vendor == VendorOpenAI || vendor == VendorAzure) && !quirks.StrippedParams["safety_identifier"] {
		body["safety_identifier"] = canon.GetSafetyIdentifier()
	}
	if canon.Store != nil && (vendor == VendorOpenAI || vendor == VendorAzure) && !quirks.StrippedParams["store"] {
		body["store"] = canon.GetStore()
	}
	if len(canon.GetMetadata()) > 0 && (vendor == VendorOpenAI || vendor == VendorAzure) {
		body["metadata"] = canon.GetMetadata()
	}
	if canon.GetPredictionText() != "" && len(canon.GetTools()) == 0 {
		body["prediction"] = map[string]any{
			"type":    "content",
			"content": canon.GetPredictionText(),
		}
	}
	if len(canon.GetModalities()) > 0 {
		body["modalities"] = canon.GetModalities()
		for _, mod := range canon.GetModalities() {
			if mod == "audio" {
				body["audio"] = map[string]any{
					"voice":  defaultIfEmpty(canon.GetAudioVoice(), "alloy"),
					"format": "pcm16",
				}
				break
			}
		}
	}
	if canon.GetWebSearchOptionsJson() != "" && isOpenAIEndpoint(vendor) {
		var wso any
		if json.Unmarshal([]byte(canon.GetWebSearchOptionsJson()), &wso) == nil {
			body["web_search_options"] = wso
		}
	}
}

func buildChatImagePart(b *mgv1.CanonicalContentBlock) map[string]any {
	imgURL := b.GetMediaUrl()
	if imgURL == "" && len(b.GetMediaBytes()) > 0 {
		mt := defaultIfEmpty(b.GetMediaType(), "image/png")
		imgURL = "data:" + mt + ";base64," + base64.StdEncoding.EncodeToString(b.GetMediaBytes())
	}
	imgObj := map[string]any{"url": imgURL}
	if b.GetDetail() != "" {
		imgObj["detail"] = b.GetDetail()
	}
	return map[string]any{
		"type":      "image_url",
		"image_url": imgObj,
	}
}

func buildChatFilePart(b *mgv1.CanonicalContentBlock) map[string]any {
	if b.GetFileId() != "" {
		return map[string]any{
			"type": "file",
			"file": map[string]any{"file_id": b.GetFileId()},
		}
	}
	fileData := b.GetMediaUrl()
	if fileData == "" && len(b.GetMediaBytes()) > 0 {
		mt := defaultIfEmpty(b.GetMediaType(), "application/pdf")
		fileData = "data:" + mt + ";base64," + base64.StdEncoding.EncodeToString(b.GetMediaBytes())
	}
	if fileData == "" {
		return nil
	}
	return map[string]any{
		"type": "file",
		"file": map[string]any{
			"filename":  defaultIfEmpty(b.GetFilename(), "document.pdf"),
			"file_data": fileData,
		},
	}
}

func extractRawAudioBase64(b *mgv1.CanonicalContentBlock) string {
	if len(b.GetMediaBytes()) > 0 {
		return base64.StdEncoding.EncodeToString(b.GetMediaBytes())
	}
	u := strings.TrimSpace(b.GetMediaUrl())
	if idx := strings.Index(u, ";base64,"); idx >= 0 {
		return u[idx+len(";base64,"):]
	}
	return u
}

func extractGoogleThoughtSignature(extra json.RawMessage) string {
	if len(extra) == 0 {
		return ""
	}
	var obj struct {
		Google struct {
			ThoughtSignature string `json:"thought_signature"`
		} `json:"google"`
	}
	if json.Unmarshal(extra, &obj) == nil {
		return obj.Google.ThoughtSignature
	}
	return ""
}
