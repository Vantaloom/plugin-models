package service

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func normalizeCodexItemID(prefix, raw string) string {
	id := strings.TrimSpace(raw)
	if id == "" {
		return ""
	}
	if strings.HasPrefix(id, prefix+"_") {
		return llmwire.NormalizeToolCallID(id, prefix+"_")
	}
	trimmed := strings.TrimPrefix(strings.TrimPrefix(strings.TrimPrefix(id, "call_"), "fc_"), "ctc_")
	return llmwire.NormalizeToolCallID(prefix+"_"+trimmed, prefix+"_")
}

// buildResponsesPayload constructs the exact JSON map for `POST /v1/responses` (or WebSocket `response.create` / `/compact` / `/input_tokens`).
func buildResponsesPayload(
	canon *mgv1.CanonicalGenerateRequest,
	target *mgv1.DialectUpstreamTarget,
	model string,
	vendor VendorKind,
	quirks llmwire.LearnedQuirks,
	forWebSocket bool,
	forCompact bool,
	forInputTokens bool,
) (map[string]any, error) {
	// What the catalog says the model does not accept (system messages, prefill, forced tool use) is reshaped first.
	canon = llmwire.AdaptRequestToModelTraits(canon, target.GetModelTraits())
	isCodex := vendor == VendorCodex || (target != nil && target.GetCodexMode())
	officialDeepSeek := isOfficialDeepSeekUpstream(target)
	isNonOpenAIResponses := (vendor == VendorDeepSeek && officialDeepSeek) || vendor == VendorVolcengine || vendor == VendorKimi || vendor == VendorGLM

	if quirks.RejectsNativeTools && len(canon.GetTools()) > 0 && !forCompact && !forInputTokens {
		canon = llmwire.DowngradeCanonicalRequestToXMLTools(canon)
	}
	routeScope := target.GetRouteId()
	if routeScope == "" {
		routeScope = canon.GetSourceRouteId()
	}
	idPrefix := "call_"
	if isCodex {
		idPrefix = "fc_"
	}
	sanitizedMsgs := llmwire.SanitizeCanonicalTranscript(canon.GetMessages(), llmwire.SanitizeOptions{
		ToolIDPrefix:                idPrefix,
		MergeConsecutiveUser:        true,
		MergeAdjacentAssistantTurns: true,
		ActiveRouteID:               routeScope,
	})

	var sysInstructions []string
	for _, b := range canon.GetSystem() {
		if b.GetText() != "" {
			sysInstructions = append(sysInstructions, llmwire.ReplaceLoneUTF16Surrogates(b.GetText()))
		}
	}

	var inputItems []map[string]any
	hasEncryptedReasoningInput := false
	hasWebSearchHistory := false

	for _, m := range sanitizedMsgs {
		switch m.GetRole() {
		case mgv1.CanonicalRole_CANONICAL_ROLE_SYSTEM:
			var txt strings.Builder
			for _, b := range m.GetBlocks() {
				txt.WriteString(b.GetText())
			}
			if isCodex {
				if txt.Len() > 0 {
					sysInstructions = append(sysInstructions, txt.String())
				}
			} else if txt.Len() > 0 {
				inputItems = append(inputItems, map[string]any{
					"type": "message",
					"role": "developer",
					"content": []map[string]any{
						{"type": "input_text", "text": txt.String()},
					},
				})
			}

		case mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER:
			var txt strings.Builder
			for _, b := range m.GetBlocks() {
				txt.WriteString(b.GetText())
			}
			if txt.Len() > 0 {
				inputItems = append(inputItems, map[string]any{
					"type": "message",
					"role": "developer",
					"content": []map[string]any{
						{"type": "input_text", "text": txt.String()},
					},
				})
			}

		case mgv1.CanonicalRole_CANONICAL_ROLE_TOOL:
			var liftedImages []map[string]any
			for _, b := range m.GetBlocks() {
				if b.GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT {
					continue
				}
				if b.GetIsCustomFreeform() {
					inputItems = append(inputItems, map[string]any{
						"type":    "custom_tool_call_output",
						"call_id": b.GetToolCallId(),
						"output":  b.GetText(),
					})
					continue
				}
				if len(b.GetNestedBlocks()) > 0 {
					if isNonOpenAIResponses {
						var txtParts []string
						if b.GetText() != "" {
							txtParts = append(txtParts, b.GetText())
						}
						for _, nb := range b.GetNestedBlocks() {
							if nb.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE {
								liftedImages = append(liftedImages, buildResponsesInputImagePart(nb))
							} else if nb.GetText() != "" {
								txtParts = append(txtParts, nb.GetText())
							}
						}
						outStr := defaultIfEmpty(strings.Join(txtParts, "\n"), "[image]")
						inputItems = append(inputItems, map[string]any{
							"type":    "function_call_output",
							"call_id": b.GetToolCallId(),
							"output":  outStr,
						})
					} else {
						var outParts []map[string]any
						if b.GetText() != "" {
							outParts = append(outParts, map[string]any{"type": "input_text", "text": b.GetText()})
						}
						for _, nb := range b.GetNestedBlocks() {
							switch nb.GetKind() {
							case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE:
								outParts = append(outParts, buildResponsesInputImagePart(nb))
							case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT:
								if fp := buildResponsesInputFilePart(nb); fp != nil {
									outParts = append(outParts, fp)
								}
							default:
								if nb.GetText() != "" {
									outParts = append(outParts, map[string]any{"type": "input_text", "text": nb.GetText()})
								}
							}
						}
						inputItems = append(inputItems, map[string]any{
							"type":    "function_call_output",
							"call_id": b.GetToolCallId(),
							"output":  outParts,
						})
					}
					continue
				}
				inputItems = append(inputItems, map[string]any{
					"type":    "function_call_output",
					"call_id": b.GetToolCallId(),
					"output":  b.GetText(),
				})
			}
			if len(liftedImages) > 0 {
				inputItems = append(inputItems, map[string]any{
					"type":    "message",
					"role":    "user",
					"content": liftedImages,
				})
			}

		case mgv1.CanonicalRole_CANONICAL_ROLE_USER:
			var parts []map[string]any
			isSpark := strings.Contains(strings.ToLower(model), "codex-spark")
			for _, b := range m.GetBlocks() {
				switch b.GetKind() {
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE:
					if !isSpark {
						parts = append(parts, buildResponsesInputImagePart(b))
					}
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT:
					if fp := buildResponsesInputFilePart(b); fp != nil {
						parts = append(parts, fp)
					}
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_AUDIO:
					parts = append(parts, map[string]any{
						"type": "input_audio",
						"input_audio": map[string]any{
							"data":   extractRawAudioBase64(b),
							"format": defaultIfEmpty(b.GetMediaFormat(), "wav"),
						},
					})
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION:
					if b.GetRedactedData() != "" {
						inputItems = append(inputItems, map[string]any{
							"type":              "compaction",
							"encrypted_content": b.GetRedactedData(),
						})
					}
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM:
					if b.GetRawJson() != "" {
						var rawItem map[string]any
						if json.Unmarshal([]byte(b.GetRawJson()), &rawItem) == nil {
							inputItems = append(inputItems, rawItem)
						}
					}
				default:
					if b.GetText() != "" {
						parts = append(parts, map[string]any{
							"type": "input_text",
							"text": b.GetText(),
						})
					}
				}
			}
			if len(parts) > 0 {
				inputItems = append(inputItems, map[string]any{
					"type":    "message",
					"role":    "user",
					"content": parts,
				})
			}

		case mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT:
			// Items go out in block order (an assistant turn may hold several reasoning / message / call items, as
			// the Responses client sent them): a message is flushed before any non-message item.
			var outParts []map[string]any
			var unencryptedThink strings.Builder
			turnHasReasoningItem := false
			// Only a Responses upstream's own encrypted_content goes back as a reasoning item; Anthropic redacted data
			// (from a sealed envelope) has no place here.
			ownReasoning := func(b *mgv1.CanonicalContentBlock) bool {
				return b.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING && b.GetRedactedData() != "" &&
					(b.GetSourceDialectId() == "" || b.GetSourceDialectId() == DialectOpenAIResponses)
			}
			for _, b := range m.GetBlocks() {
				if ownReasoning(b) {
					turnHasReasoningItem = true
				}
			}
			flushMessage := func() {
				if len(outParts) == 0 && unencryptedThink.Len() > 0 && !turnHasReasoningItem {
					outParts = append(outParts, map[string]any{
						"type":        "output_text",
						"text":        "<thinking>" + unencryptedThink.String() + "</thinking>",
						"annotations": []any{},
					})
					unencryptedThink.Reset()
				}
				if len(outParts) == 0 {
					return
				}
				msgItem := map[string]any{
					"type":    "message",
					"role":    "assistant",
					"content": outParts,
				}
				if m.GetPhase() != "" {
					msgItem["phase"] = m.GetPhase()
				}
				inputItems = append(inputItems, msgItem)
				outParts = nil
			}

			for _, b := range m.GetBlocks() {
				switch b.GetKind() {
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING:
					if ownReasoning(b) {
						flushMessage()
						hasEncryptedReasoningInput = true
						summaries := make([]map[string]any, 0, len(b.GetSummaryTexts()))
						for _, s := range b.GetSummaryTexts() {
							summaries = append(summaries, map[string]any{"type": "summary_text", "text": s})
						}
						rItem := map[string]any{
							"type":              "reasoning",
							"summary":           summaries,
							"encrypted_content": b.GetRedactedData(),
						}
						if b.GetItemId() != "" {
							rItem["id"] = b.GetItemId()
						}
						inputItems = append(inputItems, rItem)
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING:
					// A summary the Responses client replayed is not sent back as text to a Responses upstream.
					if b.GetThinking() != "" && b.GetSourceDialectId() != DialectOpenAIResponses {
						unencryptedThink.WriteString(b.GetThinking())
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT:
					if b.GetText() != "" {
						txt := b.GetText()
						if unencryptedThink.Len() > 0 {
							if !turnHasReasoningItem {
								txt = "<thinking>" + unencryptedThink.String() + "</thinking>\n" + txt
							}
							unencryptedThink.Reset()
						}
						part := map[string]any{
							"type":        "output_text",
							"text":        txt,
							"annotations": []any{},
						}
						if b.GetCitationsJson() != "" {
							var anns []any
							if json.Unmarshal([]byte(b.GetCitationsJson()), &anns) == nil {
								part["annotations"] = anns
							}
						}
						outParts = append(outParts, part)
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL:
					if b.GetText() != "" {
						outParts = append(outParts, map[string]any{
							"type":    "refusal",
							"refusal": b.GetText(),
						})
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION:
					if b.GetRedactedData() != "" {
						flushMessage()
						inputItems = append(inputItems, map[string]any{
							"type":              "compaction",
							"encrypted_content": b.GetRedactedData(),
						})
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM:
					if b.GetRawJson() != "" {
						var rawItem map[string]any
						if json.Unmarshal([]byte(b.GetRawJson()), &rawItem) == nil {
							flushMessage()
							if tStr, _ := rawItem["type"].(string); tStr == "web_search_call" {
								delete(rawItem, "id")
								hasWebSearchHistory = true
							}
							inputItems = append(inputItems, rawItem)
						}
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE:
					flushMessage()
					if b.GetIsCustomFreeform() {
						ctc := map[string]any{
							"type":    "custom_tool_call",
							"call_id": b.GetToolCallId(),
							"name":    b.GetToolName(),
							"input":   b.GetArgumentsJson(),
						}
						if isCodex && b.GetItemId() != "" {
							ctc["id"] = normalizeCodexItemID("ctc", b.GetItemId())
						}
						if ns := b.GetToolNamespace(); ns != "" {
							ctc["namespace"] = ns
						}
						inputItems = append(inputItems, ctc)
					} else {
						fc := map[string]any{
							"type":      "function_call",
							"call_id":   b.GetToolCallId(),
							"name":      b.GetToolName(),
							"arguments": llmwire.WireSafeToolArguments(b.GetArgumentsJson()),
						}
						if isCodex && b.GetItemId() != "" {
							fc["id"] = normalizeCodexItemID("fc", b.GetItemId())
						}
						if ns := b.GetToolNamespace(); ns != "" {
							fc["namespace"] = ns
						}
						inputItems = append(inputItems, fc)
					}
				}
			}
			flushMessage()
		}
	}

	if inputItems == nil {
		inputItems = []map[string]any{}
	}

	body := map[string]any{
		"model": model,
		"input": inputItems,
	}

	if forCompact {
		if len(sysInstructions) > 0 {
			body["instructions"] = strings.Join(sysInstructions, "\n\n")
		}
		if canon.GetPreviousResponseId() != "" {
			body["previous_response_id"] = canon.GetPreviousResponseId()
		}
		if canon.GetPromptCacheKey() != "" && !isCodex {
			body["prompt_cache_key"] = canon.GetPromptCacheKey()
		}
		if ret := normalizeCacheRetention(canon.GetPromptCacheRetention()); ret != "" && !isCodex {
			body["prompt_cache_retention"] = ret
		}
		if canon.GetSafetyIdentifier() != "" && !isCodex {
			body["safety_identifier"] = canon.GetSafetyIdentifier()
		}
		if st := serviceTierToWire(canon.GetServiceTier()); st != "" {
			body["service_tier"] = st
		}
		return body, nil
	}

	if !forInputTokens {
		body["stream"] = target == nil || !target.GetDisableStreaming()
	}

	if len(sysInstructions) > 0 {
		body["instructions"] = strings.Join(sysInstructions, "\n\n")
	} else if isCodex && !forInputTokens {
		body["instructions"] = ""
	}

	if !forInputTokens {
		if isCodex {
			body["store"] = false
		} else if canon.Store != nil && !quirks.StrippedParams["store"] {
			body["store"] = canon.GetStore()
		} else {
			body["store"] = false
		}
	}

	if canon.GetPreviousResponseId() != "" {
		body["previous_response_id"] = canon.GetPreviousResponseId()
	} else if canon.GetConversationId() != "" {
		body["conversation"] = canon.GetConversationId()
	}

	var tools []map[string]any
	isSpark := strings.Contains(strings.ToLower(model), "codex-spark")
	hasWebSearchTool := false
	hasImageGenTool := false

	for _, t := range canon.GetTools() {
		// A function inside a namespace goes out inside its NAMESPACE tool (sent raw below), not on its own.
		if t.GetNamespace() != "" {
			continue
		}
		// Raw tool JSON only within its own protocol family (an Anthropic server tool written as is made a Responses
		// upstream answer 400, L76 §4 #15); across families a known kind is rewritten below, an unknown one is an error.
		sameFamily := t.GetSourceDialectId() == "" || t.GetSourceDialectId() == DialectOpenAIResponses
		if t.GetRawToolJson() != "" && sameFamily && t.GetKind() != mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION && t.GetKind() != mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_UNSPECIFIED {
			var rawTool map[string]any
			if json.Unmarshal([]byte(t.GetRawToolJson()), &rawTool) == nil {
				if rawTool["type"] == "image_generation" {
					if isSpark {
						continue
					}
					hasImageGenTool = true
				}
				if strings.HasPrefix(fmt.Sprint(rawTool["type"]), "web_search") || rawTool["type"] == "deepseek_web_search" {
					hasWebSearchTool = true
				}
				tools = append(tools, rawTool)
				continue
			}
		}

		switch t.GetKind() {
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM:
			ct := map[string]any{
				"type":        "custom",
				"name":        t.GetName(),
				"description": t.GetDescription(),
			}
			if t.GetCustomFormatJson() != "" {
				var cf any
				if json.Unmarshal([]byte(t.GetCustomFormatJson()), &cf) == nil {
					ct["format"] = cf
				}
			} else {
				ct["format"] = map[string]any{"type": "text"}
			}
			tools = append(tools, ct)
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH:
			hasWebSearchTool = true
			if vendor == VendorDeepSeek && officialDeepSeek {
				tools = append(tools,
					map[string]any{"type": "deepseek_web_search", "name": "deepseek_web_search"},
					map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"},
				)
			} else if vendor != VendorDeepSeek {
				tools = append(tools, map[string]any{"type": "web_search"})
			}
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FILE_SEARCH:
			tools = append(tools, map[string]any{"type": "file_search"})
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CODE_EXECUTION:
			tools = append(tools, map[string]any{"type": "code_interpreter", "container": map[string]any{"type": "auto"}})
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_COMPUTER_USE:
			tools = append(tools, map[string]any{"type": "computer"})
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_IMAGE_GENERATION:
			if !isSpark {
				hasImageGenTool = true
				tools = append(tools, map[string]any{"type": "image_generation"})
			}
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_SHELL:
			tools = append(tools, map[string]any{"type": "shell", "environment": map[string]any{"type": "local"}})
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_APPLY_PATCH:
			tools = append(tools, map[string]any{"type": "apply_patch"})
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_TOOL_SEARCH:
			tools = append(tools, map[string]any{"type": "tool_search"})
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_FETCH, mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_MEMORY,
			mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_ADVISOR, mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_MCP,
			mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_NAMESPACE:
			return nil, llmwire.UnsupportedToolError(t, "OpenAI Responses")
		default:
			var schema any = map[string]any{"type": "object", "properties": map[string]any{}}
			if s := strings.TrimSpace(t.GetInputSchemaJson()); s != "" {
				var raw json.RawMessage = []byte(s)
				schema = raw
			}
			strictVal := false
			if t.StrictMode != nil {
				strictVal = t.GetStrictMode()
			} else if t.GetStrict() {
				strictVal = true
			}
			ft := map[string]any{
				"type":        "function",
				"name":        t.GetName(),
				"description": t.GetDescription(),
				"parameters":  schema,
				"strict":      strictVal,
			}
			// Claude Code discovers deferred tools via its own ToolSearch function.
			// Expose them directly when translating to Responses.
			if t.GetDeferLoading() && sameFamily {
				ft["defer_loading"] = true
			}
			tools = append(tools, ft)
		}
	}
	if target != nil && target.GetEnableNativeWebSearch() && !hasWebSearchTool {
		if vendor == VendorDeepSeek && officialDeepSeek {
			hasWebSearchTool = true
			tools = append(tools,
				map[string]any{"type": "deepseek_web_search", "name": "deepseek_web_search"},
				map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"},
			)
		} else if vendor != VendorDeepSeek {
			hasWebSearchTool = true
			tools = append(tools, map[string]any{"type": "web_search"})
		}
	}
	if target != nil && target.GetEnableNativeImageGen() && !hasImageGenTool && !isSpark && !isNonOpenAIResponses {
		hasImageGenTool = true
		tools = append(tools, map[string]any{"type": "image_generation"})
	}
	if hasWebSearchHistory && !hasWebSearchTool && !isNonOpenAIResponses && vendor != VendorDeepSeek {
		tools = append(tools, map[string]any{"type": "web_search"})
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
					"type": "function",
					"name": canon.GetToolChoiceName(),
				}
			}
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_ALLOWED_TOOLS:
			if len(canon.GetAllowedToolNames()) > 0 {
				allowed := make([]map[string]any, 0, len(canon.GetAllowedToolNames()))
				for _, nm := range canon.GetAllowedToolNames() {
					allowed = append(allowed, map[string]any{"type": "function", "name": nm})
				}
				body["tool_choice"] = map[string]any{
					"type":  "allowed_tools",
					"mode":  "auto",
					"tools": allowed,
				}
			}
		}
		if canon.ParallelToolCalls != nil && !quirks.StrippedParams["parallel_tool_calls"] {
			body["parallel_tool_calls"] = canon.GetParallelToolCalls()
		}
	}

	th := canon.GetThinking()
	effStr := ""
	if th != nil {
		effStr = effortToWireString(th.GetEffort())
		if effStr == "" && isThinkingRequested(th) {
			effStr = "medium"
		} else if isThinkingExplicitlyDisabled(th) && supportsOpenAINoneEffortSampling(model) {
			effStr = "none"
		}
	}
	if quirks.EffortCeiling == "high" && (effStr == "xhigh" || effStr == "max") {
		effStr = "high"
	} else if quirks.EffortCeiling == "omit" {
		effStr = ""
	}
	if (effStr != "" || isThinkingRequested(th)) && !quirks.StrippedParams["reasoning"] {
		rObj := map[string]any{}
		if effStr != "" {
			rObj["effort"] = effStr
		}
		sumMode := "auto"
		if th != nil {
			switch th.GetSummaryMode() {
			case mgv1.ReasoningSummaryMode_REASONING_SUMMARY_MODE_CONCISE:
				sumMode = "concise"
			case mgv1.ReasoningSummaryMode_REASONING_SUMMARY_MODE_DETAILED:
				sumMode = "detailed"
			}
		}
		if !isNonOpenAIResponses {
			rObj["summary"] = sumMode
		}
		body["reasoning"] = rObj
	}
	if vendor == VendorVolcengine && th != nil && !quirks.StrippedParams["thinking"] {
		tType := "enabled"
		if isThinkingExplicitlyDisabled(th) {
			tType = "disabled"
		} else if th.GetMode() == mgv1.ThinkingMode_THINKING_MODE_AUTO {
			tType = "auto"
		}
		body["thinking"] = map[string]any{"type": tType}
	}

	if !forInputTokens && !isNonOpenAIResponses {
		incSet := make(map[string]bool)
		var incList []string
		for _, item := range canon.GetInclude() {
			if item != "" && !incSet[item] {
				incSet[item] = true
				incList = append(incList, item)
			}
		}
		storeVal, _ := body["store"].(bool)
		if (!storeVal || isCodex || hasEncryptedReasoningInput || isThinkingRequested(th)) && !incSet["reasoning.encrypted_content"] {
			incList = append(incList, "reasoning.encrypted_content")
		}
		if len(incList) > 0 {
			body["include"] = incList
		}
	}

	var textCfg map[string]any
	ensureTextCfg := func() map[string]any {
		if textCfg == nil {
			textCfg = map[string]any{}
		}
		return textCfg
	}
	if canon.GetResponseFormatType() == "json_object" {
		ensureTextCfg()["format"] = map[string]any{"type": "json_object"}
	} else if s := strings.TrimSpace(canon.GetResponseJsonSchema()); s != "" {
		var rawSchema json.RawMessage = []byte(s)
		strictVal := true
		if canon.ResponseSchemaStrict != nil {
			strictVal = canon.GetResponseSchemaStrict()
		}
		ensureTextCfg()["format"] = map[string]any{
			"type":   "json_schema",
			"name":   defaultIfEmpty(canon.GetResponseSchemaName(), "structured_output"),
			"strict": strictVal,
			"schema": rawSchema,
		}
	}
	if vStr := verbosityToWire(canon.GetVerbosity()); vStr != "" && !quirks.StrippedParams["verbosity"] {
		ensureTextCfg()["verbosity"] = vStr
	}
	if textCfg != nil {
		body["text"] = textCfg
	}

	if st := serviceTierToWire(canon.GetServiceTier()); st != "" && !quirks.StrippedParams["service_tier"] {
		body["service_tier"] = st
	}
	if canon.GetPromptCacheKey() != "" && !quirks.StrippedParams["prompt_cache_key"] {
		body["prompt_cache_key"] = canon.GetPromptCacheKey()
	}

	if !isCodex && !forInputTokens {
		if canon.GetMaxOutputTokens() > 0 {
			maxOut := canon.GetMaxOutputTokens()
			if isOpenAIReasoningModel(model) && effStr != "none" && maxOut < 1024 {
				maxOut = 1024
			}
			body["max_output_tokens"] = maxOut
		}
		allowSampling := !quirks.RejectsSampling && (!isOpenAIReasoningModel(model) || (supportsOpenAINoneEffortSampling(model) && effStr == "none"))
		if allowSampling {
			if canon.Temperature != nil && !quirks.StrippedParams["temperature"] {
				body["temperature"] = canon.GetTemperature()
			}
			if canon.TopP != nil && !quirks.StrippedParams["top_p"] {
				body["top_p"] = canon.GetTopP()
			}
		}
		if ret := normalizeCacheRetention(canon.GetPromptCacheRetention()); ret != "" && !quirks.StrippedParams["prompt_cache_retention"] {
			body["prompt_cache_retention"] = ret
		}
		if canon.GetSafetyIdentifier() != "" && !quirks.StrippedParams["safety_identifier"] {
			body["safety_identifier"] = canon.GetSafetyIdentifier()
		}
		if canon.GetTruncation() != "" && !quirks.StrippedParams["truncation"] {
			body["truncation"] = canon.GetTruncation()
		}
		if len(canon.GetMetadata()) > 0 {
			body["metadata"] = canon.GetMetadata()
		}
	} else if forInputTokens && canon.GetTruncation() != "" {
		body["truncation"] = canon.GetTruncation()
	}

	if canon.GetContextManagementJson() != "" && !isCodex && !forInputTokens {
		// Messages uses an edits object. Only Responses' own list of policies
		// belongs here. Clearing Claude thinking has no Responses equivalent.
		var cm []json.RawMessage
		if json.Unmarshal([]byte(canon.GetContextManagementJson()), &cm) == nil && cm != nil {
			body["context_management"] = cm
		}
	}

	// Honor user/channel `ExtraBodyJson` — fail fast on malformed JSON instead of silently ignoring!
	if !forInputTokens {
		if err := mergeExtraBodyJSON(body, canon.GetExtraBodyJson()); err != nil {
			return nil, err
		}
	}

	if forWebSocket {
		body["type"] = "response.create"
		delete(body, "background")
		if canon.GetStreamId() != "" {
			body["stream_id"] = canon.GetStreamId()
		}
		if canon.Generate != nil {
			body["generate"] = canon.GetGenerate()
		}
		if target != nil && target.GetTurnStateToken() != "" {
			body["client_metadata"] = map[string]string{
				"x-codex-turn-state": target.GetTurnStateToken(),
			}
		}
	}

	return body, nil
}

func buildResponsesInputImagePart(b *mgv1.CanonicalContentBlock) map[string]any {
	if b.GetFileId() != "" {
		return map[string]any{"type": "input_image", "file_id": b.GetFileId(), "detail": defaultIfEmpty(b.GetDetail(), "auto")}
	}
	imgURL := b.GetMediaUrl()
	if imgURL == "" && len(b.GetMediaBytes()) > 0 {
		mt := defaultIfEmpty(b.GetMediaType(), "image/png")
		imgURL = "data:" + mt + ";base64," + base64.StdEncoding.EncodeToString(b.GetMediaBytes())
	}
	return map[string]any{
		"type":      "input_image",
		"image_url": imgURL,
		"detail":    defaultIfEmpty(b.GetDetail(), "auto"),
	}
}

func buildResponsesInputFilePart(b *mgv1.CanonicalContentBlock) map[string]any {
	if b.GetFileId() != "" {
		return map[string]any{"type": "input_file", "file_id": b.GetFileId()}
	}
	fileData := b.GetMediaUrl()
	if fileData == "" && len(b.GetMediaBytes()) > 0 {
		mt := defaultIfEmpty(b.GetMediaType(), "application/pdf")
		fileData = "data:" + mt + ";base64," + base64.StdEncoding.EncodeToString(b.GetMediaBytes())
	}
	if fileData == "" {
		return nil
	}
	if strings.HasPrefix(fileData, "http://") || strings.HasPrefix(fileData, "https://") {
		return map[string]any{"type": "input_file", "file_url": fileData}
	}
	return map[string]any{
		"type":      "input_file",
		"filename":  defaultIfEmpty(b.GetFilename(), "document.pdf"),
		"file_data": fileData,
	}
}
