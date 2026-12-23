package service

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func makeCacheControlObj(cc mgv1.CacheControlKind, ttl mgv1.CacheTtl, stripTTL bool, maxTTL5m bool) map[string]any {
	if cc != mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL {
		return nil
	}
	obj := map[string]any{"type": "ephemeral"}
	if !stripTTL {
		if ttl == mgv1.CacheTtl_CACHE_TTL_1H && !maxTTL5m {
			obj["ttl"] = "1h"
		} else if ttl == mgv1.CacheTtl_CACHE_TTL_5M {
			obj["ttl"] = "5m"
		}
	}
	return obj
}

func mapAnthropicStopReason(raw string) mgv1.CanonicalStopReason {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "end_turn":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN
	case "max_tokens":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS
	case "tool_use":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE
	case "stop_sequence":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_STOP_SEQUENCE
	case "pause_turn":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_PAUSE_TURN
	case "refusal":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL
	case "model_context_window_exceeded":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MODEL_CONTEXT_WINDOW_EXCEEDED
	case "compaction":
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_COMPACTION
	default:
		return mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN
	}
}

func stopReasonToAnthropicWire(sr mgv1.CanonicalStopReason) string {
	switch sr {
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MAX_TOKENS:
		return "max_tokens"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE:
		return "tool_use"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_STOP_SEQUENCE:
		return "stop_sequence"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_PAUSE_TURN:
		return "pause_turn"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_REFUSAL,
		mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_CONTENT_FILTER:
		return "refusal"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_MODEL_CONTEXT_WINDOW_EXCEEDED:
		return "model_context_window_exceeded"
	case mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_COMPACTION:
		return "compaction"
	default:
		return "end_turn"
	}
}

// buildAnthropicPayload builds a `POST /v1/messages` (or `/count_tokens`) JSON body + required `anthropic-beta` header tokens.
func buildAnthropicPayload(
	canon *mgv1.CanonicalGenerateRequest,
	target *mgv1.DialectUpstreamTarget,
	model string,
	vendor AnthropicVendorKind,
	quirks llmwire.LearnedQuirks,
	forCountTokens bool,
) ([]byte, []string, error) {
	// What the catalog says the model does not accept (system messages, prefill, forced tool use) is reshaped first.
	canon = llmwire.AdaptRequestToModelTraits(canon, target.GetModelTraits())
	if quirks.RejectsNativeTools && len(canon.GetTools()) > 0 && !forCountTokens {
		canon = llmwire.DowngradeCanonicalRequestToXMLTools(canon)
	}
	prof := profileForModel(model, vendor, quirks)
	is3rdParty := isThirdPartyAnthropicCompat(vendor)

	routeScope := target.GetRouteId()
	if routeScope == "" {
		routeScope = canon.GetSourceRouteId()
	}
	// Developer / system turns before the first reply join the system prompt; later ones stay in place as
	// <system-reminder> user text, so the prompt's opening (and the cache) does not change (L76 §4 #3).
	systemIn, transcript := llmwire.PlaceSystemTurns(canon.GetSystem(), canon.GetMessages())
	sanitizedMsgs := llmwire.SanitizeCanonicalTranscript(transcript, llmwire.SanitizeOptions{
		ToolIDPrefix:                "toolu_",
		MergeConsecutiveUser:        true,
		MergeAdjacentAssistantTurns: true,
		DisallowAssistantPrefill:    prof.disallowPrefill,
		ActiveRouteID:               routeScope,
	})

	maxTokens := canon.GetMaxOutputTokens()
	if maxTokens == 0 {
		maxTokens = 16384
	}

	seen5mBreakpoint := false
	attachCache := func(obj map[string]any, cc mgv1.CacheControlKind, ttl mgv1.CacheTtl) map[string]any {
		if cc != mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL {
			return obj
		}
		if vendor == AnthropicMiniMax || vendor == AnthropicKimi {
			return obj
		}
		ccObj := makeCacheControlObj(cc, ttl, prof.stripCacheTTL, seen5mBreakpoint)
		if ccObj != nil {
			if ccObj["ttl"] != "1h" {
				seen5mBreakpoint = true
			}
			obj["cache_control"] = ccObj
		}
		return obj
	}

	if !forCountTokens {
		if err := llmwire.CheckStatelessUpstream(canon, "Anthropic Messages"); err != nil {
			return nil, nil, err
		}
	}
	// Namespace members go by `ns__name`; two tools landing on one upstream name is the request's error, not a guess.
	if _, err := llmwire.WireToolNames(canon.GetTools()); err != nil {
		return nil, nil, err
	}

	var betas []string
	var tools []any
	hasWebSearchTool := false
	for _, t := range canon.GetTools() {
		switch t.GetKind() {
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_NAMESPACE:
			// A Responses namespace exists only there; its members are listed on their own (CanonicalToolDefinition.namespace).
			continue
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM:
			// A freeform tool (apply_patch, a namespace's `exec`) is a tool taking {"input"}; the gateway turns its calls
			// back into custom calls (L76 §6-6).
			tools = append(tools, map[string]any{
				"name":         llmwire.FlattenToolName(t.GetNamespace(), t.GetName()),
				"description":  llmwire.CustomToolDescription(t.GetDescription(), t.GetCustomFormatJson()),
				"input_schema": json.RawMessage(llmwire.CustomToolInputSchema),
			})
			continue
		case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_UNSPECIFIED, mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION:
		default:
			if vendor == AnthropicDeepSeek && t.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
				hasWebSearchTool = true
				tools = append(tools,
					map[string]any{"type": "deepseek_web_search", "name": "deepseek_web_search"},
					map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"},
				)
				continue
			}
			if t.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_TOOL_SEARCH && !isAnthropicSource(t.GetSourceDialectId()) {
				continue // a Responses tool_search: every tool is sent, so there is nothing to search
			}
			if is3rdParty {
				if t.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
					continue // native search declared on a compatible relay that has no such tool
				}
				return nil, nil, llmwire.UnsupportedToolError(t, "this Anthropic-compatible upstream")
			}
			// Raw tool JSON only within its own protocol family: a Responses tool written as is made Anthropic answer 400.
			if t.GetRawToolJson() != "" && isAnthropicSource(t.GetSourceDialectId()) {
				if t.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
					hasWebSearchTool = true
				}
				var raw json.RawMessage = []byte(t.GetRawToolJson())
				tools = append(tools, raw)
				continue
			}
			switch t.GetKind() {
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH:
				hasWebSearchTool = true
				tools = append(tools, map[string]any{"type": "web_search_20260318", "name": "web_search"})
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_FETCH:
				tools = append(tools, map[string]any{"type": "web_fetch_20260318", "name": "web_fetch"})
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CODE_EXECUTION:
				tools = append(tools, map[string]any{"type": "code_execution_20260521", "name": "code_execution"})
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_COMPUTER_USE:
				tools = append(tools, map[string]any{"type": "computer_toolset_20260801", "name": "computer"})
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_SHELL:
				tools = append(tools, map[string]any{"type": "bash_20250124", "name": "bash"})
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_APPLY_PATCH:
				tools = append(tools, map[string]any{"type": "text_editor_20250728", "name": "str_replace_based_edit_tool"})
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_MEMORY:
				tools = append(tools, map[string]any{"type": "memory_20250818", "name": "memory"})
			case mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_TOOL_SEARCH:
				tools = append(tools, map[string]any{"type": "tool_search_tool_bm25_20251119", "name": "tool_search_tool_bm25"})
			default:
				return nil, nil, llmwire.UnsupportedToolError(t, "Anthropic Messages")
			}
			continue
		}

		var rawSchema json.RawMessage = []byte(`{"type":"object","properties":{}}`)
		if s := strings.TrimSpace(t.GetInputSchemaJson()); s != "" {
			rawSchema = []byte(s)
		}
		tMap := map[string]any{
			"name":         llmwire.FlattenToolName(t.GetNamespace(), t.GetName()),
			"description":  t.GetDescription(),
			"input_schema": rawSchema,
		}
		if !is3rdParty {
			if t.StrictMode != nil && t.GetStrictMode() {
				tMap["strict"] = true
			} else if t.GetStrict() {
				tMap["strict"] = true
			}
			// The other protocol’s search tool is not available here.
			if t.GetDeferLoading() && isAnthropicSource(t.GetSourceDialectId()) {
				tMap["defer_loading"] = true
			}
		}
		tools = append(tools, attachCache(tMap, t.GetCacheControl(), t.GetCacheTtl()))
	}
	if target != nil && target.GetEnableNativeWebSearch() && !hasWebSearchTool {
		if vendor == AnthropicDeepSeek {
			tools = append(tools,
				map[string]any{"type": "deepseek_web_search", "name": "deepseek_web_search"},
				map[string]any{"type": "deepseek_read_url", "name": "deepseek_read_url"},
			)
		} else if !is3rdParty {
			tools = append(tools, map[string]any{"type": "web_search_20260318", "name": "web_search"})
		}
	}

	var sysBlocks []map[string]any
	for _, b := range systemIn {
		if b.GetText() != "" {
			sysBlocks = append(sysBlocks, attachCache(map[string]any{
				"type": "text",
				"text": llmwire.ReplaceLoneUTF16Surrogates(b.GetText()),
			}, b.GetCacheControl(), b.GetCacheTtl()))
		}
	}

	var msgs []map[string]any
	appendRoleBlocks := func(role string, blocks []map[string]any) {
		if len(blocks) == 0 {
			return
		}
		if len(msgs) > 0 && msgs[len(msgs)-1]["role"] == role {
			prev := msgs[len(msgs)-1]["content"].([]map[string]any)
			merged := append(prev, blocks...)
			if role == "user" {
				merged = orderToolResultsFirst(merged)
			}
			msgs[len(msgs)-1]["content"] = merged
			return
		}
		if role == "user" {
			blocks = orderToolResultsFirst(blocks)
		}
		msgs = append(msgs, map[string]any{"role": role, "content": blocks})
	}

	for _, m := range sanitizedMsgs {
		switch m.GetRole() {
		case mgv1.CanonicalRole_CANONICAL_ROLE_SYSTEM, mgv1.CanonicalRole_CANONICAL_ROLE_DEVELOPER:
			for _, b := range m.GetBlocks() {
				if b.GetText() != "" {
					sysBlocks = append(sysBlocks, attachCache(map[string]any{
						"type": "text",
						"text": b.GetText(),
					}, b.GetCacheControl(), b.GetCacheTtl()))
				}
			}

		case mgv1.CanonicalRole_CANONICAL_ROLE_USER, mgv1.CanonicalRole_CANONICAL_ROLE_TOOL:
			var blocks []map[string]any
			for _, b := range m.GetBlocks() {
				switch b.GetKind() {
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT:
					var trContent any = b.GetText()
					if len(b.GetNestedBlocks()) > 0 {
						var nested []map[string]any
						if b.GetText() != "" {
							nested = append(nested, map[string]any{"type": "text", "text": b.GetText()})
						}
						for _, nb := range b.GetNestedBlocks() {
							if conv := buildAnthropicUserSubBlock(nb, vendor); conv != nil {
								nested = append(nested, conv)
							}
						}
						trContent = nested
					}
					blocks = append(blocks, attachCache(map[string]any{
						"type":        "tool_result",
						"tool_use_id": b.GetToolCallId(),
						"content":     trContent,
						"is_error":    b.GetIsError(),
					}, b.GetCacheControl(), b.GetCacheTtl()))

				default:
					if conv := buildAnthropicUserSubBlock(b, vendor); conv != nil {
						blocks = append(blocks, attachCache(conv, b.GetCacheControl(), b.GetCacheTtl()))
					}
				}
			}
			appendRoleBlocks("user", blocks)

		case mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT:
			var blocks []map[string]any
			for _, b := range m.GetBlocks() {
				switch b.GetKind() {
				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING:
					// A signature is Anthropic's own (it may come back through a Responses client sealed in a
					// reasoning envelope, llmwire.SealReasoning); another provider's "signature" is not one.
					sig := b.GetSignature()
					if !isAnthropicSource(b.GetSourceDialectId()) {
						sig = ""
					}
					if sig != "" || vendor == AnthropicDeepSeek {
						blocks = append(blocks, map[string]any{
							"type":      "thinking",
							"thinking":  b.GetThinking(),
							"signature": sig,
						})
					} else if b.GetThinking() != "" && is3rdParty {
						blocks = append(blocks, map[string]any{
							"type":     "thinking",
							"thinking": b.GetThinking(),
						})
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING:
					// Only Anthropic's own redacted data: an OpenAI encrypted_content is not a redacted_thinking block.
					if b.GetRedactedData() != "" && !is3rdParty && isAnthropicSource(b.GetSourceDialectId()) {
						blocks = append(blocks, map[string]any{
							"type": "redacted_thinking",
							"data": b.GetRedactedData(),
						})
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
					mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL:
					if b.GetText() != "" {
						tb := map[string]any{
							"type": "text",
							"text": b.GetText(),
						}
						if b.GetCitationsJson() != "" && !is3rdParty {
							var cits any
							if json.Unmarshal([]byte(b.GetCitationsJson()), &cits) == nil {
								tb["citations"] = cits
							}
						}
						blocks = append(blocks, attachCache(tb, b.GetCacheControl(), b.GetCacheTtl()))
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION:
					if !is3rdParty && (b.GetText() != "" || b.GetRedactedData() != "") {
						var contentVal any = b.GetText()
						if b.GetText() == "" {
							contentVal = nil
						}
						cb := map[string]any{
							"type":              "compaction",
							"content":           contentVal,
							"encrypted_content": b.GetRedactedData(),
						}
						if b.GetSignature() != "" {
							cb["signature"] = b.GetSignature()
						}
						blocks = append(blocks, cb)
						betas = append(betas, "compact-2026-01-12")
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM:
					if b.GetNativeItemType() == "compaction_trigger" {
						return nil, nil, llmwire.ErrRemoteCompactionUnsupported
					}
					if !is3rdParty && b.GetRawJson() != "" && isAnthropicSource(b.GetSourceDialectId()) {
						var rawBlock map[string]any
						if json.Unmarshal([]byte(b.GetRawJson()), &rawBlock) == nil {
							blocks = append(blocks, rawBlock)
						}
					}

				case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE:
					args := b.GetArgumentsJson()
					if b.GetIsCustomFreeform() {
						args = llmwire.WrapCustomToolInput(args) // the call to the freeform tool's {"input"} wrapper
					}
					safeArgs := llmwire.WireSafeToolArguments(args)
					var inputObj map[string]any
					if json.Unmarshal([]byte(safeArgs), &inputObj) != nil || inputObj == nil {
						inputObj = map[string]any{}
					}
					tu := map[string]any{
						"type":  "tool_use",
						"id":    b.GetToolCallId(),
						"name":  llmwire.FlattenToolName(b.GetToolNamespace(), b.GetToolName()),
						"input": inputObj,
					}
					if !is3rdParty && b.GetCallerJson() != "" {
						var caller any
						if json.Unmarshal([]byte(b.GetCallerJson()), &caller) == nil {
							tu["caller"] = caller
						}
					}
					blocks = append(blocks, attachCache(tu, b.GetCacheControl(), b.GetCacheTtl()))
				}
			}
			appendRoleBlocks("assistant", blocks)
		}
	}

	body := map[string]any{
		"model":    model,
		"messages": msgs,
	}
	if !forCountTokens {
		body["max_tokens"] = maxTokens
		body["stream"] = target == nil || !target.GetDisableStreaming()
	}
	if len(sysBlocks) > 0 {
		body["system"] = sysBlocks
	}
	if len(tools) > 0 {
		body["tools"] = tools
		disableParallel := canon.ParallelToolCalls != nil && !canon.GetParallelToolCalls()
		switch canon.GetToolChoiceMode() {
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_AUTO:
			tc := map[string]any{"type": "auto"}
			if disableParallel {
				tc["disable_parallel_tool_use"] = true
			}
			body["tool_choice"] = tc
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NONE:
			body["tool_choice"] = map[string]any{"type": "none"}
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_REQUIRED:
			tc := map[string]any{"type": "any"}
			if disableParallel {
				tc["disable_parallel_tool_use"] = true
			}
			body["tool_choice"] = tc
		case mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_NAMED:
			if canon.GetToolChoiceName() != "" {
				tc := map[string]any{"type": "tool", "name": canon.GetToolChoiceName()}
				if disableParallel {
					tc["disable_parallel_tool_use"] = true
				}
				body["tool_choice"] = tc
			}
		}
	}

	applyAnthropicThinkingOutputAndSampling(body, canon, prof, vendor, quirks, maxTokens, forCountTokens)

	if canon.GetCacheControl() == mgv1.CacheControlKind_CACHE_CONTROL_KIND_EPHEMERAL && vendor != AnthropicMiniMax {
		if ccObj := makeCacheControlObj(canon.GetCacheControl(), canon.GetCacheTtl(), prof.stripCacheTTL, seen5mBreakpoint); ccObj != nil {
			body["cache_control"] = ccObj
		}
	}

	if !forCountTokens && !is3rdParty {
		switch canon.GetServiceTier() {
		case mgv1.ServiceTierMode_SERVICE_TIER_MODE_AUTO:
			body["service_tier"] = "auto"
		case mgv1.ServiceTierMode_SERVICE_TIER_MODE_STANDARD_ONLY:
			body["service_tier"] = "standard_only"
		case mgv1.ServiceTierMode_SERVICE_TIER_MODE_FAST:
			body["speed"] = "fast"
			betas = append(betas, "fast-mode-2026-02-01")
		}
		if uid := canon.GetMetadata()["user_id"]; uid != "" {
			body["metadata"] = map[string]string{"user_id": uid}
		}
		if canon.GetContainerJson() != "" {
			var cntr any
			if json.Unmarshal([]byte(canon.GetContainerJson()), &cntr) == nil {
				body["container"] = cntr
			}
		}
	}

	if !is3rdParty {
		if canon.GetMcpServersJson() != "" {
			var mcps any
			if json.Unmarshal([]byte(canon.GetMcpServersJson()), &mcps) == nil {
				body["mcp_servers"] = mcps
				betas = append(betas, "mcp-client-2025-11-20")
			}
		}
		if canon.GetCompactionJson() != "" {
			var cmp any
			if json.Unmarshal([]byte(canon.GetCompactionJson()), &cmp) == nil {
				body["compaction"] = cmp
				betas = append(betas, "compact-2026-01-12")
			}
		} else if canon.GetContextManagementJson() != "" {
			// Responses compaction policies are a list, not Messages edits.
			var cm map[string]json.RawMessage
			if json.Unmarshal([]byte(canon.GetContextManagementJson()), &cm) == nil && cm != nil {
				body["context_management"] = cm
				betas = append(betas, "context-management-2025-06-27")
				if strings.Contains(canon.GetContextManagementJson(), "compact_20260112") {
					betas = append(betas, "compact-2026-01-12")
				}
			}
		}
	}

	// Honor user/channel `ExtraBodyJson` — fail fast on malformed JSON instead of silently ignoring!
	if !forCountTokens {
		if rawExtra := strings.TrimSpace(canon.GetExtraBodyJson()); rawExtra != "" {
			var extraMap map[string]any
			if err := json.Unmarshal([]byte(rawExtra), &extraMap); err != nil || extraMap == nil {
				if err == nil {
					err = errors.New("extra_body_json must be a JSON object")
				}
				return nil, nil, fmt.Errorf("invalid extra_body_json: %w", err)
			}
			for k, v := range extraMap {
				body[k] = v
			}
		}
	}

	raw, err := json.Marshal(body)
	return raw, betas, err
}

// isAnthropicSource: content written in Anthropic's protocol (or of unknown origin, which before L76 always meant the
// inbound protocol), so it may go to an Anthropic upstream as it is.
func isAnthropicSource(sourceDialect string) bool {
	return sourceDialect == "" || strings.HasPrefix(sourceDialect, "anthropic")
}

func orderToolResultsFirst(blocks []map[string]any) []map[string]any {
	var trs, rest []map[string]any
	for _, b := range blocks {
		if b["type"] == "tool_result" {
			trs = append(trs, b)
		} else {
			rest = append(rest, b)
		}
	}
	if len(trs) == 0 || len(rest) == 0 {
		return blocks
	}
	return append(trs, rest...)
}

func buildAnthropicUserSubBlock(b *mgv1.CanonicalContentBlock, vendor AnthropicVendorKind) map[string]any {
	switch b.GetKind() {
	case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE:
		if b.GetFileId() != "" && !isThirdPartyAnthropicCompat(vendor) {
			return map[string]any{
				"type":   "image",
				"source": map[string]any{"type": "file", "file_id": b.GetFileId()},
			}
		}
		if len(b.GetMediaBytes()) > 0 {
			mt := b.GetMediaType()
			if mt == "" {
				mt = "image/png"
			}
			return map[string]any{
				"type": "image",
				"source": map[string]any{
					"type":       "base64",
					"media_type": mt,
					"data":       base64.StdEncoding.EncodeToString(b.GetMediaBytes()),
				},
			}
		}
		if strings.HasPrefix(b.GetMediaUrl(), "data:") {
			if comma := strings.IndexByte(b.GetMediaUrl(), ','); comma > 5 {
				meta := b.GetMediaUrl()[5:comma]
				mt := strings.Split(meta, ";")[0]
				return map[string]any{
					"type": "image",
					"source": map[string]any{
						"type":       "base64",
						"media_type": mt,
						"data":       b.GetMediaUrl()[comma+1:],
					},
				}
			}
		}
		if b.GetMediaUrl() != "" {
			return map[string]any{
				"type":   "image",
				"source": map[string]any{"type": "url", "url": b.GetMediaUrl()},
			}
		}

	case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_DOCUMENT:
		if vendor == AnthropicKimi {
			txt := b.GetText()
			if txt == "" && len(b.GetMediaBytes()) > 0 && strings.HasPrefix(b.GetMediaType(), "text/") {
				txt = string(b.GetMediaBytes())
			}
			if txt != "" {
				return map[string]any{"type": "text", "text": txt}
			}
			return nil
		}
		doc := map[string]any{"type": "document"}
		if b.GetTitle() != "" {
			doc["title"] = b.GetTitle()
		}
		if b.GetContextText() != "" {
			doc["context"] = b.GetContextText()
		}
		if b.GetCitationsEnabled() {
			doc["citations"] = map[string]any{"enabled": true}
		}
		if b.GetFileId() != "" {
			doc["source"] = map[string]any{"type": "file", "file_id": b.GetFileId()}
			return doc
		}
		mt := b.GetMediaType()
		if mt == "" {
			mt = "application/pdf"
		}
		if mt == "text/plain" && b.GetText() != "" {
			doc["source"] = map[string]any{"type": "text", "media_type": "text/plain", "data": b.GetText()}
			return doc
		}
		if len(b.GetMediaBytes()) > 0 {
			doc["source"] = map[string]any{
				"type":       "base64",
				"media_type": mt,
				"data":       base64.StdEncoding.EncodeToString(b.GetMediaBytes()),
			}
			return doc
		}
		if strings.HasPrefix(b.GetMediaUrl(), "data:") {
			if comma := strings.IndexByte(b.GetMediaUrl(), ','); comma > 5 {
				doc["source"] = map[string]any{
					"type":       "base64",
					"media_type": mt,
					"data":       b.GetMediaUrl()[comma+1:],
				}
				return doc
			}
		}
		if b.GetMediaUrl() != "" {
			doc["source"] = map[string]any{"type": "url", "url": b.GetMediaUrl()}
			return doc
		}

	case mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM:
		if !isThirdPartyAnthropicCompat(vendor) && b.GetRawJson() != "" && isAnthropicSource(b.GetSourceDialectId()) {
			var raw map[string]any
			if json.Unmarshal([]byte(b.GetRawJson()), &raw) == nil {
				return raw
			}
		}
		if b.GetText() != "" {
			// Another protocol's item with a text rendering (a Codex agent_message): sent as that text.
			return map[string]any{"type": "text", "text": llmwire.ReplaceLoneUTF16Surrogates(b.GetText())}
		}

	default:
		if b.GetText() != "" {
			return map[string]any{
				"type": "text",
				"text": llmwire.ReplaceLoneUTF16Surrogates(b.GetText()),
			}
		}
	}
	return nil
}
