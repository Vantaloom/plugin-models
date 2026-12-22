package service

import (
	"slices"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

func metaUint32(meta map[string]any, keys ...string) uint32 {
	for _, k := range keys {
		if v, ok := meta[k]; ok {
			switch n := v.(type) {
			case float64:
				if n > 0 {
					return uint32(n)
				}
			case int:
				if n > 0 {
					return uint32(n)
				}
			}
		}
	}
	return 0
}

func metaBool(meta map[string]any, def bool, keys ...string) bool {
	for _, k := range keys {
		if v, ok := meta[k]; ok {
			if b, ok := v.(bool); ok {
				return b
			}
		}
	}
	return def
}

func metaString(meta map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := meta[k]; ok {
			if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

func deriveVisionSupport(meta map[string]any) bool {
	if raw, exists := meta["supports_vision"]; exists {
		if b, ok := raw.(bool); ok {
			return b
		}
	}
	if mods, ok := meta["supported_modalities"].([]any); ok && len(mods) > 0 {
		for _, m := range mods {
			if s, ok := m.(string); ok {
				ls := strings.ToLower(strings.TrimSpace(s))
				if ls == "image" || ls == "video" {
					return true
				}
			}
		}
		return false
	}
	mode := strings.ToLower(metaString(meta, "mode"))
	if mode == "embedding" || mode == "audio_speech" || mode == "audio_transcription" {
		return false
	}
	// Default true when sparse catalog metadata omits `supports_vision` so user images are never stripped silently.
	return true
}

// effortOrder is the order effort levels are listed in, lowest first.
var effortOrder = []string{"none", "minimal", "low", "medium", "high", "xhigh", "max"}

// effortLevelsFromFlags reads the catalog's per-level flags (`supports_xhigh_reasoning_effort`,
// `supports_none_reasoning_effort`…), which NarraFork carries for models without a `reasoning_effort_levels` list
// (gpt-6.1-sol: none false, minimal false, xhigh true, max true). nil when the entry has none of these flags.
func effortLevelsFromFlags(meta map[string]any) []string {
	flag := func(level string) (bool, bool) {
		v, ok := meta["supports_"+level+"_reasoning_effort"].(bool)
		return v, ok
	}
	found := false
	for _, l := range effortOrder {
		if _, ok := flag(l); ok {
			found = true
		}
	}
	if !found {
		return nil
	}
	var out []string
	for _, l := range effortOrder {
		v, ok := flag(l)
		switch l {
		case "low", "medium", "high":
			// The basic levels of a reasoning model; only an explicit false removes one.
			if !ok || v {
				out = append(out, l)
			}
		default:
			if ok && v {
				out = append(out, l)
			}
		}
	}
	return out
}

func deriveReasoningProfile(modelID, vendor string, supportsReasoning bool, meta map[string]any) (mode string, levels []string, defEffort string, defBudget uint32) {
	mode, levels, defEffort, defBudget = deriveReasoningProfileFromID(modelID, vendor, supportsReasoning, meta)
	// The catalog's own default wins when it is one of the levels.
	if d := strings.ToLower(metaString(meta, "default_reasoning_effort")); d != "" && slices.Contains(levels, d) {
		defEffort = d
	}
	return mode, levels, defEffort, defBudget
}

func deriveReasoningProfileFromID(modelID, vendor string, supportsReasoning bool, meta map[string]any) (mode string, levels []string, defEffort string, defBudget uint32) {
	id := strings.ToLower(modelID)
	if rawLevels, ok := meta["reasoning_effort_levels"].([]any); ok && len(rawLevels) > 0 {
		for _, item := range rawLevels {
			if s, ok := item.(string); ok && strings.TrimSpace(s) != "" {
				levels = append(levels, strings.ToLower(strings.TrimSpace(s)))
			}
		}
	}
	// No list: the per-level flags say which levels the model takes. Only an entry with neither falls back to the
	// guesses by model name below.
	if len(levels) == 0 {
		levels = effortLevelsFromFlags(meta)
	}
	if !supportsReasoning && !strings.Contains(id, "reasoner") && !strings.HasPrefix(id, "o1") && !strings.HasPrefix(id, "o3") && !strings.HasPrefix(id, "o4") && !strings.HasPrefix(id, "gpt-5") && !strings.Contains(id, "claude-3-7") && !strings.Contains(id, "claude-opus-4") && !strings.Contains(id, "claude-sonnet-4") && !strings.Contains(id, "gemini-2.5") && !strings.Contains(id, "gemini-3") {
		return "disabled", nil, "", 0
	}
	switch {
	case strings.HasPrefix(id, "gpt-5") || strings.HasPrefix(id, "o3") || strings.HasPrefix(id, "o4"):
		if len(levels) == 0 {
			if strings.Contains(id, "codex") || strings.HasPrefix(id, "gpt-5.2") || strings.HasPrefix(id, "gpt-5.3") || strings.HasPrefix(id, "gpt-5.4") {
				levels = []string{"low", "medium", "high", "xhigh"}
			} else {
				levels = []string{"minimal", "low", "medium", "high"}
			}
		}
		return "levels", levels, "medium", 0
	case strings.Contains(id, "claude-opus-5") || strings.Contains(id, "claude-sonnet-5") || strings.Contains(id, "claude-fable-5") || strings.Contains(id, "claude-opus-4-7") || strings.Contains(id, "claude-opus-4-8"):
		if len(levels) == 0 {
			levels = []string{"low", "medium", "high", "xhigh", "max"}
		}
		return "levels", levels, "high", 0
	case strings.Contains(id, "claude-opus-4-6") || strings.Contains(id, "claude-sonnet-4-6"):
		if len(levels) == 0 {
			levels = []string{"low", "medium", "high", "max"}
		}
		return "levels", levels, "high", 0
	case strings.Contains(id, "claude-3-7") || strings.Contains(id, "claude-opus-4") || strings.Contains(id, "claude-sonnet-4"):
		return "budget", []string{"low", "medium", "high"}, "medium", 16000
	case strings.Contains(id, "gemini-3") || strings.Contains(id, "gemini-2.5"):
		if len(levels) == 0 {
			levels = []string{"low", "medium", "high"}
		}
		return "levels", levels, "high", 0
	case len(levels) == 0 && (strings.Contains(id, "deepseek-reasoner") || strings.Contains(id, "r1") || strings.Contains(id, "qwq")):
		return "fixed", nil, "", 0
	default:
		if len(levels) > 0 {
			def := levels[len(levels)/2]
			if slices.Contains(levels, "medium") {
				def = "medium"
			}
			return "levels", levels, def, 0
		}
		if vendor == "anthropic" {
			return "budget", []string{"low", "medium", "high"}, "medium", 8192
		}
		return "levels", []string{"low", "medium", "high"}, "medium", 0
	}
}

func deriveCatalogMetadata(m rawCatalogModel, matchKind string) *mgv1.CatalogModelMetadata {
	vendor := strings.ToLower(strings.TrimSpace(m.Vendor))
	if vendor == "" {
		vendor = strings.ToLower(metaString(m.Metadata, "litellm_provider", "provider"))
	}
	ctxWin := metaUint32(m.Metadata, "max_input_tokens", "context_window", "context_length")
	maxOut := metaUint32(m.Metadata, "max_output_tokens", "max_tokens")
	supportsReasoning := metaBool(m.Metadata, false, "supports_reasoning", "reasoning")
	rMode, rLevels, defEff, defBudget := deriveReasoningProfile(m.ID, vendor, supportsReasoning, m.Metadata)

	disp := strings.TrimSpace(m.Name)
	if disp == "" {
		disp = m.ID
	}
	return &mgv1.CatalogModelMetadata{
		CatalogId:              m.ID,
		DisplayName:            disp,
		Vendor:                 vendor,
		MatchKind:              matchKind,
		ContextWindow:          ctxWin,
		MaxOutputTokens:        maxOut,
		ReasoningMode:          rMode,
		ReasoningEffortLevels:  rLevels,
		DefaultReasoningEffort: defEff,
		DefaultThinkingBudget:  defBudget,
		SupportsVision:         deriveVisionSupport(m.Metadata),
		SupportsTools:          metaBool(m.Metadata, true, "supports_function_calling", "supports_tool_choice"),
		SupportsAudio:          metaBool(m.Metadata, false, "supports_audio_input"),
		SupportsPdf:            metaBool(m.Metadata, false, "supports_pdf_input"),
		SupportsPromptCache:    metaBool(m.Metadata, false, "supports_prompt_caching"),
		Traits:                 deriveModelTraits(m.Metadata),
		DeprecationDate:        metaString(m.Metadata, "deprecation_date"),
		SuccessorModel:         metaString(m.Metadata, "successor_model"),
		Rpm:                    metaUint32(m.Metadata, "rpm"),
		Tpm:                    metaUint64(m.Metadata, "tpm"),
		SupportsWebSearch:      metaOptionalBool(m.Metadata, "supports_web_search"),
	}
}

// deriveModelTraits reads what the catalog says the model does NOT accept. Only an explicit false counts; a flag the
// entry does not carry is unknown and changes nothing (no guessing by name).
func deriveModelTraits(meta map[string]any) *mgv1.UpstreamModelTraits {
	no := func(key string) bool {
		v, ok := meta[key].(bool)
		return ok && !v
	}
	t := &mgv1.UpstreamModelTraits{
		RejectsSampling:          no("supports_sampling_params"),
		RejectsNativeTools:       no("supports_function_calling"),
		RejectsParallelToolCalls: no("supports_parallel_function_calling"),
		RejectsStreaming:         no("supports_native_streaming"),
		RejectsSystemMessages:    no("supports_system_messages"),
		RejectsAssistantPrefill:  no("supports_assistant_prefill"),
		RejectsForcedToolUse:     no("supports_forced_tool_use"),
		RejectsToolChoice:        no("supports_tool_choice"),
	}
	adaptive, hasAdaptive := meta["supports_adaptive_thinking"].(bool)
	legacy, hasLegacy := meta["supports_legacy_thinking"].(bool)
	switch {
	case hasAdaptive && adaptive && hasLegacy && !legacy:
		t.ThinkingStyle = "adaptive"
	case hasLegacy && legacy && hasAdaptive && !adaptive:
		t.ThinkingStyle = "enabled"
	}
	return t
}

func metaUint64(meta map[string]any, key string) uint64 {
	if n, ok := meta[key].(float64); ok && n > 0 {
		return uint64(n)
	}
	return 0
}

func metaOptionalBool(meta map[string]any, key string) *bool {
	if v, ok := meta[key].(bool); ok {
		return &v
	}
	return nil
}

// heuristicFallbackMetadata derives baseline metadata for custom/unrecognized model IDs not found in NarraFork catalog.
// `SupportsVision` defaults to `true` so user-attached images are NEVER silently stripped before reaching the model!
func heuristicFallbackMetadata(cleanID string) *mgv1.CatalogModelMetadata {
	vendor := ""
	switch {
	case strings.HasPrefix(cleanID, "gpt-") || strings.HasPrefix(cleanID, "o1") || strings.HasPrefix(cleanID, "o3") || strings.HasPrefix(cleanID, "o4"):
		vendor = "openai"
	case strings.HasPrefix(cleanID, "claude-"):
		vendor = "anthropic"
	case strings.HasPrefix(cleanID, "gemini-"):
		vendor = "google"
	case strings.HasPrefix(cleanID, "deepseek"):
		vendor = "deepseek"
	case strings.HasPrefix(cleanID, "qwen") || strings.HasPrefix(cleanID, "qwq"):
		vendor = "qwen"
	case strings.HasPrefix(cleanID, "glm"):
		vendor = "zhipu"
	case strings.HasPrefix(cleanID, "kimi") || strings.HasPrefix(cleanID, "moonshot"):
		vendor = "moonshot"
	case strings.HasPrefix(cleanID, "minimax"):
		vendor = "minimax"
	case strings.HasPrefix(cleanID, "grok"):
		vendor = "xai"
	}
	if vendor == "" {
		return &mgv1.CatalogModelMetadata{
			CatalogId:      "",
			DisplayName:    cleanID,
			MatchKind:      "unmatched",
			ReasoningMode:  "disabled",
			SupportsVision: true,
			SupportsTools:  true,
		}
	}
	rMode, rLevels, defEff, defBudget := deriveReasoningProfile(cleanID, vendor, false, nil)
	ctxWin := uint32(128000)
	if vendor == "anthropic" || vendor == "openai" {
		ctxWin = 200000
	} else if vendor == "google" {
		ctxWin = 1000000
	}
	return &mgv1.CatalogModelMetadata{
		CatalogId:              cleanID,
		DisplayName:            cleanID,
		Vendor:                 vendor,
		MatchKind:              "prefix",
		ContextWindow:          ctxWin,
		MaxOutputTokens:        16384,
		ReasoningMode:          rMode,
		ReasoningEffortLevels:  rLevels,
		DefaultReasoningEffort: defEff,
		DefaultThinkingBudget:  defBudget,
		SupportsVision:         true,
		SupportsTools:          true,
		SupportsPromptCache:    true,
	}
}
