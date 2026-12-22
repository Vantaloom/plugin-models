package service

import (
	"encoding/json"
	"strings"
	"unicode"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

type claudeModelProfile struct {
	supportsAdaptive      bool
	supportsManual        bool
	defaultThinkingOn     bool
	defaultDisplayOmitted bool
	supportsDisable       bool
	disableAsBetweenTools bool
	disallowPrefill       bool
	strictSampling        bool // forbids temperature, top_p, top_k even at 1.0!
	singleSampling45      bool // Claude 4.5 forbids sending both temperature & top_p simultaneously
	supportsEffort        bool
	supportsXHigh         bool
	supportsMax           bool
	offEffortCapHigh      bool
	stripCacheTTL         bool
}

func normalizeClaudeModelID(model string) string {
	id := strings.ToLower(strings.TrimSpace(model))
	id = strings.TrimPrefix(id, "models/")
	if slash := strings.LastIndexByte(id, '/'); slash >= 0 {
		id = id[slash+1:]
	}
	for _, p := range []string{"us.", "eu.", "apac.", "jp.", "au.", "us-gov.", "global."} {
		id = strings.TrimPrefix(id, p)
	}
	id = strings.TrimPrefix(id, "anthropic.")
	id = strings.TrimSuffix(id, "-thinking")
	id = strings.ReplaceAll(id, "claude-opus-5.5", "claude-opus-5-5")
	id = strings.ReplaceAll(id, "claude-sonnet-5.5", "claude-sonnet-5-5")
	id = strings.ReplaceAll(id, "claude-haiku-5.5", "claude-haiku-5-5")
	id = strings.ReplaceAll(id, "claude-sonnet-4.6", "claude-sonnet-4-6")
	id = strings.ReplaceAll(id, "claude-opus-4.6", "claude-opus-4-6")
	id = strings.ReplaceAll(id, "claude-opus-4.7", "claude-opus-4-7")
	id = strings.ReplaceAll(id, "claude-sonnet-4.5", "claude-sonnet-4-5")
	id = strings.ReplaceAll(id, "claude-opus-4.5", "claude-opus-4-5")
	id = strings.ReplaceAll(id, "claude-haiku-4.5", "claude-haiku-4-5")
	if colon := strings.IndexByte(id, ':'); colon > 0 {
		id = id[:colon]
	}
	if len(id) >= 9 && id[len(id)-9] == '-' {
		allDigits := true
		for _, r := range id[len(id)-8:] {
			if !unicode.IsDigit(r) {
				allDigits = false
				break
			}
		}
		if allDigits {
			id = id[:len(id)-9]
		}
	}
	return id
}

func profileForModel(model string, vendor AnthropicVendorKind, quirks llmwire.LearnedQuirks) claudeModelProfile {
	if isThirdPartyAnthropicCompat(vendor) {
		p := claudeModelProfile{
			supportsAdaptive: false,
			supportsManual:   true,
			supportsDisable:  true,
			stripCacheTTL:    true,
		}
		mLow := strings.ToLower(strings.TrimSpace(model))
		if vendor == AnthropicMiniMax && (strings.Contains(mLow, "m3") || strings.Contains(mLow, "m4")) {
			p.supportsAdaptive = true
			p.supportsEffort = true
			p.supportsMax = true
			p.strictSampling = true
		}
		if vendor == AnthropicKimi && (strings.Contains(mLow, "thinking") || strings.Contains(mLow, "k2.7")) {
			p.supportsDisable = false
		}
		applyLearnedOverrides(&p, quirks)
		return p
	}

	id := normalizeClaudeModelID(model)
	p := claudeModelProfile{
		supportsManual:  true,
		supportsDisable: true,
	}

	switch {
	case strings.HasPrefix(id, "claude-fable-5"),
		strings.HasPrefix(id, "claude-mythos-5"),
		strings.HasPrefix(id, "claude-opus-5-5"):
		p.supportsAdaptive = true
		p.supportsManual = false
		p.defaultThinkingOn = true
		p.defaultDisplayOmitted = true
		p.supportsDisable = false
		p.disallowPrefill = true
		p.strictSampling = true
		p.supportsEffort = true
		p.supportsXHigh = true
		p.supportsMax = true

	case strings.HasPrefix(id, "claude-sonnet-5-5"):
		p.supportsAdaptive = true
		p.supportsManual = false
		p.defaultThinkingOn = true
		p.defaultDisplayOmitted = true
		p.supportsDisable = false
		p.disableAsBetweenTools = true
		p.offEffortCapHigh = true
		p.disallowPrefill = true
		p.strictSampling = true
		p.supportsEffort = true
		p.supportsXHigh = true
		p.supportsMax = true

	case strings.HasPrefix(id, "claude-mythos-preview"):
		p.supportsAdaptive = true
		p.supportsManual = true
		p.defaultThinkingOn = true
		p.supportsDisable = false
		p.disallowPrefill = true
		p.strictSampling = true
		p.supportsEffort = true
		p.supportsMax = true

	case strings.HasPrefix(id, "claude-opus-5"),
		strings.HasPrefix(id, "claude-sonnet-5"),
		strings.HasPrefix(id, "claude-haiku-5"),
		strings.HasPrefix(id, "claude-opus-4-8"),
		strings.HasPrefix(id, "claude-opus-4-7"):
		p.supportsAdaptive = true
		p.supportsManual = false
		p.defaultThinkingOn = strings.HasPrefix(id, "claude-opus-5") || strings.HasPrefix(id, "claude-sonnet-5") || strings.HasPrefix(id, "claude-haiku-5")
		p.defaultDisplayOmitted = true
		p.offEffortCapHigh = true
		p.disallowPrefill = true
		p.strictSampling = true
		p.supportsEffort = true
		p.supportsXHigh = true
		p.supportsMax = true

	case strings.HasPrefix(id, "claude-opus-4-6"),
		strings.HasPrefix(id, "claude-sonnet-4-6"):
		p.supportsAdaptive = true
		p.supportsManual = true
		p.disallowPrefill = true
		p.supportsEffort = true
		p.supportsMax = true

	case strings.HasPrefix(id, "claude-opus-4-5"):
		p.supportsManual = true
		p.singleSampling45 = true
		p.supportsEffort = true

	case strings.HasPrefix(id, "claude-sonnet-4-5"),
		strings.HasPrefix(id, "claude-haiku-4-5"):
		p.supportsManual = true
		p.singleSampling45 = true
	}

	applyLearnedOverrides(&p, quirks)
	return p
}

func applyLearnedOverrides(p *claudeModelProfile, quirks llmwire.LearnedQuirks) {
	switch quirks.ThinkingModeOverride {
	case "enabled":
		p.supportsAdaptive = false
		p.supportsManual = true
	case "adaptive":
		p.supportsAdaptive = true
		p.supportsManual = false
	case "between_tools":
		p.supportsDisable = false
		p.disableAsBetweenTools = true
	}
	if quirks.RejectsSampling {
		p.strictSampling = true
	}
	switch quirks.EffortCeiling {
	case "high":
		p.supportsXHigh = false
		p.supportsMax = false
	case "omit":
		p.supportsEffort = false
	}
}

func effortFromCanonicalOrBudget(th *mgv1.CanonicalThinkingConfig) string {
	if th == nil {
		return ""
	}
	switch th.GetEffort() {
	case mgv1.ReasoningEffort_REASONING_EFFORT_LOW, mgv1.ReasoningEffort_REASONING_EFFORT_MINIMAL:
		return "low"
	case mgv1.ReasoningEffort_REASONING_EFFORT_MEDIUM:
		return "medium"
	case mgv1.ReasoningEffort_REASONING_EFFORT_HIGH:
		return "high"
	case mgv1.ReasoningEffort_REASONING_EFFORT_XHIGH:
		return "xhigh"
	case mgv1.ReasoningEffort_REASONING_EFFORT_MAX:
		return "max"
	}
	if b := th.GetBudgetTokens(); b > 0 {
		switch {
		case b <= 1024:
			return "low"
		case b <= 8192:
			return "medium"
		default:
			return "high"
		}
	}
	return ""
}

func clampClaudeEffort(eff string, p claudeModelProfile, thinkingOff bool) string {
	if eff == "" || !p.supportsEffort {
		return ""
	}
	if thinkingOff && p.offEffortCapHigh && (eff == "xhigh" || eff == "max") {
		return "high"
	}
	if eff == "xhigh" && !p.supportsXHigh {
		return "high"
	}
	if eff == "max" && !p.supportsMax {
		return "high"
	}
	return eff
}

func applyAnthropicThinkingOutputAndSampling(
	body map[string]any,
	canon *mgv1.CanonicalGenerateRequest,
	prof claudeModelProfile,
	vendor AnthropicVendorKind,
	quirks llmwire.LearnedQuirks,
	maxTokens uint32,
	forCountTokens bool,
) {
	is3rdParty := isThirdPartyAnthropicCompat(vendor)
	th := canon.GetThinking()
	var thinkingObj map[string]any
	var outEffort string
	thinkingActive := false

	if th != nil && !quirks.StrippedParams["thinking"] {
		reqMode := th.GetMode()
		reqDisabled := reqMode == mgv1.ThinkingMode_THINKING_MODE_DISABLED || th.GetEffort() == mgv1.ReasoningEffort_REASONING_EFFORT_NONE
		reqBetween := reqMode == mgv1.ThinkingMode_THINKING_MODE_BETWEEN_TOOLS
		reqOn := reqMode == mgv1.ThinkingMode_THINKING_MODE_ADAPTIVE ||
			reqMode == mgv1.ThinkingMode_THINKING_MODE_ENABLED ||
			reqMode == mgv1.ThinkingMode_THINKING_MODE_AUTO ||
			th.GetEnabled() ||
			th.GetBudgetTokens() > 0 ||
			(th.GetEffort() != mgv1.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED && th.GetEffort() != mgv1.ReasoningEffort_REASONING_EFFORT_NONE)

		rawEff := effortFromCanonicalOrBudget(th)

		if reqDisabled || reqBetween {
			if reqBetween || prof.disableAsBetweenTools {
				thinkingObj = map[string]any{"type": "between_tools"}
				outEffort = clampClaudeEffort(rawEff, prof, true)
			} else if !prof.supportsDisable {
				if prof.supportsAdaptive {
					thinkingObj = map[string]any{"type": "adaptive"}
					if th.GetDisplay() == mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED {
						thinkingObj["display"] = "omitted"
					} else {
						thinkingObj["display"] = "summarized"
					}
					outEffort = "low"
					thinkingActive = true
				} else {
					thinkingObj = map[string]any{"type": "enabled", "budget_tokens": 1024}
					thinkingActive = true
				}
			} else {
				thinkingObj = map[string]any{"type": "disabled"}
				outEffort = clampClaudeEffort(rawEff, prof, true)
			}
		} else if reqOn {
			thinkingActive = true
			preferManual := prof.supportsManual && th.GetBudgetTokens() > 0 && reqMode == mgv1.ThinkingMode_THINKING_MODE_ENABLED
			if prof.supportsAdaptive && !preferManual {
				thinkingObj = map[string]any{"type": "adaptive"}
				if !is3rdParty {
					if th.GetDisplay() == mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED {
						thinkingObj["display"] = "omitted"
					} else if th.GetDisplay() == mgv1.ThinkingDisplay_THINKING_DISPLAY_SUMMARIZED || prof.defaultDisplayOmitted {
						thinkingObj["display"] = "summarized"
					}
				}
				outEffort = clampClaudeEffort(rawEff, prof, false)
			} else if prof.supportsManual {
				budget := th.GetBudgetTokens()
				if budget < 1024 {
					switch rawEff {
					case "low":
						budget = 2048
					case "high", "xhigh", "max":
						budget = 16000
					default:
						budget = 4096
					}
				}
				if !forCountTokens && maxTokens <= budget {
					maxTokens = budget + 4096
					body["max_tokens"] = maxTokens
				}
				thinkingObj = map[string]any{
					"type":          "enabled",
					"budget_tokens": budget,
				}
				if !is3rdParty && th.GetDisplay() == mgv1.ThinkingDisplay_THINKING_DISPLAY_OMITTED {
					thinkingObj["display"] = "omitted"
				}
				outEffort = clampClaudeEffort(rawEff, prof, false)
			}
		}
	} else if prof.defaultThinkingOn {
		thinkingActive = true
		if prof.defaultDisplayOmitted && !is3rdParty {
			thinkingObj = map[string]any{"type": "adaptive", "display": "summarized"}
		}
	}

	if thinkingObj != nil {
		body["thinking"] = thinkingObj
	}

	outputCfg := map[string]any{}
	if outEffort != "" && !quirks.StrippedParams["output_config"] {
		outputCfg["effort"] = outEffort
	}
	if s := strings.TrimSpace(canon.GetResponseJsonSchema()); s != "" && !forCountTokens {
		var rawSchema json.RawMessage = []byte(s)
		outputCfg["format"] = map[string]any{
			"type":   "json_schema",
			"schema": rawSchema,
		}
	}
	if len(outputCfg) > 0 && !quirks.StrippedParams["output_config"] {
		body["output_config"] = outputCfg
	}

	if forCountTokens {
		return
	}
	if len(canon.GetStopSequences()) > 0 {
		body["stop_sequences"] = canon.GetStopSequences()
	}
	if !prof.strictSampling && vendor != AnthropicMiniMax {
		if thinkingActive {
			if canon.TopP != nil && canon.GetTopP() >= 0.95 && canon.GetTopP() <= 1.0 && !quirks.StrippedParams["top_p"] {
				body["top_p"] = canon.GetTopP()
			}
		} else {
			if canon.Temperature != nil && !quirks.StrippedParams["temperature"] {
				body["temperature"] = canon.GetTemperature()
			}
			if canon.TopP != nil && (!prof.singleSampling45 || canon.Temperature == nil) && !quirks.StrippedParams["top_p"] {
				body["top_p"] = canon.GetTopP()
			}
			if canon.TopK != nil && !is3rdParty && !quirks.StrippedParams["top_k"] {
				body["top_k"] = canon.GetTopK()
			}
		}
	} else if vendor == AnthropicMiniMax && !prof.strictSampling && canon.Temperature != nil && !quirks.StrippedParams["temperature"] {
		tVal := canon.GetTemperature()
		if tVal <= 0 {
			tVal = 0.01
		} else if tVal > 1.0 {
			tVal = 1.0
		}
		body["temperature"] = tVal
	}
}
