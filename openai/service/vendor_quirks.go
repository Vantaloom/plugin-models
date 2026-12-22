package service

import (
	"net/url"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

type VendorKind string

const (
	VendorOpenAI     VendorKind = "openai"
	VendorCodex      VendorKind = "codex"
	VendorAzure      VendorKind = "azure"
	VendorDeepSeek   VendorKind = "deepseek"
	VendorMiniMax    VendorKind = "minimax"
	VendorGLM        VendorKind = "glm"
	VendorKimi       VendorKind = "kimi"
	VendorStepFun    VendorKind = "stepfun"
	VendorGemini     VendorKind = "gemini"
	VendorVolcengine VendorKind = "volcengine"
	VendorQwen       VendorKind = "qwen"
	VendorOpenRouter VendorKind = "openrouter"
	VendorXAI        VendorKind = "xai"
	// VendorGeneric is an upstream we do not recognise (a relay, a self-hosted server…). It is not treated as OpenAI:
	// no developer role, no system message mid-conversation, none of OpenAI's own fields (store, prompt_cache_key,
	// metadata, service_tier, safety_identifier, verbosity, prompt_cache_retention, web_search_options), reasoning_effort
	// only when the request asked for it, `strict` only when true. Model-name rules (an OpenAI reasoning model takes
	// max_completion_tokens and no sampling) still follow the model.
	VendorGeneric VendorKind = "generic"
)

// isOpenAIEndpoint: OpenAI's own API (or Azure's), which takes OpenAI-only fields and the developer role.
func isOpenAIEndpoint(vendor VendorKind) bool {
	return vendor == VendorOpenAI || vendor == VendorAzure
}

// usesOpenAIModelRules: an OpenAI model behind OpenAI's API, or behind a relay we do not recognise (which forwards
// it there): max_completion_tokens, no sampling parameters on reasoning models.
func usesOpenAIModelRules(vendor VendorKind, model string) bool {
	return isOpenAIEndpoint(vendor) || (vendor == VendorGeneric && isOpenAIReasoningModel(model))
}

const geminiSkipThoughtValidator = "skip_thought_signature_validator"

// isOfficialDeepSeekUpstream returns true ONLY when the upstream HTTP endpoint host itself is
// DeepSeek (`deepseek.com`). `VendorHint == "deepseek"` identifies the model family (e.g. a
// `deepseek-*` model hosted on a third-party OpenAI-v1 relay) and MUST NOT inject DeepSeek-only
// `deepseek_web_search` / `deepseek_read_url` tool types into third-party relays!
func isOfficialDeepSeekUpstream(target *mgv1.DialectUpstreamTarget) bool {
	if target == nil {
		return false
	}
	baseLower := strings.ToLower(strings.TrimSpace(target.GetBaseUrl()))
	return strings.Contains(baseLower, "deepseek.com")
}

// detectVendor identifies the concrete OpenAI-v1 / Responses upstream vendor from `VendorHint`, `CodexMode`, `BaseUrl`, and `model`.
func detectVendor(target *mgv1.DialectUpstreamTarget, model string) VendorKind {
	if target != nil && target.GetCodexMode() {
		return VendorCodex
	}
	hint := strings.ToLower(strings.TrimSpace(target.GetVendorHint()))
	switch hint {
	case "openai":
		return VendorOpenAI
	case "codex":
		return VendorCodex
	case "azure":
		return VendorAzure
	case "deepseek":
		return VendorDeepSeek
	case "minimax":
		return VendorMiniMax
	case "glm", "zhipu", "bigmodel", "zai", "z.ai":
		return VendorGLM
	case "kimi", "moonshot":
		return VendorKimi
	case "step", "stepfun":
		return VendorStepFun
	case "gemini", "google":
		return VendorGemini
	case "seed", "doubao", "volcengine", "ark", "bytedance":
		return VendorVolcengine
	case "qwen", "dashscope", "aliyun":
		return VendorQwen
	case "openrouter":
		return VendorOpenRouter
	case "xai", "grok":
		return VendorXAI
	}

	baseLower := strings.ToLower(strings.TrimSpace(target.GetBaseUrl()))
	switch {
	case baseLower == "" || strings.Contains(baseLower, "api.openai.com"):
		return VendorOpenAI
	case strings.Contains(baseLower, "chatgpt.com/backend-api/codex"):
		return VendorCodex
	case strings.Contains(baseLower, ".openai.azure.com") || strings.Contains(baseLower, ".services.ai.azure.com"):
		return VendorAzure
	case strings.Contains(baseLower, "deepseek.com"):
		return VendorDeepSeek
	case strings.Contains(baseLower, "minimax.io") || strings.Contains(baseLower, "minimaxi.com"):
		return VendorMiniMax
	case strings.Contains(baseLower, "bigmodel.cn") || strings.Contains(baseLower, "api.z.ai"):
		return VendorGLM
	case strings.Contains(baseLower, "moonshot.cn") || strings.Contains(baseLower, "moonshot.ai") || strings.Contains(baseLower, "kimi.com"):
		return VendorKimi
	case strings.Contains(baseLower, "stepfun.com") || strings.Contains(baseLower, "stepfun.ai"):
		return VendorStepFun
	case strings.Contains(baseLower, "generativelanguage.googleapis.com") || strings.Contains(baseLower, "/v1beta/openai"):
		return VendorGemini
	case strings.Contains(baseLower, "volces.com") || strings.Contains(baseLower, "bytepluses.com"):
		return VendorVolcengine
	case strings.Contains(baseLower, "dashscope"):
		return VendorQwen
	case strings.Contains(baseLower, "openrouter.ai"):
		return VendorOpenRouter
	case strings.Contains(baseLower, "api.x.ai"):
		return VendorXAI
	}

	m := strings.ToLower(strings.TrimSpace(model))
	switch {
	case strings.HasPrefix(m, "deepseek-"):
		return VendorDeepSeek
	case strings.HasPrefix(m, "minimax-") || strings.HasPrefix(m, "abab"):
		return VendorMiniMax
	case strings.HasPrefix(m, "glm-"):
		return VendorGLM
	case strings.HasPrefix(m, "kimi-") || strings.HasPrefix(m, "moonshot-"):
		return VendorKimi
	case strings.HasPrefix(m, "step-"):
		return VendorStepFun
	case strings.HasPrefix(m, "gemini-"):
		return VendorGemini
	case strings.HasPrefix(m, "doubao-") || strings.HasPrefix(m, "seed-"):
		return VendorVolcengine
	case strings.HasPrefix(m, "qwen") || strings.HasPrefix(m, "qwq-"):
		return VendorQwen
	case strings.HasPrefix(m, "grok-"):
		return VendorXAI
	default:
		// Only api.openai.com, Azure or an explicit vendor_hint "openai" is OpenAI: an unknown relay serving gpt-* is not.
		return VendorGeneric
	}
}

func resolveModelsURL(baseURL string, vendor VendorKind) string {
	rawTrim := strings.TrimSpace(baseURL)
	if rawTrim == "" {
		rawTrim = "https://api.openai.com"
	}
	b := strings.TrimRight(rawTrim, "/")
	u, err := url.Parse(b)
	path := ""
	if err == nil {
		path = strings.TrimRight(u.Path, "/")
	}
	if path == "" {
		switch vendor {
		case VendorGLM:
			return b + "/api/paas/v4/models"
		case VendorVolcengine:
			return b + "/api/v3/models"
		case VendorQwen:
			return b + "/compatible-mode/v1/models"
		case VendorGemini:
			return b + "/v1beta/openai/models"
		case VendorOpenRouter:
			return b + "/api/v1/models"
		case VendorAzure:
			return b + "/openai/v1/models"
		}
	}
	norm, _ := llmwire.NormalizeEndpointURL(rawTrim, "models")
	if norm != "" {
		return norm
	}
	return b + "/v1/models"
}

// resolveChatV1URL resolves the exact `/chat/completions` URL for any vendor's base URL shape.
func resolveChatV1URL(baseURL string, vendor VendorKind) string {
	rawTrim := strings.TrimSpace(baseURL)
	if strings.HasSuffix(rawTrim, "#") {
		norm, _ := llmwire.NormalizeEndpointURL(rawTrim, "openai-chat-v1")
		return norm
	}
	b := strings.TrimRight(rawTrim, "/")
	if b == "" {
		b = "https://api.openai.com"
	}
	lb := strings.ToLower(b)
	if strings.HasSuffix(lb, "/chat/completions") || strings.HasSuffix(lb, "/chat/completion") {
		return b
	}
	u, err := url.Parse(b)
	path := ""
	if err == nil {
		path = strings.TrimRight(u.Path, "/")
	}

	switch vendor {
	case VendorGLM:
		if path == "" {
			return b + "/api/paas/v4/chat/completions"
		}
		if strings.HasSuffix(path, "/v4") || strings.HasSuffix(path, "/v1") {
			return b + "/chat/completions"
		}
		return b + "/api/paas/v4/chat/completions"
	case VendorVolcengine:
		if path == "" {
			return b + "/api/v3/chat/completions"
		}
		if strings.HasSuffix(path, "/api/v3") || strings.HasSuffix(path, "/v3") || strings.HasSuffix(path, "/v1") {
			return b + "/chat/completions"
		}
		return b + "/api/v3/chat/completions"
	case VendorQwen:
		if path == "" {
			return b + "/compatible-mode/v1/chat/completions"
		}
		if strings.HasSuffix(path, "/v1") {
			return b + "/chat/completions"
		}
		return b + "/compatible-mode/v1/chat/completions"
	case VendorGemini:
		if path == "" {
			return b + "/v1beta/openai/chat/completions"
		}
		if strings.HasSuffix(path, "/openai") || strings.HasSuffix(path, "/v1") {
			return b + "/chat/completions"
		}
		return b + "/v1beta/openai/chat/completions"
	case VendorOpenRouter:
		if path == "" {
			return b + "/api/v1/chat/completions"
		}
		if strings.HasSuffix(path, "/v1") {
			return b + "/chat/completions"
		}
		return b + "/api/v1/chat/completions"
	case VendorAzure:
		if strings.HasSuffix(path, "/openai/v1") || strings.HasSuffix(path, "/v1") {
			return b + "/chat/completions"
		}
		return b + "/openai/v1/chat/completions"
	default:
		norm, _ := llmwire.NormalizeEndpointURL(b, "openai-chat-v1")
		if norm != "" {
			return norm
		}
		if strings.HasSuffix(path, "/v1") {
			return b + "/chat/completions"
		}
		return b + "/v1/chat/completions"
	}
}

// resolveResponsesHTTPURL resolves `POST .../responses` (plus optional sub-suffix like `/compact` or `/input_tokens`).
func resolveResponsesHTTPURL(baseURL string, vendor VendorKind, subSuffix string, target *mgv1.DialectUpstreamTarget) string {
	rawTrim := strings.TrimSpace(baseURL)
	if strings.HasSuffix(rawTrim, "#") {
		norm, _ := llmwire.NormalizeEndpointURL(rawTrim, "openai-responses")
		return norm + subSuffix
	}
	b := strings.TrimRight(rawTrim, "/")
	if b == "" {
		b = "https://api.openai.com"
	}
	lb := strings.ToLower(b)
	if strings.HasSuffix(lb, "/responses") || strings.HasSuffix(lb, "/response") {
		return b + subSuffix
	}
	u, err := url.Parse(b)
	path := ""
	if err == nil {
		path = strings.TrimRight(u.Path, "/")
	}

	var base string
	switch {
	case vendor == VendorCodex:
		if strings.Contains(lb, "chatgpt.com") && path == "" {
			base = b + "/backend-api/codex/responses"
		} else if strings.HasSuffix(path, "/codex") || strings.HasSuffix(path, "/v1") {
			base = b + "/responses"
		} else {
			base = b + "/v1/responses"
		}
	case vendor == VendorVolcengine:
		if strings.HasSuffix(path, "/api/v3") || strings.HasSuffix(path, "/v3") || strings.HasSuffix(path, "/v1") {
			base = b + "/responses"
		} else {
			base = b + "/api/v3/responses"
		}
	case vendor == VendorDeepSeek && isOfficialDeepSeekUpstream(target):
		if strings.HasSuffix(path, "/v1") {
			base = strings.TrimSuffix(b, "/v1") + "/responses"
		} else {
			base = b + "/responses"
		}
	case vendor == VendorGLM:
		if strings.HasSuffix(path, "/api/v1") || strings.HasSuffix(path, "/v1") {
			base = b + "/responses"
		} else {
			base = b + "/api/v1/responses"
		}
	case vendor == VendorAzure:
		if u != nil && u.RawQuery != "" {
			q := u.Query()
			if av := q.Get("api-version"); av != "" && av != "preview" {
				q.Del("api-version")
				u.RawQuery = q.Encode()
				b = strings.TrimRight(u.String(), "?")
			}
		}
		if strings.HasSuffix(path, "/openai/v1") || strings.HasSuffix(path, "/v1") {
			base = b + "/responses"
		} else {
			base = b + "/openai/v1/responses"
		}
	default:
		norm, _ := llmwire.NormalizeEndpointURL(b, "openai-responses")
		if norm != "" {
			base = norm
		} else if strings.HasSuffix(path, "/v1") {
			base = b + "/responses"
		} else {
			base = b + "/v1/responses"
		}
	}
	return base + subSuffix
}

// resolveResponsesWSURL converts a base URL or HTTP `/responses` URL into `wss://.../responses` (or `ws://...`).
func resolveResponsesWSURL(baseURL string, vendor VendorKind, target *mgv1.DialectUpstreamTarget) string {
	httpURL := resolveResponsesHTTPURL(baseURL, vendor, "", target)
	if strings.HasPrefix(httpURL, "wss://") || strings.HasPrefix(httpURL, "ws://") {
		return httpURL
	}
	if strings.HasPrefix(httpURL, "https://") {
		return "wss://" + strings.TrimPrefix(httpURL, "https://")
	}
	if strings.HasPrefix(httpURL, "http://") {
		return "ws://" + strings.TrimPrefix(httpURL, "http://")
	}
	return "wss://" + httpURL
}

func isThinkingRequested(th *mgv1.CanonicalThinkingConfig) bool {
	if th == nil {
		return false
	}
	switch th.GetMode() {
	case mgv1.ThinkingMode_THINKING_MODE_DISABLED:
		return false
	case mgv1.ThinkingMode_THINKING_MODE_ENABLED,
		mgv1.ThinkingMode_THINKING_MODE_ADAPTIVE,
		mgv1.ThinkingMode_THINKING_MODE_AUTO,
		mgv1.ThinkingMode_THINKING_MODE_BETWEEN_TOOLS:
		return true
	}
	if th.GetEffort() == mgv1.ReasoningEffort_REASONING_EFFORT_NONE {
		return false
	}
	return th.GetEnabled() || th.GetBudgetTokens() > 0 || th.GetEffort() != mgv1.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED
}

func isThinkingExplicitlyDisabled(th *mgv1.CanonicalThinkingConfig) bool {
	if th == nil {
		return false
	}
	return th.GetMode() == mgv1.ThinkingMode_THINKING_MODE_DISABLED ||
		th.GetEffort() == mgv1.ReasoningEffort_REASONING_EFFORT_NONE
}

func isOpenAIReasoningModel(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if slash := strings.LastIndexByte(m, '/'); slash >= 0 {
		m = m[slash+1:]
	}
	return strings.HasPrefix(m, "o1") ||
		strings.HasPrefix(m, "o3") ||
		strings.HasPrefix(m, "o4") ||
		strings.HasPrefix(m, "gpt-5") ||
		strings.HasPrefix(m, "gpt-6") ||
		strings.HasPrefix(m, "codex-")
}

func supportsOpenAINoneEffortSampling(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	return strings.HasPrefix(m, "gpt-5.1") ||
		strings.HasPrefix(m, "gpt-5.2") ||
		strings.HasPrefix(m, "gpt-5.4") ||
		strings.HasPrefix(m, "gpt-5.5") ||
		strings.HasPrefix(m, "gpt-5.6") ||
		strings.HasPrefix(m, "gpt-6")
}

func isGemini3Model(model string) bool {
	m := strings.ToLower(strings.TrimSpace(model))
	if slash := strings.LastIndexByte(m, '/'); slash >= 0 {
		m = m[slash+1:]
	}
	return strings.HasPrefix(m, "gemini-3")
}

func effortToWireString(e mgv1.ReasoningEffort) string {
	switch e {
	case mgv1.ReasoningEffort_REASONING_EFFORT_NONE:
		return "none"
	case mgv1.ReasoningEffort_REASONING_EFFORT_MINIMAL:
		return "minimal"
	case mgv1.ReasoningEffort_REASONING_EFFORT_LOW:
		return "low"
	case mgv1.ReasoningEffort_REASONING_EFFORT_MEDIUM:
		return "medium"
	case mgv1.ReasoningEffort_REASONING_EFFORT_HIGH:
		return "high"
	case mgv1.ReasoningEffort_REASONING_EFFORT_XHIGH, mgv1.ReasoningEffort_REASONING_EFFORT_MAX:
		return "xhigh"
	default:
		return ""
	}
}

func wireStringToEffort(s string) mgv1.ReasoningEffort {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "none":
		return mgv1.ReasoningEffort_REASONING_EFFORT_NONE
	case "minimal":
		return mgv1.ReasoningEffort_REASONING_EFFORT_MINIMAL
	case "low":
		return mgv1.ReasoningEffort_REASONING_EFFORT_LOW
	case "medium":
		return mgv1.ReasoningEffort_REASONING_EFFORT_MEDIUM
	case "high":
		return mgv1.ReasoningEffort_REASONING_EFFORT_HIGH
	case "xhigh":
		return mgv1.ReasoningEffort_REASONING_EFFORT_XHIGH
	case "max":
		return mgv1.ReasoningEffort_REASONING_EFFORT_MAX
	default:
		return mgv1.ReasoningEffort_REASONING_EFFORT_UNSPECIFIED
	}
}

func verbosityToWire(v mgv1.OutputVerbosity) string {
	switch v {
	case mgv1.OutputVerbosity_OUTPUT_VERBOSITY_LOW:
		return "low"
	case mgv1.OutputVerbosity_OUTPUT_VERBOSITY_MEDIUM:
		return "medium"
	case mgv1.OutputVerbosity_OUTPUT_VERBOSITY_HIGH:
		return "high"
	default:
		return ""
	}
}

func serviceTierToWire(st mgv1.ServiceTierMode) string {
	switch st {
	case mgv1.ServiceTierMode_SERVICE_TIER_MODE_AUTO:
		return "auto"
	case mgv1.ServiceTierMode_SERVICE_TIER_MODE_DEFAULT:
		return "default"
	case mgv1.ServiceTierMode_SERVICE_TIER_MODE_FLEX:
		return "flex"
	case mgv1.ServiceTierMode_SERVICE_TIER_MODE_PRIORITY:
		return "priority"
	case mgv1.ServiceTierMode_SERVICE_TIER_MODE_FAST:
		return "fast"
	default:
		return ""
	}
}

func normalizeCacheRetention(s string) string {
	t := strings.TrimSpace(s)
	if strings.EqualFold(t, "in-memory") {
		return "in_memory"
	}
	return t
}

func defaultIfEmpty(s, def string) string {
	if strings.TrimSpace(s) == "" {
		return def
	}
	return s
}
