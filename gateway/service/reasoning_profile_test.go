package service

import (
	"slices"
	"testing"
)

// The catalog carries per-level flags for models without a reasoning_effort_levels list; they are what the model
// takes, not a guess from its name (gpt-6.1-sol showed only low/medium/high).
func TestEffortLevelsComeFromTheCatalogFlags(t *testing.T) {
	sol := map[string]any{ // gpt-6.1-sol as NarraFork lists it
		"supports_reasoning":                true,
		"supports_max_reasoning_effort":     true,
		"supports_minimal_reasoning_effort": false,
		"supports_none_reasoning_effort":    false,
		"supports_xhigh_reasoning_effort":   true,
	}
	mode, levels, def, _ := deriveReasoningProfile("gpt-6.1-sol", "openai", true, sol)
	if mode != "levels" || !slices.Equal(levels, []string{"low", "medium", "high", "xhigh", "max"}) || def != "medium" {
		t.Fatalf("gpt-6.1-sol = %s %v default %s", mode, levels, def)
	}

	luna := map[string]any{"supports_none_reasoning_effort": true, "supports_xhigh_reasoning_effort": true, "supports_max_reasoning_effort": true, "supports_minimal_reasoning_effort": false}
	if _, levels, _, _ := deriveReasoningProfile("gpt-6-luna", "openai", true, luna); !slices.Equal(levels, []string{"none", "low", "medium", "high", "xhigh", "max"}) {
		t.Fatalf("gpt-6-luna = %v", levels)
	}

	// An explicit list still wins, and the catalog's default effort is taken when it is one of the levels.
	terra := map[string]any{"reasoning_effort_levels": []any{"low", "medium", "high", "xhigh", "max"}, "default_reasoning_effort": "high", "supports_none_reasoning_effort": true}
	if _, levels, def, _ := deriveReasoningProfile("gpt-6.1-terra", "openai", true, terra); !slices.Equal(levels, []string{"low", "medium", "high", "xhigh", "max"}) || def != "high" {
		t.Fatalf("gpt-6.1-terra = %v default %s", levels, def)
	}

	// No reasoning data in the entry at all: the name-based profile as before.
	if _, levels, _, _ := deriveReasoningProfile("gpt-5", "openai", true, map[string]any{}); !slices.Equal(levels, []string{"minimal", "low", "medium", "high"}) {
		t.Fatalf("gpt-5 without flags = %v", levels)
	}
}

// What the catalog says a model does not accept becomes request traits (only explicit false counts); deprecation,
// successor, rate limits and native web search reach the drill-down.
func TestCatalogEntryCarriesTraitsAndManagementFields(t *testing.T) {
	opus := rawCatalogModel{ID: "claude-opus-4-8", Metadata: map[string]any{
		"litellm_provider":           "anthropic",
		"supports_sampling_params":   false,
		"supports_adaptive_thinking": true,
		"deprecation_date":           "2026-02-19",
		"successor_model":            "claude-opus-5-5",
		"rpm":                        float64(1000),
		"tpm":                        float64(4000000),
		"supports_web_search":        true,
	}}
	md := deriveCatalogMetadata(opus, "exact")
	tr := md.GetTraits()
	if !tr.GetRejectsSampling() || tr.GetRejectsNativeTools() || tr.GetRejectsStreaming() {
		t.Fatalf("traits = %+v", tr)
	}
	if tr.GetThinkingStyle() != "" {
		t.Fatalf("adaptive supported but legacy not stated: no forced style, got %q", tr.GetThinkingStyle())
	}
	if md.GetDeprecationDate() != "2026-02-19" || md.GetSuccessorModel() != "claude-opus-5-5" || md.GetRpm() != 1000 || md.GetTpm() != 4000000 {
		t.Fatalf("management fields = %+v", md)
	}
	if md.SupportsWebSearch == nil || !md.GetSupportsWebSearch() {
		t.Fatal("web search support must be carried as known-true")
	}

	pro := deriveCatalogMetadata(rawCatalogModel{ID: "o1-pro", Metadata: map[string]any{
		"supports_native_streaming": false, "supports_parallel_function_calling": false,
	}}, "exact")
	if !pro.GetTraits().GetRejectsStreaming() || !pro.GetTraits().GetRejectsParallelToolCalls() || pro.SupportsWebSearch != nil {
		t.Fatalf("o1-pro = %+v", pro)
	}
}
