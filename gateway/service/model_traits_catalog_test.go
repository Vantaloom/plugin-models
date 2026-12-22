package service

import "testing"

// G3: the catalog's "does not support" flags become upstream model traits; a flag that is true or missing changes
// nothing (the catalog only ever narrows what is sent).
func TestCatalogFlagsBecomeModelTraits(t *testing.T) {
	tr := deriveModelTraits(map[string]any{
		"supports_system_messages":   false,
		"supports_assistant_prefill": false,
		"supports_forced_tool_use":   false,
		"supports_tool_choice":       false,
		"supports_sampling_params":   true,
	})
	if !tr.GetRejectsSystemMessages() || !tr.GetRejectsAssistantPrefill() || !tr.GetRejectsForcedToolUse() || !tr.GetRejectsToolChoice() || tr.GetRejectsSampling() {
		t.Fatalf("traits: %+v", tr)
	}
	if tr := deriveModelTraits(map[string]any{}); tr.GetRejectsSystemMessages() || tr.GetRejectsToolChoice() {
		t.Fatalf("missing flags change nothing: %+v", tr)
	}
}
