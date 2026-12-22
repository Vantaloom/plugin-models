package service

import (
	"encoding/json"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// The catalog says the model takes no sampling parameters / no parallel tool calls: the very first request leaves
// them out (before, the dialect only learned it from a 400).
func TestCatalogTraitsShapeTheFirstRequest(t *testing.T) {
	temp, par := 0.7, true
	canon := &mgv1.CanonicalGenerateRequest{
		Model:             "some-model",
		Temperature:       &temp,
		ParallelToolCalls: &par,
		Messages: []*mgv1.CanonicalMessage{{
			Role:   mgv1.CanonicalRole_CANONICAL_ROLE_USER,
			Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}},
		}},
	}
	build := func(traits *mgv1.UpstreamModelTraits) map[string]any {
		target := &mgv1.DialectUpstreamTarget{BaseUrl: "https://example.invalid/v1", ModelTraits: traits}
		raw, err := buildChatV1Payload(canon, target, "some-model", VendorQwen, llmwire.LearnedQuirks{}.WithModelTraits(target.GetModelTraits()))
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Fatal(err)
		}
		return body
	}
	if body := build(nil); body["temperature"] == nil {
		t.Fatalf("without catalog traits temperature is sent: %v", body)
	}
	body := build(&mgv1.UpstreamModelTraits{RejectsSampling: true, RejectsParallelToolCalls: true})
	if _, ok := body["temperature"]; ok {
		t.Fatalf("temperature must not be sent: %v", body)
	}
	if _, ok := body["parallel_tool_calls"]; ok {
		t.Fatalf("parallel_tool_calls must not be sent: %v", body)
	}
}
