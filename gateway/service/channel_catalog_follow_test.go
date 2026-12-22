package service

import (
	"context"
	"slices"
	"testing"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// A usable model without custom overrides follows the catalog: what was copied in when it was added (here the old
// low/medium/high) gives way to what the catalog says now. A model with custom overrides keeps its own.
func TestUsableModelWithoutOverridesFollowsTheCatalog(t *testing.T) {
	ctx := context.Background()
	gw, err := NewHandler(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	gw.catalog.loadSnapshot(rawCatalogSnapshot{SchemaVersion: 2, SourceVersion: "test", Models: []rawCatalogModel{{
		ID: "gpt-6.1-sol",
		Metadata: map[string]any{
			"litellm_provider": "openai", "supports_reasoning": true, "max_input_tokens": float64(922000),
			"supports_xhigh_reasoning_effort": true, "supports_max_reasoning_effort": true, "supports_minimal_reasoning_effort": false,
		},
	}}}, false)

	stale := []string{"low", "medium", "high"}
	if _, err := gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{Channel: &mgv1.ModelChannel{
		ChannelId: "ch_a", DialectId: "openai-v1", RawBaseUrl: "https://relay.example.com/v1", Enabled: true,
		UsableModels: []*mgv1.ChannelUsableModel{
			{ModelId: "gpt-6.1-sol", ReasoningMode: "levels", ReasoningEffortLevels: stale, ContextWindow: 128000},
		},
	}})); err != nil {
		t.Fatal(err)
	}
	if _, err := gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{Channel: &mgv1.ModelChannel{
		ChannelId: "ch_b", DialectId: "openai-v1", RawBaseUrl: "https://relay.example.com/v1", Enabled: true,
		UsableModels: []*mgv1.ChannelUsableModel{
			{ModelId: "gpt-6.1-sol", HasCustomOverrides: true, ReasoningMode: "levels", ReasoningEffortLevels: stale, ContextWindow: 128000},
		},
	}})); err != nil {
		t.Fatal(err)
	}
	res, err := gw.ListModelChannels(ctx, connect.NewRequest(&mgv1.ListModelChannelsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range res.Msg.GetChannels() {
		um := ch.GetUsableModels()[0]
		switch ch.GetChannelId() {
		case "ch_a":
			if !slices.Equal(um.GetReasoningEffortLevels(), []string{"low", "medium", "high", "xhigh", "max"}) || um.GetContextWindow() != 922000 {
				t.Fatalf("no overrides: %v ctx %d, want the catalog's", um.GetReasoningEffortLevels(), um.GetContextWindow())
			}
		case "ch_b":
			if !slices.Equal(um.GetReasoningEffortLevels(), stale) || um.GetContextWindow() != 128000 {
				t.Fatalf("custom overrides must stay: %v ctx %d", um.GetReasoningEffortLevels(), um.GetContextWindow())
			}
		}
	}
}
