package service

import (
	"context"
	"testing"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// A usable model whose 「工具调用」 the user turned off goes upstream with tools as text from the first request (the
// dialects downgrade on traits.RejectsNativeTools and read the calls back from the text); one left on is untouched.
func TestToolCallingSwitchBecomesUpstreamTrait(t *testing.T) {
	ctx := context.Background()
	gw, err := NewHandler(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	if _, err := gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{Channel: &mgv1.ModelChannel{
		ChannelId: "ch_t", DialectId: "openai-v1", RawBaseUrl: "https://relay.example.com/v1", Enabled: true, ProxyId: "direct",
		UsableModels: []*mgv1.ChannelUsableModel{
			{ModelId: "with-tools", SupportsTools: true},
			{ModelId: "text-only", HasCustomOverrides: true, SupportsTools: false}, // the drilldown marks a changed capability as custom
		},
	}})); err != nil {
		t.Fatal(err)
	}
	st, _ := gw.store.Get()
	found := map[string]bool{}
	for _, r := range st.Routes {
		for _, tg := range r.Targets {
			if tg.ChannelID != "ch_t" || found[tg.UpstreamModel] {
				continue
			}
			found[tg.UpstreamModel] = true
			target, err := gw.buildDialectTarget(ctx, r.RouteID, tg, "")
			if err != nil {
				t.Fatalf("%s: %v", tg.UpstreamModel, err)
			}
			want := tg.UpstreamModel == "text-only"
			if tg.RejectsNativeTools != want || target.GetModelTraits().GetRejectsNativeTools() != want {
				t.Fatalf("%s: stored %v, traits %v, want %v", tg.UpstreamModel, tg.RejectsNativeTools, target.GetModelTraits().GetRejectsNativeTools(), want)
			}
		}
	}
	if !found["with-tools"] || !found["text-only"] {
		t.Fatalf("targets found: %v", found)
	}
}
