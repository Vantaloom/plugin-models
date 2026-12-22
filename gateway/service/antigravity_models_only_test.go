package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// E6: Antigravity's model list (`models.listSource`) is the conversation's own when it has one (`only`), never every
// gateway model; ids keep the global bare / qualified rule so a bare id still routes to its one channel.
func TestAntigravityModelsOnlyTheConversations(t *testing.T) {
	ctx := context.Background()
	gw, err := NewHandler(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	for _, ch := range []*mgv1.ModelChannel{
		{ChannelId: "ch_one", Name: "One", DialectId: "anthropic-v1", RawBaseUrl: "https://one.example.com", Enabled: true,
			UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "shared"}, {ModelId: "a"}, {ModelId: "b"}}},
		{ChannelId: "ch_two", Name: "Two", DialectId: "anthropic-v1", RawBaseUrl: "https://two.example.com", Enabled: true,
			UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "shared"}, {ModelId: "c"}}},
	} {
		if _, err := gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{Channel: ch})); err != nil {
			t.Fatal(err)
		}
	}
	list := func(query string) []string {
		rec := httptest.NewRecorder()
		gw.ServeLLMProxyHTTP(rec, httptest.NewRequest(http.MethodGet, "/v3/llm-proxy/v1/models?format=antigravity"+query, nil))
		var payload struct {
			List []struct {
				ModelID string `json:"modelId"`
			} `json:"list"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("%s: %v", rec.Body.String(), err)
		}
		var ids []string
		for _, m := range payload.List {
			ids = append(ids, m.ModelID)
		}
		slices.Sort(ids)
		return ids
	}
	if got := list(""); len(got) != 5 {
		t.Fatalf("without a conversation list every model is listed: %v", got)
	}
	got := list("&only=" + url.QueryEscape("ch_two::shared,ch_one::a"))
	if want := []string{"a", "ch_two::shared"}; !slices.Equal(got, want) {
		t.Fatalf("conversation list: got %v, want %v", got, want)
	}
	if got := list("&only="); len(got) != 0 {
		t.Fatalf("an empty conversation list lists nothing: %v", got)
	}
}
