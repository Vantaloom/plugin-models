package service

import (
	"encoding/json"
	"testing"

	"connectrpc.com/connect"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func TestMessagesContextManagement(t *testing.T) {
	raw := []byte(`{"messages":[{"role":"user","content":"hello"}],"context_management":{"edits":[{"type":"clear_thinking_20251015","keep":"all"}]}}`)
	res, err := NewHandler(nil).DecodeInboundRequest(t.Context(), connect.NewRequest(&mgv1.DecodeInboundRequestRequest{RawBody: raw}))
	if err != nil {
		t.Fatal(err)
	}
	for _, native := range []bool{true, false} {
		canon := res.Msg.Request
		if !native {
			canon.ContextManagementJson = `[{"type":"compaction","compact_threshold":32000}]`
		}
		b, _, err := buildAnthropicPayload(canon, &mgv1.DialectUpstreamTarget{}, "claude-sonnet-4-6", AnthropicOfficial, llmwire.LearnedQuirks{}, false)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if _, present := got["context_management"]; present != native {
			t.Fatalf("native=%v, context_management=%s", native, got["context_management"])
		}
	}
}
