package service

import (
	"encoding/json"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

func TestResponsesContextManagement(t *testing.T) {
	const edits = `{"edits":[{"keep":"all","type":"clear_thinking_20251015"}]}`
	const compact = `[{"type":"compaction","compact_threshold":32000}]`
	for _, tc := range []struct{ name, input, want string }{
		{"Claude Code", edits, ""},
		{"Responses", compact, compact},
		{"empty list", "[]", "[]"},
		{"null", "null", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			canon, _, err := decodeResponsesInbound([]byte(`{"input":"hello","context_management":` + tc.input + `}`))
			if err != nil {
				t.Fatal(err)
			}
			if tc.input == edits {
				// The Messages decoder stores these edits in the shared request.
				canon.ContextManagementJson = edits
			}
			for _, ws := range []bool{false, true} {
				body, err := buildResponsesPayload(canon, &mgv1.DialectUpstreamTarget{}, "gpt-5", VendorOpenAI, llmwire.LearnedQuirks{}, ws, false, false)
				if err != nil {
					t.Fatal(err)
				}
				got := ""
				if value, ok := body["context_management"]; ok {
					raw, err := json.Marshal(value)
					if err != nil {
						t.Fatal(err)
					}
					got = string(raw)
				}
				if got != tc.want {
					t.Fatalf("ws=%v got %s, want %s", ws, got, tc.want)
				}
			}
		})
	}
}

func TestDeferredFunctionIsAvailableAcrossDialects(t *testing.T) {
	canon, _, err := decodeResponsesInbound([]byte(`{"input":"hi","tools":[{"type":"function","name":"Read","parameters":{"type":"object"},"defer_loading":true},{"type":"tool_search"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	for _, native := range []bool{true, false} {
		if !native {
			canon.Tools = canon.Tools[:1]
			canon.Tools[0].SourceDialectId = "anthropic-v1"
		}
		for _, count := range []bool{false, true} {
			body, err := buildResponsesPayload(canon, &mgv1.DialectUpstreamTarget{}, "gpt-5", VendorOpenAI, llmwire.LearnedQuirks{}, false, false, count)
			if err != nil {
				t.Fatal(err)
			}
			tool := body["tools"].([]map[string]any)[0]
			if tool["name"] != "Read" || (tool["defer_loading"] == true) != native {
				t.Fatalf("native=%v count=%v tool=%v", native, count, tool)
			}
		}
	}
}
