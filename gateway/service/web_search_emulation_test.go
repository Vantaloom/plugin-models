package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	websearchv1 "vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1/web_searchv1connect"
)

type fakeWebSearch struct {
	web_searchv1connect.WebSearchServiceClient
	mu      sync.Mutex
	queries []string
	fail    error
}

func (f *fakeWebSearch) Search(_ context.Context, req *connect.Request[websearchv1.SearchRequest]) (*connect.Response[websearchv1.SearchResponse], error) {
	f.mu.Lock()
	f.queries = append(f.queries, req.Msg.GetQuery())
	f.mu.Unlock()
	if f.fail != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, f.fail)
	}
	return connect.NewResponse(&websearchv1.SearchResponse{
		Label: "Bing",
		Text:  "Search results for \"" + req.Msg.GetQuery() + "\" (via Bing):\n\n1. Go 1.26 Release Notes\n   https://go.dev/doc/go1.26\n   Green Tea GC is on by default.\n",
		Results: []*websearchv1.SearchResult{
			{Title: "Go 1.26 Release Notes", Url: "https://go.dev/doc/go1.26", Snippet: "Green Tea GC is on by default."},
		},
	}), nil
}

// searchingUpstream answers like a model with the stand-in search function: no search result in the history yet →
// it calls web_search (plus the agent's own read_file when asked to); after a result → it answers from it.
func searchingUpstream(t *testing.T, seen *[]*mgv1.CanonicalGenerateRequest, alsoClientTool bool) model_gatewayv1connect.LlmDialectServiceClient {
	return startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "openai-v1",
		inboundPath: "/v1/chat/completions",
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			*seen = append(*seen, req.GetRequest())
			var result string
			for _, m := range req.GetRequest().GetMessages() {
				for _, b := range m.GetBlocks() {
					if b.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT {
						result = b.GetText()
					}
				}
			}
			var chunks []*mgv1.CanonicalStreamChunk
			chunks = append(chunks, &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "msg_1", Model: "m"})
			if result == "" {
				chunks = append(chunks,
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, ThinkingDelta: "I should search."},
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "Let me look."},
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolCallId: "call_1", ToolName: "web_search"},
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, ToolCallId: "call_1", ArgumentsJsonDelta: `{"query":"go 1.26`},
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, ToolCallId: "call_1", ArgumentsJsonDelta: ` release"}`},
				)
				if alsoClientTool {
					chunks = append(chunks,
						&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolCallId: "call_2", ToolName: "read_file"},
						&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, ToolCallId: "call_2", ArgumentsJsonDelta: `{"path":"go.mod"}`},
					)
				}
				chunks = append(chunks,
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: &mgv1.CanonicalUsage{InputTokens: 100, OutputTokens: 10}},
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE},
				)
			} else {
				answer := "No results to go on."
				if strings.Contains(result, "go.dev/doc/go1.26") {
					answer = "Go 1.26 turns Green Tea GC on (https://go.dev/doc/go1.26)."
				}
				chunks = append(chunks,
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: answer},
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: &mgv1.CanonicalUsage{InputTokens: 180, OutputTokens: 20}},
					&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN},
				)
			}
			for _, c := range chunks {
				if err := stream.Send(&mgv1.StreamUpstreamResponse{Chunk: c}); err != nil {
					return err
				}
			}
			return nil
		},
	})
}

func searchGateway(t *testing.T, dialect model_gatewayv1connect.LlmDialectServiceClient, ws *fakeWebSearch, nativeSearch bool) *Handler {
	t.Helper()
	opts := Options{DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": dialect}}
	if ws != nil {
		opts.WebSearch = ws
	}
	gw, err := NewHandler(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	if _, err := gw.UpsertRoute(context.Background(), connect.NewRequest(&mgv1.UpsertRouteRequest{Route: &mgv1.ModelRoute{
		RouteId: "r1", ModelPattern: "m", Enabled: true,
		Targets: []*mgv1.RouteTarget{{TargetId: "t1", DialectId: "openai-v1", UpstreamModel: "m", Enabled: true, EnableNativeWebSearch: nativeSearch}},
	}})); err != nil {
		t.Fatal(err)
	}
	return gw
}

func searchRequest(toolJSON string, history ...*mgv1.CanonicalMessage) *mgv1.CanonicalGenerateRequest {
	msgs := append([]*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "What is new in Go 1.26?"}}}}, history...)
	return &mgv1.CanonicalGenerateRequest{
		Model:    "m",
		Messages: msgs,
		Tools: []*mgv1.CanonicalToolDefinition{
			{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH, Name: "web_search", RawToolJson: toolJSON},
			{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION, Name: "read_file", InputSchemaJson: `{"type":"object"}`},
		},
	}
}

func collect(t *testing.T, gw *Handler, req *mgv1.CanonicalGenerateRequest, headers map[string]string) []*mgv1.CanonicalStreamChunk {
	t.Helper()
	var out []*mgv1.CanonicalStreamChunk
	if _, err := gw.runAgentRequest(context.Background(), "", req, headers, func(ch *mgv1.CanonicalStreamChunk, _ generateExecutionMeta) error {
		out = append(out, ch)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func kinds(chunks []*mgv1.CanonicalStreamChunk) string {
	var s []string
	for _, c := range chunks {
		k := strings.TrimPrefix(c.GetKind().String(), "STREAM_CHUNK_KIND_")
		if c.GetNativeItemType() != "" {
			k += ":" + c.GetNativeItemType()
		}
		if c.GetToolName() != "" {
			k += ":" + c.GetToolName()
		}
		s = append(s, k)
	}
	return strings.Join(s, " ")
}

// H11: Claude Code's WebSearch request (Anthropic server tool) on a route without native search — the model gets a
// function in its place; its call is run through the web search plugin inside the same response, written back as
// server_tool_use + web_search_tool_result, and the model answers from the results. One message start, one stop,
// the input usage of the last round and the output of both.
func TestGatewayRunsAnthropicServerSearchThroughThePlugin(t *testing.T) {
	var seen []*mgv1.CanonicalGenerateRequest
	ws := &fakeWebSearch{}
	gw := searchGateway(t, searchingUpstream(t, &seen, false), ws, false)
	out := collect(t, gw, searchRequest(`{"type":"web_search_20250305","name":"web_search","max_uses":8}`), nil)

	want := "MESSAGE_START THINKING_DELTA TEXT_DELTA NATIVE_ITEM:server_tool_use NATIVE_ITEM:web_search_tool_result TEXT_DELTA USAGE MESSAGE_STOP"
	if got := kinds(out); got != want {
		t.Fatalf("chunks:\n got %s\nwant %s", got, want)
	}
	if len(ws.queries) != 1 || ws.queries[0] != "go 1.26 release" {
		t.Fatalf("searches: %v", ws.queries)
	}
	var use, result map[string]any
	_ = json.Unmarshal([]byte(out[3].GetNativeItemJson()), &use)
	_ = json.Unmarshal([]byte(out[4].GetNativeItemJson()), &result)
	if use["id"] != "srvtoolu_call_1" || use["name"] != "web_search" || use["input"].(map[string]any)["query"] != "go 1.26 release" {
		t.Fatalf("server_tool_use: %v", use)
	}
	hits := result["content"].([]any)
	if result["tool_use_id"] != "srvtoolu_call_1" || len(hits) != 1 || hits[0].(map[string]any)["url"] != "https://go.dev/doc/go1.26" {
		t.Fatalf("web_search_tool_result: %v", result)
	}
	if !strings.Contains(out[5].GetTextDelta(), "Green Tea GC") {
		t.Fatalf("answer: %q", out[5].GetTextDelta())
	}
	u := out[6].GetUsage()
	if u.GetInputTokens() != 180 || u.GetOutputTokens() != 30 || u.GetWebSearchRequests() != 1 {
		t.Fatalf("usage: %+v", u)
	}
	if out[7].GetStopReason() != mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN {
		t.Fatalf("stop: %v", out[7].GetStopReason())
	}

	// The upstream got a function, never the server tool, and its second round read the search back.
	if len(seen) != 2 {
		t.Fatalf("upstream rounds: %d", len(seen))
	}
	for _, tl := range seen[0].GetTools() {
		if tl.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
			t.Fatal("the server tool went upstream")
		}
	}
	round2 := seen[1].GetMessages()
	asst, res := round2[len(round2)-2], round2[len(round2)-1]
	if asst.GetRole() != mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT || len(asst.GetBlocks()) != 3 ||
		asst.GetBlocks()[0].GetThinking() != "I should search." || asst.GetBlocks()[2].GetArgumentsJson() != `{"query":"go 1.26 release"}` {
		t.Fatalf("assistant round in history: %+v", asst)
	}
	if res.GetRole() != mgv1.CanonicalRole_CANONICAL_ROLE_TOOL || res.GetBlocks()[0].GetToolCallId() != "call_1" ||
		!strings.Contains(res.GetBlocks()[0].GetText(), "https://go.dev/doc/go1.26") {
		t.Fatalf("result in history: %+v", res)
	}
}

// Codex's web_search (Responses hosted tool): written back as a web_search_call item; when the model also calls the
// agent's own tool in that round, the response ends there with the agent's call (after the search), and the next
// request's web_search_call goes upstream as the function call with the results the gateway kept.
func TestGatewayRunsResponsesSearchAndKeepsItsResultsForTheHistory(t *testing.T) {
	var seen []*mgv1.CanonicalGenerateRequest
	ws := &fakeWebSearch{}
	gw := searchGateway(t, searchingUpstream(t, &seen, true), ws, false)
	out := collect(t, gw, searchRequest(`{"type":"web_search","external_web_access":true}`), nil)

	want := "MESSAGE_START THINKING_DELTA TEXT_DELTA NATIVE_ITEM:web_search_call TOOL_CALL_START:read_file TOOL_CALL_ARGS_DELTA USAGE MESSAGE_STOP"
	if got := kinds(out); got != want {
		t.Fatalf("chunks:\n got %s\nwant %s", got, want)
	}
	var call map[string]any
	_ = json.Unmarshal([]byte(out[3].GetNativeItemJson()), &call)
	if call["id"] != "ws_call_1" || call["status"] != "completed" || call["action"].(map[string]any)["query"] != "go 1.26 release" {
		t.Fatalf("web_search_call: %v", call)
	}
	if out[7].GetStopReason() != mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE {
		t.Fatalf("stop: %v", out[7].GetStopReason())
	}

	// Codex sends the history back: its web_search_call, its read_file call and that call's output.
	seen = nil
	next := searchRequest(`{"type":"web_search"}`,
		&mgv1.CanonicalMessage{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{{
			Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM, NativeItemType: "web_search_call", RawJson: out[3].GetNativeItemJson(),
		}}},
		&mgv1.CanonicalMessage{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: []*mgv1.CanonicalContentBlock{{
			Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: "call_2", ToolName: "read_file", ArgumentsJson: `{"path":"go.mod"}`,
		}}},
		&mgv1.CanonicalMessage{Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL, Blocks: []*mgv1.CanonicalContentBlock{{
			Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: "call_2", Text: "module x",
		}}},
	)
	out = collect(t, gw, next, nil)
	if !strings.Contains(kinds(out), "TEXT_DELTA") || len(seen) != 1 {
		t.Fatalf("second request: %s (%d upstream rounds)", kinds(out), len(seen))
	}
	msgs := seen[0].GetMessages()
	if msgs[1].GetBlocks()[0].GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE || msgs[1].GetBlocks()[0].GetToolName() != "web_search" ||
		msgs[1].GetBlocks()[0].GetToolCallId() != "ws_call_1" {
		t.Fatalf("history web_search_call as a function call: %+v", msgs[1])
	}
	if msgs[2].GetRole() != mgv1.CanonicalRole_CANONICAL_ROLE_TOOL || !strings.Contains(msgs[2].GetBlocks()[0].GetText(), "Green Tea GC") {
		t.Fatalf("history search result: %+v", msgs[2])
	}
}

// A failing search is told to the model as such (never made up); with the route's own native search on, the request
// goes upstream untouched.
func TestGatewaySearchFailureAndNativeRoutes(t *testing.T) {
	var seen []*mgv1.CanonicalGenerateRequest
	ws := &fakeWebSearch{fail: errors.New("还没选搜索渠道")}
	gw := searchGateway(t, searchingUpstream(t, &seen, false), ws, false)
	out := collect(t, gw, searchRequest(`{"type":"web_search_20250305","name":"web_search"}`), nil)
	var result map[string]any
	for _, c := range out {
		if c.GetNativeItemType() == "web_search_tool_result" {
			_ = json.Unmarshal([]byte(c.GetNativeItemJson()), &result)
		}
	}
	if result["content"].(map[string]any)["error_code"] != "unavailable" {
		t.Fatalf("error result: %v", result)
	}
	last := seen[len(seen)-1].GetMessages()
	if r := last[len(last)-1].GetBlocks()[0]; !r.GetIsError() || !strings.Contains(r.GetText(), "还没选搜索渠道") {
		t.Fatalf("the model was not told: %+v", r)
	}

	seen = nil
	native := searchGateway(t, searchingUpstream(t, &seen, false), &fakeWebSearch{}, true)
	_ = collect(t, native, searchRequest(`{"type":"web_search_20250305","name":"web_search"}`), nil)
	if len(seen) != 1 || seen[0].GetTools()[0].GetKind() != mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
		t.Fatalf("native route: %d rounds, tools %+v", len(seen), seen[0].GetTools())
	}
}

// Antigravity's search_web request (its adapter names the prompt in a header) is answered with the plugin's results,
// without a model call; any other request with that header goes upstream.
func TestGatewayAnswersAntigravitySearchRequests(t *testing.T) {
	var seen []*mgv1.CanonicalGenerateRequest
	ws := &fakeWebSearch{}
	gw := searchGateway(t, searchingUpstream(t, &seen, false), ws, false)
	hdr := map[string]string{searchRequestPrefixHeader: "You are a search engine bot."}
	req := &mgv1.CanonicalGenerateRequest{
		Model:  "m",
		System: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "You are a search engine bot. You will be given a query from a user."}},
		Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{
			{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "golang 1.26 release notes"},
		}}},
	}
	out := collect(t, gw, req, hdr)
	if kinds(out) != "MESSAGE_START TEXT_DELTA USAGE MESSAGE_STOP" || !strings.Contains(out[1].GetTextDelta(), "https://go.dev/doc/go1.26") || len(seen) != 0 {
		t.Fatalf("search request: %s %q (%d upstream calls)", kinds(out), out[1].GetTextDelta(), len(seen))
	}
	if len(ws.queries) != 1 || ws.queries[0] != "golang 1.26 release notes" {
		t.Fatalf("query: %v", ws.queries)
	}

	req.System[0].Text = "You are a helpful assistant."
	_ = collect(t, gw, req, hdr)
	if len(seen) != 1 {
		t.Fatal("an ordinary request was not sent upstream")
	}
}
