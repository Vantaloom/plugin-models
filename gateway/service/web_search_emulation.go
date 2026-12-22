package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	websearchv1 "vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1"
)

// The gateway runs an agent's own web search tool when the upstream cannot (H11,
// docs/research/v3-roadmap-2026-12/H-batch-2026-12-11-should.md, user decision: the agent keeps its search tool, the
// results come from the web search plugin):
//
//   - Claude Code's WebSearch sends a request carrying Anthropic's server tool web_search_<date>; Codex's web_search
//     is a Responses hosted tool. Unless every enabled target of the route runs web search itself (the channel
//     model's native web search switch), the model gets a plain function tool in its place. When the model calls it,
//     the gateway searches through the web search plugin (the one channel the user chose) within the same response,
//     writes the search back the way the agent's protocol has it (Anthropic server_tool_use + web_search_tool_result;
//     Responses web_search_call), hands the results to the model and lets it go on — streamed as it happens.
//   - Searches already in the history go to the upstream as that function call and its result
//     (web_search_history.go). Antigravity's search_web is answered in search_request_answer.go.
//
// No search plugin, no channel chosen, a failing channel: the model is told the search failed, with the reason; it is
// never handed made-up results, and never another channel's.

type webSearchShape int

const (
	shapeAnthropic webSearchShape = iota + 1 // server_tool_use + web_search_tool_result content blocks
	shapeResponses                           // web_search_call output items
)

// defaultSearchUses bounds the searches of one response (Anthropic's max_uses when the tool gives none; Claude Code
// sends 8).
const defaultSearchUses = 8

var anthropicWebSearchType = regexp.MustCompile(`^web_search_\d{8}$`)

// webSearchEmulation is the request's server-side web search tool, as the gateway runs it.
type webSearchEmulation struct {
	shape   webSearchShape
	name    string // the function tool the model is given
	maxUses int
	allowed []string
	blocked []string
}

// webSearchToEmulate finds the request's server-side web search tool.
func webSearchToEmulate(canon *mgv1.CanonicalGenerateRequest) (webSearchEmulation, bool) {
	for _, t := range canon.GetTools() {
		if t.GetKind() != mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
			continue
		}
		var raw struct {
			Type           string   `json:"type"`
			MaxUses        int      `json:"max_uses"`
			AllowedDomains []string `json:"allowed_domains"`
			BlockedDomains []string `json:"blocked_domains"`
			Filters        *struct {
				AllowedDomains []string `json:"allowed_domains"`
			} `json:"filters"`
		}
		_ = json.Unmarshal([]byte(t.GetRawToolJson()), &raw)
		em := webSearchEmulation{shape: shapeResponses, maxUses: defaultSearchUses, allowed: raw.AllowedDomains, blocked: raw.BlockedDomains}
		if anthropicWebSearchType.MatchString(raw.Type) {
			em.shape = shapeAnthropic
		}
		if raw.MaxUses > 0 {
			em.maxUses = raw.MaxUses
		}
		if raw.Filters != nil && len(raw.Filters.AllowedDomains) > 0 {
			em.allowed = raw.Filters.AllowedDomains
		}
		return em, true
	}
	return webSearchEmulation{}, false
}

// routeSearchesNatively: every enabled target of the route runs web search itself (the channel model's native web
// search switch), so the request goes upstream as it is.
func (h *Handler) routeSearchesNatively(explicitRoute, model string) bool {
	st, _ := h.store.Get()
	route, ok := h.matchRoute(st.Routes, strings.TrimSpace(explicitRoute), model)
	if !ok {
		return false
	}
	enabled := false
	for _, t := range route.Targets {
		if !t.Enabled {
			continue
		}
		if !t.EnableNativeWebSearch {
			return false
		}
		enabled = true
	}
	return enabled
}

// runAgentRequest is how an agent's request on /v3/llm-proxy runs: an Antigravity search request is answered with
// search results, a request whose server-side web search the upstream cannot run gets it emulated, everything else
// goes upstream as it is.
func (h *Handler) runAgentRequest(
	ctx context.Context,
	explicitRoute string,
	canon *mgv1.CanonicalGenerateRequest,
	headers map[string]string,
	emit func(*mgv1.CanonicalStreamChunk, generateExecutionMeta) error,
) (generateExecutionMeta, error) {
	if query, ok := searchRequestQuery(canon, headers); ok {
		return h.answerSearchRequest(ctx, canon, query, emit)
	}
	if em, ok := webSearchToEmulate(canon); ok && !h.routeSearchesNatively(explicitRoute, canon.GetModel()) {
		return h.executeWithWebSearch(ctx, explicitRoute, canon, em, emit)
	}
	return h.executeRoutedStream(ctx, explicitRoute, 0, canon, emit)
}

// searchFunctionSchema is the function tool that stands in for the server-side search.
const searchFunctionSchema = `{"type":"object","properties":{"query":{"type":"string","description":"The search query"}},"required":["query"]}`

const searchFunctionDescription = "Search the web for up-to-date information. Returns the results (title, address, snippet); " +
	"use it for anything current or beyond your knowledge, then answer from the results and cite their addresses."

// executeWithWebSearch runs the request with the server-side web search emulated (see the top of this file).
func (h *Handler) executeWithWebSearch(
	ctx context.Context,
	explicitRoute string,
	canon *mgv1.CanonicalGenerateRequest,
	em webSearchEmulation,
	emit func(*mgv1.CanonicalStreamChunk, generateExecutionMeta) error,
) (generateExecutionMeta, error) {
	req := proto.Clone(canon).(*mgv1.CanonicalGenerateRequest)
	em.name = freeToolName(req, "web_search")
	for i, t := range req.GetTools() {
		if t.GetKind() == mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
			req.Tools[i] = &mgv1.CanonicalToolDefinition{
				Kind:            mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION,
				Name:            em.name,
				Description:     searchFunctionDescription,
				InputSchemaJson: searchFunctionSchema,
			}
		}
	}
	req.Messages = h.searchesAsFunctionCalls(req.GetMessages(), em.name)

	var (
		meta     generateExecutionMeta
		usage    = &mgv1.CanonicalUsage{}
		started  bool
		searches int
	)
	for round := 0; ; round++ {
		if round > em.maxUses+2 {
			return meta, connect.NewError(connect.CodeAborted, fmt.Errorf("the model kept calling web search past the limit of %d searches", em.maxUses))
		}
		acc := newRoundAccumulator()
		var roundUsage *mgv1.CanonicalUsage // usage chunks are running totals of the round: the last one counts
		var stop *mgv1.CanonicalStreamChunk
		var heldTools []*mgv1.CanonicalStreamChunk
		m, err := h.executeRoutedStream(ctx, explicitRoute, 0, req, func(ch *mgv1.CanonicalStreamChunk, m generateExecutionMeta) error {
			acc.add(ch)
			switch ch.GetKind() {
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
				if started {
					return nil
				}
				started = true
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
				roundUsage = ch.GetUsage()
				return nil
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
				stop = ch
				return nil
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
				// Held to the end of the round: a search call is not the agent's, and the searches go out before the
				// agent's own calls (the history then reads search, result, the agent's calls).
				heldTools = append(heldTools, ch)
				return nil
			}
			return emit(ch, m)
		})
		if err != nil {
			return m, err
		}
		meta = m
		addUsage(usage, roundUsage)
		calls := acc.callsNamed(em.name)
		finish := func(reason mgv1.CanonicalStopReason) (generateExecutionMeta, error) {
			for _, ch := range heldTools {
				if acc.isCallNamed(ch, em.name) {
					continue
				}
				if err := emit(ch, meta); err != nil {
					return meta, err
				}
			}
			usage.WebSearchRequests += uint64(searches)
			if err := emit(&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: usage}, meta); err != nil {
				return meta, err
			}
			if stop == nil {
				stop = &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP}
			}
			if reason != mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_UNSPECIFIED {
				stop.StopReason = reason
			}
			return meta, emit(stop, meta)
		}
		if len(calls) == 0 {
			return finish(mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_UNSPECIFIED)
		}

		results := make([]*mgv1.CanonicalMessage, 0, len(calls))
		for _, c := range calls {
			var res *websearchv1.SearchResponse
			var sErr error
			switch {
			case c.query == "":
				sErr = errors.New("the search query is empty")
			case searches >= em.maxUses:
				sErr = fmt.Errorf("the search limit of this response (%d) is reached; answer with what you have", em.maxUses)
			default:
				searches++
				res, sErr = h.search(ctx, c.query)
				if sErr == nil {
					res = em.filterDomains(res)
				}
			}
			for _, item := range em.nativeItems(c, res, sErr) {
				if err := emit(item, meta); err != nil {
					return meta, err
				}
			}
			text := searchResultText(c.query, res, sErr)
			if em.shape == shapeResponses {
				h.searchResults.put(responsesSearchItemID(c.id), text)
			}
			results = append(results, &mgv1.CanonicalMessage{
				Role: mgv1.CanonicalRole_CANONICAL_ROLE_TOOL,
				Blocks: []*mgv1.CanonicalContentBlock{{
					Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: c.id, Text: text, IsError: sErr != nil,
				}},
			})
		}
		if acc.hasCallsOtherThan(em.name) {
			// The model also called the agent's own tools: those go back to the agent now; its next request carries the
			// searches in the history.
			return finish(mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE)
		}
		req.Messages = append(req.Messages, acc.assistantMessage())
		req.Messages = append(req.Messages, results...)
	}
}

// search runs one search through the web search plugin.
func (h *Handler) search(ctx context.Context, query string) (*websearchv1.SearchResponse, error) {
	if h.webSearch == nil {
		return nil, errors.New("the web search plugin (联网搜索) is off: turn it on to let agents search the web")
	}
	res, err := h.webSearch.Search(ctx, connect.NewRequest(&websearchv1.SearchRequest{Query: query}))
	if err != nil {
		var ce *connect.Error
		if errors.As(err, &ce) {
			return nil, errors.New(ce.Message())
		}
		return nil, err
	}
	return res.Msg, nil
}

// searchResultText is what the model reads for one search.
func searchResultText(query string, res *websearchv1.SearchResponse, err error) string {
	if err != nil {
		return fmt.Sprintf("Web search for %q failed: %s", query, err.Error())
	}
	if strings.TrimSpace(res.GetText()) != "" {
		return res.GetText()
	}
	return fmt.Sprintf("Web search for %q found no results.", query)
}

// filterDomains applies the tool's allowed / blocked domains to the results.
func (em webSearchEmulation) filterDomains(res *websearchv1.SearchResponse) *websearchv1.SearchResponse {
	if res == nil || (len(em.allowed) == 0 && len(em.blocked) == 0) {
		return res
	}
	out := proto.Clone(res).(*websearchv1.SearchResponse)
	out.Results = nil
	var b strings.Builder
	for _, r := range res.GetResults() {
		host := ""
		if u, err := url.Parse(r.GetUrl()); err == nil {
			host = strings.ToLower(u.Hostname())
		}
		if (len(em.allowed) > 0 && !hostIn(host, em.allowed)) || hostIn(host, em.blocked) {
			continue
		}
		out.Results = append(out.Results, r)
		fmt.Fprintf(&b, "\n%d. %s\n   %s\n", len(out.Results), r.GetTitle(), r.GetUrl())
		if s := strings.TrimSpace(r.GetSnippet()); s != "" {
			b.WriteString("   " + strings.ReplaceAll(s, "\n", " ") + "\n")
		}
	}
	if len(out.Results) == 0 {
		out.Text = ""
	} else {
		out.Text = "Search results (via " + res.GetLabel() + "):\n" + b.String()
	}
	return out
}

func hostIn(host string, domains []string) bool {
	for _, d := range domains {
		d = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(d), "*."))
		if d != "" && (host == d || strings.HasSuffix(host, "."+d)) {
			return true
		}
	}
	return false
}

// nativeItems is one search written the way the agent's protocol has it.
func (em webSearchEmulation) nativeItems(c searchCall, res *websearchv1.SearchResponse, err error) []*mgv1.CanonicalStreamChunk {
	item := func(typ string, v map[string]any) *mgv1.CanonicalStreamChunk {
		raw, _ := json.Marshal(v)
		id, _ := v["id"].(string)
		return &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM, NativeItemType: typ, NativeItemJson: string(raw), ItemId: id}
	}
	if em.shape == shapeAnthropic {
		id := anthropicSearchToolUseID(c.id)
		var content any
		if err != nil {
			code := "unavailable"
			if strings.Contains(err.Error(), "limit") {
				code = "max_uses_exceeded"
			}
			content = map[string]any{"type": "web_search_tool_result_error", "error_code": code}
		} else {
			hits := make([]map[string]any, 0, len(res.GetResults()))
			for _, r := range res.GetResults() {
				hits = append(hits, map[string]any{
					"type": "web_search_result", "url": r.GetUrl(), "title": r.GetTitle(),
					"encrypted_content": encodeSnippet(r.GetSnippet()), "page_age": nil,
				})
			}
			content = hits
		}
		return []*mgv1.CanonicalStreamChunk{
			item("server_tool_use", map[string]any{"type": "server_tool_use", "id": id, "name": "web_search", "input": map[string]any{"query": c.query}}),
			item("web_search_tool_result", map[string]any{"type": "web_search_tool_result", "tool_use_id": id, "content": content}),
		}
	}
	status := "completed"
	if err != nil {
		status = "failed"
	}
	sources := make([]map[string]any, 0, len(res.GetResults()))
	for _, r := range res.GetResults() {
		sources = append(sources, map[string]any{"type": "url", "url": r.GetUrl()})
	}
	return []*mgv1.CanonicalStreamChunk{item("web_search_call", map[string]any{
		"type": "web_search_call", "id": responsesSearchItemID(c.id), "status": status,
		"action": map[string]any{"type": "search", "query": c.query, "sources": sources},
	})}
}

func anthropicSearchToolUseID(callID string) string { return "srvtoolu_" + idSafe(callID) }

func responsesSearchItemID(callID string) string { return "ws_" + idSafe(callID) }

func idSafe(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
			return r
		}
		return '_'
	}, s)
}

// encodeSnippet carries a result's snippet in Anthropic's opaque encrypted_content, so a search that comes back in the
// history (web_search_history.go) still has it.
const snippetPrefix = "vtl1:"

func encodeSnippet(s string) string {
	if strings.TrimSpace(s) == "" {
		return ""
	}
	return snippetPrefix + base64.RawURLEncoding.EncodeToString([]byte(s))
}

func decodeSnippet(s string) string {
	if !strings.HasPrefix(s, snippetPrefix) {
		return ""
	}
	b, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(s, snippetPrefix))
	if err != nil {
		return ""
	}
	return string(b)
}

// freeToolName is name, or name with a suffix when the request already has a tool called that.
func freeToolName(req *mgv1.CanonicalGenerateRequest, name string) string {
	taken := map[string]bool{}
	for _, t := range req.GetTools() {
		if t.GetKind() != mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_WEB_SEARCH {
			taken[t.GetName()] = true
		}
	}
	for i := 0; ; i++ {
		n := name
		if i > 0 {
			n = fmt.Sprintf("%s_%d", name, i+1)
		}
		if !taken[n] {
			return n
		}
	}
}

// addUsage folds one round's usage into the response's: the input side is the last round's (that is what the context
// holds now — measured, not added up), the output side is what all rounds generated.
func addUsage(sum, u *mgv1.CanonicalUsage) {
	if u == nil {
		return
	}
	sum.InputTokens = u.GetInputTokens()
	sum.CacheReadTokens = u.GetCacheReadTokens()
	sum.CacheWriteTokens = u.GetCacheWriteTokens()
	sum.CacheWrite_5MTokens = u.GetCacheWrite_5MTokens()
	sum.CacheWrite_1HTokens = u.GetCacheWrite_1HTokens()
	sum.AudioInputTokens = u.GetAudioInputTokens()
	sum.PromptTokens = u.GetPromptTokens()
	sum.OutputTokens += u.GetOutputTokens()
	sum.ReasoningTokens += u.GetReasoningTokens()
	sum.AudioOutputTokens += u.GetAudioOutputTokens()
	sum.WebSearchRequests += u.GetWebSearchRequests()
	sum.WebFetchRequests += u.GetWebFetchRequests()
}
