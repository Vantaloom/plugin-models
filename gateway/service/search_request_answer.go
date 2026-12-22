package service

import (
	"context"
	"fmt"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// Antigravity's search_web, outside its own subscription, asks the gateway's model to be a search engine: a request
// with no tools whose system prompt starts with a fixed sentence and whose user message is the query (captured from
// agy 1.5 on 2026-12-11). A model with no search of its own makes the results up. The Antigravity adapter names that
// sentence in the X-Vantaloom-Search-Request-Prefix header of its gateway requests; such a request is answered with
// the web search plugin's results (H11) — no model call. A failed search is an error the agent sees.

const searchRequestPrefixHeader = "x-vantaloom-search-request-prefix"

// searchRequestQuery is the query of a search request (see above).
func searchRequestQuery(canon *mgv1.CanonicalGenerateRequest, headers map[string]string) (string, bool) {
	prefix := strings.TrimSpace(headers[searchRequestPrefixHeader])
	if prefix == "" || len(canon.GetTools()) > 0 {
		return "", false
	}
	var sys strings.Builder
	for _, b := range canon.GetSystem() {
		sys.WriteString(b.GetText())
	}
	if !strings.HasPrefix(strings.TrimSpace(sys.String()), prefix) {
		return "", false
	}
	msgs := canon.GetMessages()
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].GetRole() != mgv1.CanonicalRole_CANONICAL_ROLE_USER {
			continue
		}
		var q strings.Builder
		for _, b := range msgs[i].GetBlocks() {
			if b.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT {
				q.WriteString(b.GetText())
			}
		}
		query := strings.TrimSpace(q.String())
		return query, query != ""
	}
	return "", false
}

// answerSearchRequest answers a search request with the web search plugin's results.
func (h *Handler) answerSearchRequest(
	ctx context.Context,
	canon *mgv1.CanonicalGenerateRequest,
	query string,
	emit func(*mgv1.CanonicalStreamChunk, generateExecutionMeta) error,
) (generateExecutionMeta, error) {
	meta := generateExecutionMeta{routeID: "web-search", targetID: "web-search", dialectID: "web-search"}
	res, err := h.search(ctx, query)
	if err != nil {
		return meta, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("web search failed: %w", err))
	}
	for _, ch := range []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "msg_vtl_web_search", Model: canon.GetModel()},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: searchResultText(query, res, nil)},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: &mgv1.CanonicalUsage{WebSearchRequests: 1}},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN},
	} {
		if err := emit(ch, meta); err != nil {
			return meta, err
		}
	}
	return meta, nil
}
