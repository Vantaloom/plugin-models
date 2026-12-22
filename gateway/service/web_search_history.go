package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// Searches in the history go to the upstream as the stand-in search function's call and result: the upstream never
// ran them (the gateway did, web_search_emulation.go) and cannot read server-side search blocks.
//
//   - Anthropic: an assistant message's server_tool_use (web_search) and web_search_tool_result blocks; the results'
//     titles and addresses are in the block, their snippets in encrypted_content (encodeSnippet).
//   - Responses: web_search_call items, which carry the query and the addresses but not the results. The gateway keeps
//     the text it handed the model (searchResultCache, in memory); once it no longer has it (after a restart, or
//     evicted) the upstream is told the results are gone, with the addresses.

func (h *Handler) searchesAsFunctionCalls(msgs []*mgv1.CanonicalMessage, name string) []*mgv1.CanonicalMessage {
	out := make([]*mgv1.CanonicalMessage, 0, len(msgs))
	for _, m := range msgs {
		if !hasSearchItem(m) {
			out = append(out, m)
			continue
		}
		cur := &mgv1.CanonicalMessage{Role: m.GetRole(), Phase: m.GetPhase(), ExtraContentJson: m.GetExtraContentJson()}
		flush := func() {
			if len(cur.GetBlocks()) > 0 {
				out = append(out, cur)
			}
			cur = &mgv1.CanonicalMessage{Role: m.GetRole(), Phase: m.GetPhase()}
		}
		for _, b := range m.GetBlocks() {
			if b.GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM {
				cur.Blocks = append(cur.Blocks, b)
				continue
			}
			switch b.GetNativeItemType() {
			case "server_tool_use":
				var it struct {
					ID    string          `json:"id"`
					Name  string          `json:"name"`
					Input json.RawMessage `json:"input"`
				}
				if json.Unmarshal([]byte(b.GetRawJson()), &it) != nil || it.Name != "web_search" {
					cur.Blocks = append(cur.Blocks, b)
					continue
				}
				cur.Blocks = append(cur.Blocks, searchToolUse(it.ID, name, string(it.Input)))
			case "web_search_tool_result":
				var it struct {
					ToolUseID string          `json:"tool_use_id"`
					Content   json.RawMessage `json:"content"`
				}
				if json.Unmarshal([]byte(b.GetRawJson()), &it) != nil {
					cur.Blocks = append(cur.Blocks, b)
					continue
				}
				flush()
				out = append(out, searchToolResult(it.ToolUseID, anthropicSearchResultText(it.Content)))
			case "web_search_call":
				var it struct {
					ID     string `json:"id"`
					Action struct {
						Query   string `json:"query"`
						Sources []struct {
							URL string `json:"url"`
						} `json:"sources"`
					} `json:"action"`
				}
				if json.Unmarshal([]byte(b.GetRawJson()), &it) != nil || it.ID == "" {
					cur.Blocks = append(cur.Blocks, b)
					continue
				}
				args, _ := json.Marshal(map[string]string{"query": it.Action.Query})
				cur.Blocks = append(cur.Blocks, searchToolUse(it.ID, name, string(args)))
				flush()
				text, ok := h.searchResults.get(it.ID)
				if !ok {
					var urls []string
					for _, s := range it.Action.Sources {
						urls = append(urls, s.URL)
					}
					text = fmt.Sprintf("Web search for %q: its results are no longer available", it.Action.Query)
					if len(urls) > 0 {
						text += " (the addresses were: " + strings.Join(urls, ", ") + ")"
					}
					text += "."
				}
				out = append(out, searchToolResult(it.ID, text))
			default:
				cur.Blocks = append(cur.Blocks, b)
			}
		}
		flush()
	}
	return out
}

func hasSearchItem(m *mgv1.CanonicalMessage) bool {
	for _, b := range m.GetBlocks() {
		if b.GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM {
			continue
		}
		switch b.GetNativeItemType() {
		case "server_tool_use", "web_search_tool_result", "web_search_call":
			return true
		}
	}
	return false
}

func searchToolUse(id, name, argsJSON string) *mgv1.CanonicalContentBlock {
	if strings.TrimSpace(argsJSON) == "" {
		argsJSON = "{}"
	}
	return &mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE, ToolCallId: id, ToolName: name, ArgumentsJson: argsJSON}
}

func searchToolResult(id, text string) *mgv1.CanonicalMessage {
	return &mgv1.CanonicalMessage{
		Role:   mgv1.CanonicalRole_CANONICAL_ROLE_TOOL,
		Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_RESULT, ToolCallId: id, Text: text}},
	}
}

// anthropicSearchResultText renders a web_search_tool_result's content (results, or an error object) for the model.
func anthropicSearchResultText(content json.RawMessage) string {
	var hits []struct {
		Title            string `json:"title"`
		URL              string `json:"url"`
		EncryptedContent string `json:"encrypted_content"`
	}
	if json.Unmarshal(content, &hits) != nil {
		var e struct {
			ErrorCode string `json:"error_code"`
		}
		_ = json.Unmarshal(content, &e)
		return "Web search failed: " + e.ErrorCode
	}
	if len(hits) == 0 {
		return "Web search found no results."
	}
	var b strings.Builder
	b.WriteString("Search results:\n")
	for i, r := range hits {
		fmt.Fprintf(&b, "\n%d. %s\n   %s\n", i+1, r.Title, r.URL)
		if s := strings.TrimSpace(decodeSnippet(r.EncryptedContent)); s != "" {
			b.WriteString("   " + strings.ReplaceAll(s, "\n", " ") + "\n")
		}
	}
	return b.String()
}

// searchResultCache keeps what the gateway handed the model for each Responses web_search_call it wrote, so the call
// can go back upstream with its results when the agent sends its history again.
type searchResultCache struct {
	mu    sync.Mutex
	texts map[string]string
	order []string
}

const searchResultCacheSize = 512

func (c *searchResultCache) put(id, text string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.texts == nil {
		c.texts = map[string]string{}
	}
	if _, ok := c.texts[id]; !ok {
		c.order = append(c.order, id)
	}
	c.texts[id] = text
	for len(c.order) > searchResultCacheSize {
		delete(c.texts, c.order[0])
		c.order = c.order[1:]
	}
}

func (c *searchResultCache) get(id string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.texts[id]
	return t, ok
}
