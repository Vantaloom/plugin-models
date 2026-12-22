package service

import (
	"encoding/json"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// roundAccumulator rebuilds what the upstream answered in one round (text, reasoning, tool calls) as the assistant
// message the next round's history needs — the gateway's own tool loop (web_search_emulation.go) continues a response
// the agent never sees split.
type roundAccumulator struct {
	blocks   []*mgv1.CanonicalContentBlock
	text     *mgv1.CanonicalContentBlock // the text block being written
	thinking *mgv1.CanonicalContentBlock // the reasoning block being written
	tools    map[string]*mgv1.CanonicalContentBlock
	lastTool *mgv1.CanonicalContentBlock
	phase    string
}

func newRoundAccumulator() *roundAccumulator {
	return &roundAccumulator{tools: map[string]*mgv1.CanonicalContentBlock{}}
}

func (a *roundAccumulator) add(ch *mgv1.CanonicalStreamChunk) {
	if p := ch.GetPhase(); p != "" {
		a.phase = p
	}
	switch ch.GetKind() {
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
		if a.text == nil {
			a.text = &mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT}
			a.blocks = append(a.blocks, a.text)
			a.thinking = nil
		}
		a.text.Text += ch.GetTextDelta()
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
		if a.thinking == nil {
			a.thinking = &mgv1.CanonicalContentBlock{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING}
			a.blocks = append(a.blocks, a.thinking)
			a.text = nil
		}
		a.thinking.Thinking += ch.GetThinkingDelta()
		a.thinking.Signature += ch.GetSignatureDelta()
		if id := ch.GetItemId(); id != "" {
			a.thinking.ItemId = id
		}
		if s := ch.GetSummaryTextDelta(); s != "" {
			if len(a.thinking.SummaryTexts) == 0 {
				a.thinking.SummaryTexts = []string{""}
			}
			a.thinking.SummaryTexts[len(a.thinking.SummaryTexts)-1] += s
		}
		if d := ch.GetRedactedData(); d != "" {
			a.thinking.RedactedData = d
		}
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
		a.blocks = append(a.blocks, &mgv1.CanonicalContentBlock{
			Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING, RedactedData: ch.GetRedactedData(), ItemId: ch.GetItemId(),
		})
		a.text, a.thinking = nil, nil
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
		b := &mgv1.CanonicalContentBlock{
			Kind:             mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE,
			ToolCallId:       ch.GetToolCallId(),
			ToolName:         ch.GetToolName(),
			ArgumentsJson:    ch.GetArgumentsJsonDelta(),
			IsCustomFreeform: ch.GetIsCustomFreeform(),
			ThoughtSignature: ch.GetThoughtSignature(),
			ExtraContentJson: ch.GetExtraContentJson(),
			ToolNamespace:    ch.GetToolNamespace(),
			ItemId:           ch.GetItemId(),
		}
		a.blocks = append(a.blocks, b)
		a.tools[b.GetToolCallId()] = b
		a.lastTool = b
		a.text, a.thinking = nil, nil
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
		b := a.tools[ch.GetToolCallId()]
		if b == nil {
			b = a.lastTool
		}
		if b != nil {
			b.ArgumentsJson += ch.GetArgumentsJsonDelta()
		}
	}
}

// assistantMessage is the round as an assistant message.
func (a *roundAccumulator) assistantMessage() *mgv1.CanonicalMessage {
	return &mgv1.CanonicalMessage{Role: mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT, Blocks: a.blocks, Phase: a.phase}
}

// searchCall is one call of the stand-in search function.
type searchCall struct {
	id    string
	query string
}

// callsNamed lists the round's calls of one function, with their query argument.
func (a *roundAccumulator) callsNamed(name string) []searchCall {
	var out []searchCall
	for _, b := range a.blocks {
		if b.GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE || b.GetToolName() != name {
			continue
		}
		var args struct {
			Query string `json:"query"`
		}
		_ = json.Unmarshal([]byte(b.GetArgumentsJson()), &args)
		out = append(out, searchCall{id: b.GetToolCallId(), query: strings.TrimSpace(args.Query)})
	}
	return out
}

// hasCallsOtherThan: the round also called some other tool (the agent's own).
func (a *roundAccumulator) hasCallsOtherThan(name string) bool {
	for _, b := range a.blocks {
		if b.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE && b.GetToolName() != name {
			return true
		}
	}
	return false
}

// isCallNamed: a tool call chunk belongs to a call of that function.
func (a *roundAccumulator) isCallNamed(ch *mgv1.CanonicalStreamChunk, name string) bool {
	if ch.GetToolName() != "" {
		return ch.GetToolName() == name
	}
	b := a.tools[ch.GetToolCallId()]
	return b != nil && b.GetToolName() == name
}
