package service

import (
	"strings"
	"testing"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// An upstream without namespaces calls spawn_agent as `multi_agent_v1__spawn_agent`; the gateway gives the call its
// namespace and name back (Codex routes it by namespace + name). Calls already carrying one and plain tools are left be.
func TestToolCallsGetTheirNamespaceBack(t *testing.T) {
	canon := &mgv1.CanonicalGenerateRequest{Tools: []*mgv1.CanonicalToolDefinition{
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION, Name: "exec_command"},
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_NAMESPACE, Name: "multi_agent_v1"},
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION, Name: "spawn_agent", Namespace: "multi_agent_v1"},
	}}
	var got []string
	emit := withToolRestore(canon, func(ch *mgv1.CanonicalStreamChunk, _ generateExecutionMeta) error {
		got = append(got, ch.GetToolName()+"@"+ch.GetToolNamespace())
		return nil
	})
	for _, ch := range []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolName: "multi_agent_v1__spawn_agent"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolName: "spawn_agent"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolName: "exec_command"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolName: "spawn_agent", ToolNamespace: "other"},
	} {
		_ = emit(ch, generateExecutionMeta{})
	}
	want := "spawn_agent@multi_agent_v1 spawn_agent@multi_agent_v1 exec_command@ spawn_agent@other"
	if strings.Join(got, " ") != want {
		t.Fatalf("got %q want %q", strings.Join(got, " "), want)
	}
}

// A top-level tool with the same bare name as a namespace member: the member is only reachable by its flattened name,
// so a bare call stays the top-level tool (before, it was given the member's namespace).
func TestBareNameCollisionStaysTopLevel(t *testing.T) {
	canon := &mgv1.CanonicalGenerateRequest{Tools: []*mgv1.CanonicalToolDefinition{
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION, Name: "spawn_agent"},
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION, Name: "spawn_agent", Namespace: "multi_agent_v1"},
	}}
	var got []string
	emit := withToolRestore(canon, func(ch *mgv1.CanonicalStreamChunk, _ generateExecutionMeta) error {
		got = append(got, ch.GetToolName()+"@"+ch.GetToolNamespace())
		return nil
	})
	_ = emit(&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolName: "spawn_agent"}, generateExecutionMeta{})
	_ = emit(&mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolName: "multi_agent_v1__spawn_agent"}, generateExecutionMeta{})
	if strings.Join(got, " ") != "spawn_agent@ spawn_agent@multi_agent_v1" {
		t.Fatalf("got %q", strings.Join(got, " "))
	}
}

// L76 §4 #13 / #17b (§6-6): a freeform tool (apply_patch, or Codex's namespaced `exec`) came back as a call to its
// `{"input"}` wrapper; the client gets a custom call whose input is the raw text, in one piece once the call is done.
func TestCustomToolCallsAreUnwrapped(t *testing.T) {
	canon := &mgv1.CanonicalGenerateRequest{Tools: []*mgv1.CanonicalToolDefinition{
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM, Name: "apply_patch"},
		{Kind: mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM, Name: "exec", Namespace: "shell"},
	}}
	var out []*mgv1.CanonicalStreamChunk
	emit := withToolRestore(canon, func(ch *mgv1.CanonicalStreamChunk, _ generateExecutionMeta) error {
		out = append(out, ch)
		return nil
	})
	for _, ch := range []*mgv1.CanonicalStreamChunk{
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 0, ToolCallId: "c1", ToolName: "apply_patch"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 0, ToolCallId: "c1", ArgumentsJsonDelta: `{"input":"*** Begin Patch\n`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 0, ToolCallId: "c1", ArgumentsJsonDelta: `*** End Patch"}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 1, ToolCallId: "c2", ToolName: "shell__exec"},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 1, ToolCallId: "c2", ArgumentsJsonDelta: `{"input":"ls -la"}`},
		{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP},
	} {
		_ = emit(ch, generateExecutionMeta{})
	}
	var desc []string
	for _, ch := range out {
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			desc = append(desc, "start:"+ch.GetToolNamespace()+"/"+ch.GetToolName()+customMark(ch))
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			desc = append(desc, "args:"+ch.GetToolCallId()+"="+ch.GetArgumentsJsonDelta()+customMark(ch))
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
			desc = append(desc, "stop")
		}
	}
	want := "start:/apply_patch(custom) | start:shell/exec(custom) | args:c1=*** Begin Patch\n*** End Patch(custom) | args:c2=ls -la(custom) | stop"
	if got := strings.Join(desc, " | "); got != want {
		t.Fatalf("got  %q\nwant %q", got, want)
	}
}

func customMark(ch *mgv1.CanonicalStreamChunk) string {
	if ch.GetIsCustomFreeform() {
		return "(custom)"
	}
	return ""
}
