package service

import (
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// withToolRestore gives a tool call from an upstream without Responses namespaces / freeform tools its real identity
// back (llmwire.ToolRestoreMap):
//   - a namespace member came back as `ns__name` (or, from the XML tool downgrade, by its bare name when unambiguous):
//     the chunk gets the original name and CanonicalStreamChunk.tool_namespace, so a Responses client (Codex
//     multi_agent_v1's spawn_agent…) routes it by namespace + name;
//   - a freeform (`custom`, e.g. apply_patch) tool came back as a call to its `{"input": string}` wrapper function: the
//     call is marked custom and its arguments are held until the call is complete, then given as the raw input in one
//     piece (the Responses client gets a custom_tool_call with `input`).
//
// Calls that already carry a namespace or arrive as custom (a Responses upstream) and plain functions are left be.
func withToolRestore(canon *mgv1.CanonicalGenerateRequest, emit func(*mgv1.CanonicalStreamChunk, generateExecutionMeta) error) func(*mgv1.CanonicalStreamChunk, generateExecutionMeta) error {
	restore := llmwire.ToolRestoreMap(canon.GetTools())
	if len(restore) == 0 {
		return emit
	}
	type heldCustom struct {
		start *mgv1.CanonicalStreamChunk
		args  []byte
	}
	var held []*heldCustom
	heldByID := map[string]*heldCustom{}
	heldByIndex := map[uint32]*heldCustom{}

	flushHeld := func(meta generateExecutionMeta) error {
		for _, h := range held {
			input, err := llmwire.UnwrapCustomToolInput(string(h.args))
			if err != nil {
				// Not the wrapper shape: hand the model's text over as it is, so the client shows what came back.
				input = string(h.args)
			}
			if input == "" {
				continue
			}
			if err := emit(&mgv1.CanonicalStreamChunk{
				Kind:               mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
				BlockIndex:         h.start.GetBlockIndex(),
				ToolCallId:         h.start.GetToolCallId(),
				ItemId:             h.start.GetItemId(),
				ArgumentsJsonDelta: input,
				IsCustomFreeform:   true,
			}, meta); err != nil {
				return err
			}
		}
		held = nil
		clear(heldByID)
		clear(heldByIndex)
		return nil
	}

	return func(ch *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error {
		if ch == nil {
			return emit(ch, meta)
		}
		switch ch.GetKind() {
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
			if wt, ok := restore[ch.GetToolName()]; ok && ch.GetToolNamespace() == "" && !ch.GetIsCustomFreeform() {
				ch.ToolName = wt.Name
				ch.ToolNamespace = wt.Namespace
				if wt.Custom {
					ch.IsCustomFreeform = true
					h := &heldCustom{start: ch}
					if d := ch.GetArgumentsJsonDelta(); d != "" {
						h.args = append(h.args, d...)
						ch.ArgumentsJsonDelta = ""
					}
					held = append(held, h)
					if ch.GetToolCallId() != "" {
						heldByID[ch.GetToolCallId()] = h
					}
					heldByIndex[ch.GetBlockIndex()] = h
				}
			}
			return emit(ch, meta)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
			h := heldByID[ch.GetToolCallId()]
			if h == nil && ch.GetToolCallId() == "" {
				h = heldByIndex[ch.GetBlockIndex()]
			}
			if h != nil {
				h.args = append(h.args, ch.GetArgumentsJsonDelta()...)
				return nil
			}
			return emit(ch, meta)
		case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA:
			return emit(ch, meta)
		default:
			if len(held) > 0 {
				if err := flushHeld(meta); err != nil {
					return err
				}
			}
			return emit(ch, meta)
		}
	}
}
