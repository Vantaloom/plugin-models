package service

import (
	"encoding/json"
	"strings"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// Responses `namespace` tools (Codex `multi_agent_v1` holds spawn_agent / send_input / wait_agent / close_agent /
// resume_agent). Only the Responses API has namespaces: the inbound side keeps the namespace as one NAMESPACE-kind
// tool (raw, sent as is to a Responses upstream) and lists each function inside it as a FUNCTION-kind tool carrying
// the namespace (sent to every other dialect). A call comes back with the namespace again: from a Responses upstream
// as it was, otherwise filled in by the gateway from these definitions (CanonicalStreamChunk.tool_namespace).

func decodeResponsesNamespaceTool(namespace, description string, raw json.RawMessage) []*mgv1.CanonicalToolDefinition {
	out := []*mgv1.CanonicalToolDefinition{{
		Kind:        mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_NAMESPACE,
		Name:        namespace,
		Description: description,
		RawToolJson: string(raw),
	}}
	var ns struct {
		Tools []json.RawMessage `json:"tools"`
	}
	if json.Unmarshal(raw, &ns) != nil {
		return out
	}
	for _, rawFn := range ns.Tools {
		var fn struct {
			Type        string          `json:"type"`
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
			Strict      *bool           `json:"strict"`
			Format      json.RawMessage `json:"format"`
		}
		if json.Unmarshal(rawFn, &fn) != nil || strings.TrimSpace(fn.Name) == "" {
			continue
		}
		if fn.Type == "custom" {
			// A freeform member (newer Codex: the shell's `exec`): wrapped for upstreams without custom tools.
			out = append(out, &mgv1.CanonicalToolDefinition{
				Kind:             mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_CUSTOM,
				Name:             fn.Name,
				Description:      fn.Description,
				CustomFormatJson: string(fn.Format),
				RawToolJson:      string(rawFn),
				Namespace:        namespace,
			})
			continue
		}
		if fn.Type != "function" {
			continue
		}
		td := &mgv1.CanonicalToolDefinition{
			Kind:            mgv1.CanonicalToolKind_CANONICAL_TOOL_KIND_FUNCTION,
			Name:            fn.Name,
			Description:     fn.Description,
			InputSchemaJson: string(fn.Parameters),
			RawToolJson:     string(rawFn),
			Namespace:       namespace,
		}
		if fn.Strict != nil {
			td.Strict = *fn.Strict
			td.StrictMode = fn.Strict
		}
		out = append(out, td)
	}
	return out
}
