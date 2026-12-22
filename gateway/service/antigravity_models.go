package service

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

const antigravityMaxEntries = 32

type activeChannelSnapshot struct {
	raw   persistedModelChannel
	proto *mgv1.ModelChannel
}

// serveAntigravityModelsHTTP serves `/v3/llm-proxy/v1/models?format=antigravity` for `agy` Enterprise Gateway
// `models.listSource`, returning `{"list": [...]}` capped at Antigravity's 32-entry placeholder ceiling.
//
// 1-SLOT-PER-MODEL DEDUPLICATION:
//   - Pass 1 counts each bare `modelId`'s occurrences across enabled channels.
//   - Pass 2 emits bare `mid` when unique across enabled channels (`count == 1`), and channel-qualified `ch::mid`
//     ONLY when `mid` appears in 2+ enabled channels (`count >= 2`) so every model consumes strictly 1 slot!
func (h *Handler) serveAntigravityModelsHTTP(w http.ResponseWriter, r *http.Request) {
	st, _ := h.store.Get()
	preferID := ""
	// only: the conversation's own models ("<channel>::<model>", comma-separated; E6 — available models are per
	// conversation). Present = list just those (empty = none); absent = an older conversation without a list.
	var only map[string]bool
	if r != nil {
		q := r.URL.Query()
		preferID = strings.TrimSpace(q.Get("prefer"))
		if q.Has("only") {
			only = map[string]bool{}
			for _, id := range strings.Split(q.Get("only"), ",") {
				if id = strings.TrimSpace(id); id != "" {
					only[id] = true
				}
			}
		}
	}

	var activeChannels []activeChannelSnapshot
	midChannelCount := make(map[string]int)

	// Pass 1: count distinct enabled-channel occurrences per bare `modelId`.
	for _, ch := range st.Channels {
		if !ch.Enabled || strings.TrimSpace(ch.RawBaseURL) == "" {
			continue
		}
		protoCh := h.channelToProto(ch)
		activeChannels = append(activeChannels, activeChannelSnapshot{
			raw:   ch,
			proto: protoCh,
		})
		seenInChannel := make(map[string]bool)
		for _, um := range protoCh.GetUsableModels() {
			mid := strings.TrimSpace(um.GetModelId())
			if mid == "" || seenInChannel[mid] {
				continue
			}
			seenInChannel[mid] = true
			midChannelCount[mid]++
		}
	}

	list := make([]map[string]any, 0, antigravityMaxEntries)
	seenEmit := make(map[string]bool)
	coveredBare := make(map[string]bool)

	// Pass 2: emit strictly 1 slot per model (bare `mid` if unique, `ch::mid` if present in 2+ enabled channels).
	for _, entry := range activeChannels {
		if len(list) >= antigravityMaxEntries {
			break
		}
		ch := entry.raw
		protoCh := entry.proto
		for _, um := range protoCh.GetUsableModels() {
			if len(list) >= antigravityMaxEntries {
				break
			}
			mid := strings.TrimSpace(um.GetModelId())
			if mid == "" {
				continue
			}
			ctxWin := um.GetContextWindow()
			if ctxWin == 0 {
				ctxWin = 200000
			}
			// `agy acp` enforces `config.MaxTokenLimit (88000) <= maxTokens - maxOutputTokens` when constructing
			// its planner executor. Clamp `ctxWin` / `maxOut` so `ctxWin - maxOut >= 96000` always holds.
			const agyMinPlannerInputHeadroom = 96000
			if ctxWin < agyMinPlannerInputHeadroom+8192 {
				ctxWin = 128000
			}
			maxOut := um.GetMaxOutputTokens()
			if maxOut == 0 {
				maxOut = 16384
			}
			if maxOut > ctxWin-agyMinPlannerInputHeadroom {
				maxOut = ctxWin - agyMinPlannerInputHeadroom
			}
			disp := firstNonEmptyStr(um.GetDisplayName(), mid)
			supportsThink := um.GetReasoningMode() != "" && um.GetReasoningMode() != "disabled"

			qualifiedID := ch.ChannelID + "::" + mid
			// Ids stay bare only when unique across all enabled channels (counted above), so the gateway still routes
			// a bare id to this one channel when the list is cut down to the conversation's.
			if only != nil && !only[qualifiedID] {
				continue
			}
			emitID := mid
			emitDisp := disp
			if midChannelCount[mid] >= 2 || (preferID != "" && preferID == qualifiedID) {
				emitID = qualifiedID
				if strings.TrimSpace(ch.Name) != "" {
					emitDisp = disp + " · " + strings.TrimSpace(ch.Name)
				}
			}
			if seenEmit[emitID] {
				continue
			}
			seenEmit[emitID] = true
			coveredBare[mid] = true

			list = append(list, map[string]any{
				"modelId":          emitID,
				"displayName":      emitDisp,
				"maxTokens":        ctxWin,
				"maxOutputTokens":  maxOut,
				"supportsImages":   um.GetSupportsVision(),
				"supportsThinking": supportsThink,
			})
		}
	}

	// Pass 3: include manual non-channel routes (skipping synthesized `ch:` routes and already-covered models) —
	// not for a conversation with its own list (it holds channel models only).
	for _, rt := range st.Routes {
		if only != nil {
			break
		}
		if len(list) >= antigravityMaxEntries {
			break
		}
		if strings.HasPrefix(rt.RouteID, channelRoutePfx) {
			continue
		}
		if !rt.Enabled || rt.ModelPattern == "" || strings.Contains(rt.ModelPattern, "*") || strings.Contains(rt.ModelPattern, "::") {
			continue
		}
		if seenEmit[rt.ModelPattern] || coveredBare[rt.ModelPattern] {
			continue
		}
		seenEmit[rt.ModelPattern] = true
		list = append(list, map[string]any{
			"modelId":          rt.ModelPattern,
			"displayName":      firstNonEmptyStr(rt.DisplayName, rt.ModelPattern),
			"maxTokens":        200000,
			"maxOutputTokens":  16384,
			"supportsImages":   true,
			"supportsThinking": true,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"list": list,
	})
}

func (h *Handler) serveModelsHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("format")), "antigravity") {
		h.serveAntigravityModelsHTTP(w, r)
		return
	}
	explicitRoute := strings.TrimSpace(r.Header.Get("X-Vantaloom-Route-Id"))
	upRes, _ := h.ListUpstreamModels(r.Context(), connect.NewRequest(&mgv1.ListUpstreamModelsRequest{
		RouteId: explicitRoute,
	}))

	seen := make(map[string]bool)
	var oaiData []map[string]any
	var sysOneModels []map[string]any

	st, _ := h.store.Get()
	for _, rt := range st.Routes {
		if !rt.Enabled || rt.ModelPattern == "" || strings.Contains(rt.ModelPattern, "*") {
			continue
		}
		if !seen[rt.ModelPattern] {
			seen[rt.ModelPattern] = true
			oaiData = append(oaiData, map[string]any{
				"id":       rt.ModelPattern,
				"object":   "model",
				"owned_by": "vantaloom-gateway",
			})
			sysOneModels = append(sysOneModels, map[string]any{
				"name":        rt.ModelPattern,
				"description": rt.DisplayName,
			})
		}
	}

	if upRes != nil && upRes.Msg != nil {
		for _, m := range upRes.Msg.GetModels() {
			if m.GetId() == "" || seen[m.GetId()] {
				continue
			}
			seen[m.GetId()] = true
			owned := firstNonEmptyStr(m.GetOwnedBy(), "upstream")
			oaiData = append(oaiData, map[string]any{
				"id":       m.GetId(),
				"object":   "model",
				"owned_by": owned,
			})
			sysOneModels = append(sysOneModels, map[string]any{
				"name":         m.GetId(),
				"description":  m.GetDescription(),
				"release_date": m.GetReleaseDate(),
			})
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   oaiData,
		"models": sysOneModels,
	})
}

// ListUpstreamModels queries `GET .../models` via the dialect plugin for the requested route/target.
func (h *Handler) ListUpstreamModels(
	ctx context.Context,
	req *connect.Request[mgv1.ListUpstreamModelsRequest],
) (*connect.Response[mgv1.ListUpstreamModelsResponse], error) {
	st, _ := h.store.Get()
	wantRoute := strings.TrimSpace(req.Msg.GetRouteId())
	wantTarget := strings.TrimSpace(req.Msg.GetTargetId())

	var out []*mgv1.UpstreamModelDescriptor
	seen := make(map[string]bool)
	discoveredAny := false
	resolvedDialect := ""

	for _, r := range st.Routes {
		if wantRoute != "" && r.RouteID != wantRoute {
			continue
		}
		for _, t := range r.Targets {
			if wantTarget != "" && t.TargetID != wantTarget {
				continue
			}
			if !t.Enabled && wantTarget == "" {
				continue
			}
			upTarget, err := h.buildDialectTarget(ctx, r.RouteID, t, "")
			if err != nil {
				if isOutboundProxyError(err) && (wantRoute != "" || wantTarget != "") {
					return nil, connect.NewError(connect.CodeFailedPrecondition, err)
				}
				continue
			}
			mRes, mErr := h.dialectClient(t.DialectID).ListDialectModels(
				ctx,
				connect.NewRequest(&mgv1.ListDialectModelsRequest{Target: upTarget}),
			)
			if mErr != nil || mRes.Msg == nil {
				continue
			}
			resolvedDialect = t.DialectID
			if mRes.Msg.GetDiscovered() {
				discoveredAny = true
			}
			for _, m := range mRes.Msg.GetModels() {
				if m.GetId() != "" && !seen[m.GetId()] {
					seen[m.GetId()] = true
					out = append(out, m)
				}
			}
			if wantTarget == "" && wantRoute != "" {
				break
			}
		}
	}

	return connect.NewResponse(&mgv1.ListUpstreamModelsResponse{
		Resource:          h.resMeta(),
		Models:            out,
		Discovered:        discoveredAny,
		ResolvedDialectId: resolvedDialect,
	}), nil
}
