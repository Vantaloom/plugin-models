package service

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

type targetHealthTracker struct {
	mu                  sync.Mutex
	inFlight            atomic.Int32
	ewmaTtftMs          float64
	consecutiveFailures uint32
	cooldownUntilUnixMs int64
	circuitOpen         bool
	totalRequests       uint64
	totalErrors         uint64
	totalFailovers      uint64
	// The last failure's summary (failureSummary). Kept after the target recovers, so it can be looked up afterwards.
	lastError string
}

func (th *targetHealthTracker) snapshot(targetID string, nowMs int64) *mgv1.TargetHealth {
	th.mu.Lock()
	defer th.mu.Unlock()
	cooling := th.cooldownUntilUnixMs > nowMs
	return &mgv1.TargetHealth{
		TargetId:            targetID,
		Healthy:             !cooling,
		CircuitOpen:         th.circuitOpen && cooling,
		EwmaTtftMs:          th.ewmaTtftMs,
		ConsecutiveFailures: th.consecutiveFailures,
		CooldownUntilUnixMs: th.cooldownUntilUnixMs,
		InFlight:            uint32(max(0, int(th.inFlight.Load()))),
		TotalRequests:       th.totalRequests,
		TotalErrors:         th.totalErrors,
		TotalFailovers:      th.totalFailovers,
		LastError:           th.lastError,
	}
}

func (th *targetHealthTracker) recordSuccess(ttftMs float64) {
	th.mu.Lock()
	if th.ewmaTtftMs <= 0 {
		th.ewmaTtftMs = ttftMs
	} else {
		th.ewmaTtftMs = 0.7*th.ewmaTtftMs + 0.3*ttftMs
	}
	th.consecutiveFailures = 0
	th.circuitOpen = false
	th.cooldownUntilUnixMs = 0
	th.mu.Unlock()
}

// noteFailure keeps a failure's summary without counting it against the target's health (the request was at fault,
// or the failure came after output was committed).
func (th *targetHealthTracker) noteFailure(summary string) {
	th.mu.Lock()
	th.lastError = summary
	th.mu.Unlock()
}

// recordFailure counts a failure. canOpenCircuit says whether the route has another usable target to send requests to:
// only then may this one go into cooldown / open its circuit. A target with no alternative keeps taking requests (they
// fail honestly with the upstream's error) instead of locking every agent out of the route.
func (th *targetHealthTracker) recordFailure(nowMs int64, retryAfterMs uint32, reason string, triggeredFailover, canOpenCircuit bool) {
	th.mu.Lock()
	th.totalErrors++
	if triggeredFailover {
		th.totalFailovers++
	}
	th.consecutiveFailures++
	th.lastError = reason
	if !canOpenCircuit {
		th.circuitOpen = false
		th.cooldownUntilUnixMs = 0
		th.mu.Unlock()
		return
	}

	cooldown := int64(retryAfterMs)
	if th.consecutiveFailures >= CircuitFailureThreshold {
		th.circuitOpen = true
		shift := min(int(th.consecutiveFailures-CircuitFailureThreshold), 5)
		backoff := int64(BaseCircuitCooldownMs) << shift
		if backoff > MaxCircuitCooldownMs {
			backoff = MaxCircuitCooldownMs
		}
		if backoff > cooldown {
			cooldown = backoff
		}
	} else if cooldown == 0 {
		// Brief soft quarantine on initial 429/5xx so immediate failover/next request prefers healthy sibling targets
		cooldown = 800
	}
	until := nowMs + cooldown
	if until > th.cooldownUntilUnixMs {
		th.cooldownUntilUnixMs = until
	}
	th.mu.Unlock()
}

func (h *Handler) trackerFor(routeID, targetID string) *targetHealthTracker {
	key := routeID + "::" + targetID
	h.healthMu.Lock()
	defer h.healthMu.Unlock()
	tr, ok := h.health[key]
	if !ok {
		tr = &targetHealthTracker{}
		h.health[key] = tr
	}
	return tr
}

// routeHasOtherUsableTarget: another enabled target on the route whose circuit is not open, so this one may cool down.
func (h *Handler) routeHasOtherUsableTarget(r persistedRoute, targetID string, nowMs int64) bool {
	for _, t := range r.Targets {
		if !t.Enabled || t.TargetID == targetID {
			continue
		}
		if !h.trackerFor(r.RouteID, t.TargetID).snapshot(t.TargetID, nowMs).GetCircuitOpen() {
			return true
		}
	}
	return false
}

func isChannelQualifiedModel(model string) bool {
	return strings.Contains(strings.TrimSpace(model), "::")
}

func routeHasEnabledTarget(r persistedRoute) bool {
	for _, t := range r.Targets {
		if t.Enabled {
			return true
		}
	}
	return false
}

func (h *Handler) routeHasHealthyCircuit(r persistedRoute, nowMs int64) bool {
	if !r.Enabled {
		return false
	}
	for _, t := range r.Targets {
		if !t.Enabled {
			continue
		}
		snap := h.trackerFor(r.RouteID, t.TargetID).snapshot(t.TargetID, nowMs)
		if snap.GetHealthy() && !snap.GetCircuitOpen() {
			return true
		}
	}
	return false
}

// matchRoute resolves a route for `requestedModel` under strict Fail-Fast isolation rules:
//   - If `explicitRouteID` is non-empty, ONLY that enabled route can match (never falls back to other routes).
//   - If `requestedModel` is channel-qualified (`ch_xxx::modelId`), ONLY an enabled route matching `ch_xxx::modelId`
//     verbatim with at least one enabled target can match; it NEVER strips `ch_xxx::` to fall back to another channel
//     and NEVER matches wildcard patterns.
//   - If `requestedModel` is `"default"`, enabled routes with a healthy, non-circuit-open target are preferred; when
//     none is healthy the first route with an enabled target still matches, so the request fails with the upstream's
//     own error instead of the whole alias locking out.
func (h *Handler) matchRoute(routes []persistedRoute, explicitRouteID, requestedModel string) (persistedRoute, bool) {
	explicitID := strings.TrimSpace(explicitRouteID)
	model := strings.TrimSpace(requestedModel)

	if explicitID != "" {
		for _, r := range routes {
			if r.Enabled && r.RouteID == explicitID {
				return r, true
			}
		}
		return persistedRoute{}, false
	}

	// 1. Strict channel-qualified isolation (`ch_xxx::modelId`): fail fast when channel is disabled or lacks modelId.
	if isChannelQualifiedModel(model) {
		if strings.HasPrefix(model, vmhChannelID+"::") || strings.HasPrefix(model, vmhJevChannelID+"::") {
			return h.matchDynamicVMHRoute(context.Background(), model)
		}
		for _, r := range routes {
			if r.Enabled && r.ModelPattern == model && routeHasEnabledTarget(r) {
				return r, true
			}
		}
		return persistedRoute{}, false
	}

	// 2. Strict `"default"` routing: ONLY match routes explicitly configured for `"default"` (never fall back to `routes[0]`).
	if strings.EqualFold(model, "default") {
		nowMs := time.Now().UnixMilli()
		for _, r := range routes {
			if r.Enabled && strings.EqualFold(r.ModelPattern, "default") && h.routeHasHealthyCircuit(r, nowMs) {
				return r, true
			}
		}
		for _, r := range routes {
			if r.Enabled && strings.EqualFold(r.ModelPattern, "default") && routeHasEnabledTarget(r) {
				return r, true
			}
		}
	}

	// 3. Exact model match
	for _, r := range routes {
		if r.Enabled && r.ModelPattern == model {
			return r, true
		}
	}

	// 4. Longest wildcard prefix match (`claude-*` or `*`)
	var best persistedRoute
	bestLen := -1
	for _, r := range routes {
		if !r.Enabled {
			continue
		}
		pat := r.ModelPattern
		if pat == "*" && bestLen < 0 {
			best = r
			bestLen = 0
		} else if strings.HasSuffix(pat, "*") {
			prefix := strings.TrimSuffix(pat, "*")
			if strings.HasPrefix(model, prefix) && len(prefix) > bestLen {
				best = r
				bestLen = len(prefix)
			}
		}
	}
	if bestLen >= 0 {
		return best, true
	}

	return persistedRoute{}, false
}

type scoredTarget struct {
	target    persistedTarget
	tracker   *targetHealthTracker
	cooling   bool
	coolUntil int64
	score     float64
}

// selectOrderedTargets ranks enabled targets by `(Priority ASC, EWMA TTFT + InFlight score ASC)`, soft-cooling ones
// after the healthy ones. Circuit-open targets are left out while another target is usable; when every enabled target
// is circuit-open they are all tried anyway (earliest cooldown end first): a route never refuses outright.
func (h *Handler) selectOrderedTargets(route persistedRoute) []scoredTarget {
	nowMs := time.Now().UnixMilli()
	var healthy []scoredTarget
	var softCooling []scoredTarget
	var open []scoredTarget

	for _, t := range route.Targets {
		if !t.Enabled {
			continue
		}
		tr := h.trackerFor(route.RouteID, t.TargetID)
		snap := tr.snapshot(t.TargetID, nowMs)
		if snap.GetCircuitOpen() {
			open = append(open, scoredTarget{target: t, tracker: tr, cooling: true, coolUntil: snap.GetCooldownUntilUnixMs()})
			continue
		}
		isCooling := snap.GetCooldownUntilUnixMs() > nowMs
		ewma := snap.GetEwmaTtftMs()
		if ewma <= 0 {
			ewma = 120.0
		}
		weight := float64(max(1, int(t.Weight)))
		score := (ewma + float64(snap.GetInFlight())*35.0) * (100.0 / weight)
		item := scoredTarget{
			target:    t,
			tracker:   tr,
			cooling:   isCooling,
			coolUntil: snap.GetCooldownUntilUnixMs(),
			score:     score,
		}
		if isCooling {
			softCooling = append(softCooling, item)
		} else {
			healthy = append(healthy, item)
		}
	}

	sort.SliceStable(healthy, func(i, j int) bool {
		if healthy[i].target.Priority != healthy[j].target.Priority {
			return healthy[i].target.Priority < healthy[j].target.Priority
		}
		return healthy[i].score < healthy[j].score
	})
	sort.SliceStable(softCooling, func(i, j int) bool {
		return softCooling[i].coolUntil < softCooling[j].coolUntil
	})
	out := append(healthy, softCooling...)
	if len(out) == 0 && len(open) > 0 {
		sort.SliceStable(open, func(i, j int) bool { return open[i].coolUntil < open[j].coolUntil })
		out = open
	}
	return out
}

func (h *Handler) ListModelCapabilityOverrides(
	_ context.Context,
	_ *connect.Request[mgv1.ListModelCapabilityOverridesRequest],
) (*connect.Response[mgv1.ListModelCapabilityOverridesResponse], error) {
	st, _ := h.store.Get()
	out := make([]*mgv1.ModelCapabilityOverride, 0, len(st.ModelCapabilityOverrides))
	for _, item := range st.ModelCapabilityOverrides {
		out = append(out, persistedToProtoCapOverride(item))
	}
	return connect.NewResponse(&mgv1.ListModelCapabilityOverridesResponse{
		Resource:  h.resMeta(),
		Overrides: out,
	}), nil
}

func (h *Handler) UpsertModelCapabilityOverride(
	_ context.Context,
	req *connect.Request[mgv1.UpsertModelCapabilityOverrideRequest],
) (*connect.Response[mgv1.UpsertModelCapabilityOverrideResponse], error) {
	in := req.Msg.GetOverrideItem()
	pat := strings.TrimSpace(in.GetModelPattern())
	if in == nil || pat == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("override_item.model_pattern is required"))
	}
	expectedRev := uint64(0)
	if req.Msg.GetMeta() != nil {
		expectedRev = req.Msg.GetMeta().GetExpectedRevision()
	}
	persisted := protoToPersistedCapOverride(in)
	_, _, err := h.store.Update(expectedRev, func(cur persistedState) (persistedState, error) {
		next := slices.Clone(cur.ModelCapabilityOverrides)
		idx := slices.IndexFunc(next, func(x persistedModelCapabilityOverride) bool { return x.ModelPattern == pat })
		if idx >= 0 {
			next[idx] = persisted
		} else {
			next = append(next, persisted)
		}
		cur.ModelCapabilityOverrides = next
		return cur, nil
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeAborted, err)
	}
	h.revSeq.Add(1)
	return connect.NewResponse(&mgv1.UpsertModelCapabilityOverrideResponse{
		Resource:     h.resMeta(),
		OverrideItem: persistedToProtoCapOverride(persisted),
	}), nil
}

func (h *Handler) DeleteModelCapabilityOverride(
	_ context.Context,
	req *connect.Request[mgv1.DeleteModelCapabilityOverrideRequest],
) (*connect.Response[mgv1.DeleteModelCapabilityOverrideResponse], error) {
	pat := strings.TrimSpace(req.Msg.GetModelPattern())
	if pat == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("model_pattern is required"))
	}
	expectedRev := uint64(0)
	if req.Msg.GetMeta() != nil {
		expectedRev = req.Msg.GetMeta().GetExpectedRevision()
	}
	var deleted bool
	_, _, err := h.store.Update(expectedRev, func(cur persistedState) (persistedState, error) {
		next := make([]persistedModelCapabilityOverride, 0, len(cur.ModelCapabilityOverrides))
		for _, item := range cur.ModelCapabilityOverrides {
			if item.ModelPattern == pat {
				deleted = true
				continue
			}
			next = append(next, item)
		}
		cur.ModelCapabilityOverrides = next
		return cur, nil
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeAborted, err)
	}
	if deleted {
		h.revSeq.Add(1)
	}
	return connect.NewResponse(&mgv1.DeleteModelCapabilityOverrideResponse{
		Resource: h.resMeta(),
		Deleted:  deleted,
	}), nil
}

func persistedToProtoCapOverride(p persistedModelCapabilityOverride) *mgv1.ModelCapabilityOverride {
	out := &mgv1.ModelCapabilityOverride{
		ModelPattern:     p.ModelPattern,
		MaxContextTokens: p.MaxContextTokens,
		MaxOutputTokens:  p.MaxOutputTokens,
	}
	if p.SupportsThinking != nil {
		v := *p.SupportsThinking
		out.SupportsThinking = &v
	}
	if p.SupportsVision != nil {
		v := *p.SupportsVision
		out.SupportsVision = &v
	}
	if p.SupportsTools != nil {
		v := *p.SupportsTools
		out.SupportsTools = &v
	}
	if p.SupportsCompaction != nil {
		v := *p.SupportsCompaction
		out.SupportsCompaction = &v
	}
	return out
}

func protoToPersistedCapOverride(p *mgv1.ModelCapabilityOverride) persistedModelCapabilityOverride {
	out := persistedModelCapabilityOverride{
		ModelPattern:     strings.TrimSpace(p.GetModelPattern()),
		MaxContextTokens: p.GetMaxContextTokens(),
		MaxOutputTokens:  p.GetMaxOutputTokens(),
	}
	if p.SupportsThinking != nil {
		v := p.GetSupportsThinking()
		out.SupportsThinking = &v
	}
	if p.SupportsVision != nil {
		v := p.GetSupportsVision()
		out.SupportsVision = &v
	}
	if p.SupportsTools != nil {
		v := p.GetSupportsTools()
		out.SupportsTools = &v
	}
	if p.SupportsCompaction != nil {
		v := p.GetSupportsCompaction()
		out.SupportsCompaction = &v
	}
	return out
}
