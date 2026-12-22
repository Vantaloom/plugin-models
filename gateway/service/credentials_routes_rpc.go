package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/config"
)

func (h *Handler) GetSnapshot(ctx context.Context, _ *connect.Request[mgv1.GetSnapshotRequest]) (*connect.Response[mgv1.GetSnapshotResponse], error) {
	dialects := h.resolveDialectsCached(ctx)
	st, _ := h.store.Get()
	nowMs := time.Now().UnixMilli()

	routes := make([]*mgv1.ModelRoute, 0, len(st.Routes))
	for _, r := range st.Routes {
		rid := r.RouteID
		routes = append(routes, toProtoRoute(r, func(tid string) *mgv1.TargetHealth {
			return h.trackerFor(rid, tid).snapshot(tid, nowMs)
		}))
	}

	creds := make([]*mgv1.CredentialSummary, 0, len(st.Credentials))
	for _, c := range st.Credentials {
		creds = append(creds, &mgv1.CredentialSummary{
			CredentialId:    c.CredentialID,
			Label:           c.Label,
			ProviderHint:    c.ProviderHint,
			MaskedPreview:   c.MaskedPreview,
			SecretRef:       c.SecretRef,
			UpdatedAtUnixMs: c.UpdatedAtUnixMs,
		})
	}

	totals, _ := h.ledger.Snapshot()
	return connect.NewResponse(&mgv1.GetSnapshotResponse{
		Resource:    h.resMeta(),
		Dialects:    dialects,
		Routes:      routes,
		Credentials: creds,
		UsageTotals: totals,
	}), nil
}

func (h *Handler) PutCredential(ctx context.Context, req *connect.Request[mgv1.PutCredentialRequest]) (*connect.Response[mgv1.PutCredentialResponse], error) {
	cid := strings.TrimSpace(req.Msg.GetCredentialId())
	plain := strings.TrimSpace(req.Msg.GetApiKeyPlaintext())
	if cid == "" || plain == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("credential_id and api_key_plaintext are required"))
	}
	ref, err := h.vault.PutSecret(ctx, "model-gateway", cid, []byte(plain))
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	nowMs := time.Now().UnixMilli()
	entry := persistedCredential{
		CredentialID:    cid,
		Label:           strings.TrimSpace(req.Msg.GetLabel()),
		ProviderHint:    strings.TrimSpace(req.Msg.GetProviderHint()),
		MaskedPreview:   maskSecret(plain),
		SecretRef:       string(ref),
		UpdatedAtUnixMs: nowMs,
	}
	expectedRev := uint64(0)
	if req.Msg.GetMeta() != nil {
		expectedRev = req.Msg.GetMeta().GetExpectedRevision()
	}
	_, nextRev, err := h.store.Update(expectedRev, func(s persistedState) (persistedState, error) {
		replaced := false
		for i := range s.Credentials {
			if s.Credentials[i].CredentialID == cid {
				s.Credentials[i] = entry
				replaced = true
				break
			}
		}
		if !replaced {
			s.Credentials = append(s.Credentials, entry)
		}
		return s, nil
	})
	if err != nil {
		if errors.Is(err, config.ErrRevisionMismatch) {
			return nil, connect.NewError(connect.CodeAborted, err)
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	h.bumpRev(nextRev)
	return connect.NewResponse(&mgv1.PutCredentialResponse{
		Resource: h.resMeta(),
		Credential: &mgv1.CredentialSummary{
			CredentialId:    entry.CredentialID,
			Label:           entry.Label,
			ProviderHint:    entry.ProviderHint,
			MaskedPreview:   entry.MaskedPreview,
			SecretRef:       entry.SecretRef,
			UpdatedAtUnixMs: entry.UpdatedAtUnixMs,
		},
	}), nil
}

func (h *Handler) DeleteCredential(ctx context.Context, req *connect.Request[mgv1.DeleteCredentialRequest]) (*connect.Response[mgv1.DeleteCredentialResponse], error) {
	cid := strings.TrimSpace(req.Msg.GetCredentialId())
	expectedRev := uint64(0)
	if req.Msg.GetMeta() != nil {
		expectedRev = req.Msg.GetMeta().GetExpectedRevision()
	}
	var secretRefs []string
	_, nextRev, err := h.store.Update(expectedRev, func(s persistedState) (persistedState, error) {
		out := make([]persistedCredential, 0, len(s.Credentials))
		for _, c := range s.Credentials {
			if c.CredentialID == cid {
				if c.SecretRef != "" {
					secretRefs = append(secretRefs, c.SecretRef)
				}
				continue
			}
			out = append(out, c)
		}
		s.Credentials = out
		return s, nil
	})
	if err != nil {
		if errors.Is(err, config.ErrRevisionMismatch) {
			return nil, connect.NewError(connect.CodeAborted, err)
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	for _, ref := range secretRefs {
		_ = h.vault.DeleteSecret(ctx, config.SecretRef(ref))
	}
	h.bumpRev(nextRev)
	return connect.NewResponse(&mgv1.DeleteCredentialResponse{Resource: h.resMeta()}), nil
}

func (h *Handler) ListCredentials(_ context.Context, _ *connect.Request[mgv1.ListCredentialsRequest]) (*connect.Response[mgv1.ListCredentialsResponse], error) {
	st, _ := h.store.Get()
	out := make([]*mgv1.CredentialSummary, 0, len(st.Credentials))
	for _, c := range st.Credentials {
		out = append(out, &mgv1.CredentialSummary{
			CredentialId:    c.CredentialID,
			Label:           c.Label,
			ProviderHint:    c.ProviderHint,
			MaskedPreview:   c.MaskedPreview,
			SecretRef:       c.SecretRef,
			UpdatedAtUnixMs: c.UpdatedAtUnixMs,
		})
	}
	return connect.NewResponse(&mgv1.ListCredentialsResponse{
		Resource:    h.resMeta(),
		Credentials: out,
	}), nil
}

func toProtoRoute(r persistedRoute, trackerFn func(targetID string) *mgv1.TargetHealth) *mgv1.ModelRoute {
	targets := make([]*mgv1.RouteTarget, 0, len(r.Targets))
	healths := make([]*mgv1.TargetHealth, 0, len(r.Targets))
	for _, t := range r.Targets {
		targets = append(targets, &mgv1.RouteTarget{
			TargetId:              t.TargetID,
			DialectId:             t.DialectID,
			BaseUrl:               t.BaseURL,
			UpstreamModel:         t.UpstreamModel,
			CredentialId:          t.CredentialID,
			AuthHeader:            t.AuthHeader,
			AuthPrefix:            t.AuthPrefix,
			ExtraHeaders:          t.ExtraHeaders,
			Priority:              t.Priority,
			Weight:                t.Weight,
			TtftTimeoutMs:         t.TtftTimeoutMs,
			InputCostMicroPer_1K:  t.InputCostMicroPer1K,
			OutputCostMicroPer_1K: t.OutputCostMicroPer1K,
			Enabled:               t.Enabled,
			TransportMode:         t.TransportMode,
			VendorHint:            t.VendorHint,
			CodexMode:             t.CodexMode,
			BackupCredentialIds:   t.BackupCredentialIDs,
			EnableNativeWebSearch: t.EnableNativeWebSearch,
			EnableNativeImageGen:  t.EnableNativeImageGen,
			DisableStreaming:      t.DisableStreaming,
		})
		healths = append(healths, trackerFn(t.TargetID))
	}
	return &mgv1.ModelRoute{
		RouteId:         r.RouteID,
		ModelPattern:    r.ModelPattern,
		DisplayName:     r.DisplayName,
		Targets:         targets,
		TargetHealth:    healths,
		Enabled:         r.Enabled,
		UpdatedAtUnixMs: r.UpdatedAtUnixMs,
	}
}

func (h *Handler) UpsertRoute(_ context.Context, req *connect.Request[mgv1.UpsertRouteRequest]) (*connect.Response[mgv1.UpsertRouteResponse], error) {
	in := req.Msg.GetRoute()
	if in == nil || strings.TrimSpace(in.GetRouteId()) == "" || strings.TrimSpace(in.GetModelPattern()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("route_id and model_pattern are required"))
	}
	nowMs := time.Now().UnixMilli()
	targets := make([]persistedTarget, 0, len(in.GetTargets()))
	for idx, t := range in.GetTargets() {
		tid := strings.TrimSpace(t.GetTargetId())
		if tid == "" {
			tid = fmt.Sprintf("target-%d", idx+1)
		}
		w := t.GetWeight()
		if w == 0 {
			w = 100
		}
		var backupCreds []string
		for _, bc := range t.GetBackupCredentialIds() {
			if trimmed := strings.TrimSpace(bc); trimmed != "" {
				backupCreds = append(backupCreds, trimmed)
			}
		}
		targets = append(targets, persistedTarget{
			TargetID:              tid,
			DialectID:             strings.TrimSpace(t.GetDialectId()),
			BaseURL:               strings.TrimSpace(t.GetBaseUrl()),
			UpstreamModel:         strings.TrimSpace(t.GetUpstreamModel()),
			CredentialID:          strings.TrimSpace(t.GetCredentialId()),
			AuthHeader:            strings.TrimSpace(t.GetAuthHeader()),
			AuthPrefix:            t.GetAuthPrefix(),
			ExtraHeaders:          t.GetExtraHeaders(),
			Priority:              t.GetPriority(),
			Weight:                w,
			TtftTimeoutMs:         t.GetTtftTimeoutMs(),
			InputCostMicroPer1K:   t.GetInputCostMicroPer_1K(),
			OutputCostMicroPer1K:  t.GetOutputCostMicroPer_1K(),
			Enabled:               t.GetEnabled(),
			TransportMode:         t.GetTransportMode(),
			VendorHint:            strings.TrimSpace(t.GetVendorHint()),
			CodexMode:             t.GetCodexMode(),
			BackupCredentialIDs:   backupCreds,
			EnableNativeWebSearch: t.GetEnableNativeWebSearch(),
			EnableNativeImageGen:  t.GetEnableNativeImageGen(),
			DisableStreaming:      t.GetDisableStreaming(),
		})
	}
	pr := persistedRoute{
		RouteID:         strings.TrimSpace(in.GetRouteId()),
		ModelPattern:    strings.TrimSpace(in.GetModelPattern()),
		DisplayName:     strings.TrimSpace(in.GetDisplayName()),
		Targets:         targets,
		Enabled:         in.GetEnabled(),
		UpdatedAtUnixMs: nowMs,
	}
	expectedRev := uint64(0)
	if req.Msg.GetMeta() != nil {
		expectedRev = req.Msg.GetMeta().GetExpectedRevision()
	}
	_, nextRev, err := h.store.Update(expectedRev, func(s persistedState) (persistedState, error) {
		replaced := false
		for i := range s.Routes {
			if s.Routes[i].RouteID == pr.RouteID {
				s.Routes[i] = pr
				replaced = true
				break
			}
		}
		if !replaced {
			s.Routes = append(s.Routes, pr)
		}
		return s, nil
	})
	if err != nil {
		if errors.Is(err, config.ErrRevisionMismatch) {
			return nil, connect.NewError(connect.CodeAborted, err)
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	h.bumpRev(nextRev)
	return connect.NewResponse(&mgv1.UpsertRouteResponse{
		Resource: h.resMeta(),
		Route: toProtoRoute(pr, func(tid string) *mgv1.TargetHealth {
			return h.trackerFor(pr.RouteID, tid).snapshot(tid, nowMs)
		}),
	}), nil
}

func (h *Handler) DeleteRoute(_ context.Context, req *connect.Request[mgv1.DeleteRouteRequest]) (*connect.Response[mgv1.DeleteRouteResponse], error) {
	rid := strings.TrimSpace(req.Msg.GetRouteId())
	expectedRev := uint64(0)
	if req.Msg.GetMeta() != nil {
		expectedRev = req.Msg.GetMeta().GetExpectedRevision()
	}
	_, nextRev, err := h.store.Update(expectedRev, func(s persistedState) (persistedState, error) {
		out := make([]persistedRoute, 0, len(s.Routes))
		for _, r := range s.Routes {
			if r.RouteID != rid {
				out = append(out, r)
			}
		}
		s.Routes = out
		return s, nil
	})
	if err != nil {
		if errors.Is(err, config.ErrRevisionMismatch) {
			return nil, connect.NewError(connect.CodeAborted, err)
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	h.bumpRev(nextRev)
	return connect.NewResponse(&mgv1.DeleteRouteResponse{Resource: h.resMeta()}), nil
}

func (h *Handler) ListRoutes(_ context.Context, _ *connect.Request[mgv1.ListRoutesRequest]) (*connect.Response[mgv1.ListRoutesResponse], error) {
	st, _ := h.store.Get()
	nowMs := time.Now().UnixMilli()
	out := make([]*mgv1.ModelRoute, 0, len(st.Routes))
	for _, r := range st.Routes {
		rid := r.RouteID
		out = append(out, toProtoRoute(r, func(tid string) *mgv1.TargetHealth {
			return h.trackerFor(rid, tid).snapshot(tid, nowMs)
		}))
	}
	return connect.NewResponse(&mgv1.ListRoutesResponse{
		Resource: h.resMeta(),
		Routes:   out,
	}), nil
}

func (h *Handler) QueryUsage(_ context.Context, _ *connect.Request[mgv1.QueryUsageRequest]) (*connect.Response[mgv1.QueryUsageResponse], error) {
	totals, buckets := h.ledger.Snapshot()
	return connect.NewResponse(&mgv1.QueryUsageResponse{
		Resource: h.resMeta(),
		Totals:   totals,
		Buckets:  buckets,
	}), nil
}

func (h *Handler) ResetUsage(_ context.Context, _ *connect.Request[mgv1.ResetUsageRequest]) (*connect.Response[mgv1.ResetUsageResponse], error) {
	h.ledger.Reset()
	h.revSeq.Add(1)
	return connect.NewResponse(&mgv1.ResetUsageResponse{Resource: h.resMeta()}), nil
}
