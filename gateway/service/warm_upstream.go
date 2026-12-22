package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// WarmUpstream opens (or refreshes) the connection to a model's upstream without sending a real request (L75: JEV
// warms its channel when a guarded turn starts, so the first command does not pay plugin start-up and TLS). The route
// is matched exactly as Generate / EvaluateSystemOne match it, and the first target they would try is the one warmed;
// its dialect sends one cheap request on the client it uses for real traffic. Neither usage nor target health is
// touched: this is not traffic.
func (h *Handler) WarmUpstream(ctx context.Context, req *connect.Request[mgv1.WarmUpstreamRequest]) (*connect.Response[mgv1.WarmUpstreamResponse], error) {
	model := strings.TrimSpace(req.Msg.GetModel())
	routeID := strings.TrimSpace(req.Msg.GetRouteId())
	if model == "" && routeID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("model or route_id is required"))
	}
	st, _ := h.store.Get()
	route, ok := h.matchRoute(st.Routes, routeID, model)
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("no enabled model route matches %q", model))
	}
	candidates := h.selectOrderedTargets(route)
	if len(candidates) == 0 {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("route %q has no healthy enabled targets", route.RouteID))
	}
	tCfg := candidates[0].target
	upTarget, err := h.buildDialectTarget(ctx, route.RouteID, tCfg, "")
	if err != nil {
		if isOutboundProxyError(err) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, err)
		}
		return nil, connect.NewError(connect.CodeUnavailable, err)
	}
	started := time.Now()
	res, err := h.dialectClient(tCfg.DialectID).WarmUpstreamConnection(ctx, connect.NewRequest(&mgv1.WarmUpstreamConnectionRequest{Target: upTarget}))
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(&mgv1.WarmUpstreamResponse{
		ResolvedRouteId:   route.RouteID,
		ResolvedTargetId:  tCfg.TargetID,
		ResolvedDialectId: tCfg.DialectID,
		HttpStatus:        res.Msg.GetHttpStatus(),
		LatencyMs:         uint32(time.Since(started).Milliseconds()),
	}), nil
}
