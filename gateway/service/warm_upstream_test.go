package service

import (
	"context"
	"sync"
	"testing"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
)

// warmDialect is a SystemOne-like dialect that records the warm-up it is asked for.
type warmDialect struct {
	syntheticDialectServer
	mu    sync.Mutex
	warms []*mgv1.WarmUpstreamConnectionRequest
}

func (d *warmDialect) WarmUpstreamConnection(_ context.Context, req *connect.Request[mgv1.WarmUpstreamConnectionRequest]) (*connect.Response[mgv1.WarmUpstreamConnectionResponse], error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.warms = append(d.warms, req.Msg)
	return connect.NewResponse(&mgv1.WarmUpstreamConnectionResponse{HttpStatus: 200, LatencyMs: 12}), nil
}

// The JEV channel's model is routed as EvaluateSystemOne routes it, and its first target's dialect warms the connection
// with the target's own endpoint and key; nothing lands in the usage ledger.
func TestWarmUpstreamWarmsTheTargetEvaluateSystemOneWouldUse(t *testing.T) {
	ctx := context.Background()
	d := &warmDialect{syntheticDialectServer: syntheticDialectServer{dialectID: "typesafe-systemone"}}
	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"typesafe-systemone": startDialectTestClient(t, d)},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	if _, err := gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId: "ch_jev", Name: "jev", DialectId: "typesafe-systemone", RawBaseUrl: "https://jev.example/v1", Enabled: true,
			UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "jev-latest"}},
		},
		ApiKeyPlaintext: "ts_key_123",
	})); err != nil {
		t.Fatal(err)
	}

	res, err := gw.WarmUpstream(ctx, connect.NewRequest(&mgv1.WarmUpstreamRequest{Model: "ch_jev::jev-latest"}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Msg.GetResolvedDialectId() != "typesafe-systemone" || res.Msg.GetHttpStatus() != 200 || res.Msg.GetResolvedRouteId() == "" {
		t.Fatalf("warm: %+v", res.Msg)
	}
	if len(d.warms) != 1 || d.warms[0].GetTarget().GetApiKey() != "ts_key_123" || d.warms[0].GetTarget().GetBaseUrl() == "" {
		t.Fatalf("dialect warm request: %+v", d.warms)
	}
	usage, err := gw.QueryUsage(ctx, connect.NewRequest(&mgv1.QueryUsageRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if usage.Msg.GetTotals().GetRequests() != 0 {
		t.Fatalf("a warm-up counted as traffic: %+v", usage.Msg.GetTotals())
	}

	if _, err := gw.WarmUpstream(ctx, connect.NewRequest(&mgv1.WarmUpstreamRequest{Model: "ch_none::x"})); connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("unknown model: %v", err)
	}
	if _, err := gw.WarmUpstream(ctx, connect.NewRequest(&mgv1.WarmUpstreamRequest{})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("no model: %v", err)
	}
}
