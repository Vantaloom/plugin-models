package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	npv1 "vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1/network_proxyv1connect"
)

type stubProxyServer struct {
	network_proxyv1connect.UnimplementedNetworkProxyServiceHandler
	onResolve func(ctx context.Context, proxyID string) (*npv1.ResolveLocalProxyEndpointResponse, error)
}

func (s *stubProxyServer) ResolveLocalProxyEndpoint(
	ctx context.Context,
	req *connect.Request[npv1.ResolveLocalProxyEndpointRequest],
) (*connect.Response[npv1.ResolveLocalProxyEndpointResponse], error) {
	res, err := s.onResolve(ctx, req.Msg.GetProxyId())
	if err != nil {
		return nil, err
	}
	return connect.NewResponse(res), nil
}

func startProxyTestClient(t *testing.T, impl network_proxyv1connect.NetworkProxyServiceHandler) network_proxyv1connect.NetworkProxyServiceClient {
	t.Helper()
	mux := http.NewServeMux()
	p, h := network_proxyv1connect.NewNetworkProxyServiceHandler(impl)
	mux.Handle(p, h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return network_proxyv1connect.NewNetworkProxyServiceClient(srv.Client(), srv.URL)
}

// TestFailClosedOutboundProxyAndZeroEnvLeak verifies Mandate Part 1.1:
//   - Explicit `ProxyId` with `proxyClient == nil` OR failing `ResolveLocalProxyEndpoint`, AND `"default"` when
//     `network-proxy` has a failing non-direct default proxy, abort immediately with an explicit error across
//     `StreamGenerate`, `Generate`, `PullChannelModels`, `SyncModelCatalog`, and `TestChannelModel` with 0 upstream leaks!
//   - Direct HTTP clients (`proxyURL == ""`) set `Transport.Proxy = nil` so `HTTP_PROXY` env vars never leak traffic.
func TestFailClosedOutboundProxyAndZeroEnvLeak(t *testing.T) {
	ctx := context.Background()
	var upstreamHits atomic.Int32

	directUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"leaked-model"}]}`))
	}))
	defer directUpstream.Close()

	dClient := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "openai-v1",
		onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			upstreamHits.Add(1)
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "LEAK"},
			})
		},
		onModels: func(_ context.Context, _ *mgv1.ListDialectModelsRequest) (*mgv1.ListDialectModelsResponse, error) {
			upstreamHits.Add(1)
			return &mgv1.ListDialectModelsResponse{Discovered: true}, nil
		},
	})

	// Case A: `proxyClient == nil` with explicit `ProxyId: "px-hk-01"` -> ALL 5 RPCs must fail closed immediately!
	gwNoProxy, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": dClient},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gwNoProxy.Close()

	_, err = gwNoProxy.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:  "ch_proxied",
			Name:       "Proxied Channel",
			DialectId:  "openai-v1",
			RawBaseUrl: directUpstream.URL,
			ProxyId:    "px-hk-01",
			Enabled:    true,
			UsableModels: []*mgv1.ChannelUsableModel{
				{ModelId: "gpt-5.4"},
			},
		},
		ApiKeyPlaintext: "sk-test-1234567890",
	}))
	if err != nil {
		t.Fatalf("UpsertModelChannel: %v", err)
	}

	if _, err := gwNoProxy.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}},
			},
		},
	})); err == nil {
		t.Fatalf("expected Generate to fail closed when explicit ProxyId has nil proxyClient")
	}

	muxNoProxy := http.NewServeMux()
	p, h := model_gatewayv1connect.NewModelGatewayServiceHandler(gwNoProxy)
	muxNoProxy.Handle(p, h)
	srvNoProxy := httptest.NewServer(muxNoProxy)
	defer srvNoProxy.Close()
	cliNoProxy := model_gatewayv1connect.NewModelGatewayServiceClient(srvNoProxy.Client(), srvNoProxy.URL)

	st, sErr := cliNoProxy.StreamGenerate(ctx, connect.NewRequest(&mgv1.StreamGenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model: "ch_proxied::gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{
				{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}},
			},
		},
	}))
	if sErr == nil {
		for st.Receive() {
		}
		sErr = st.Err()
	}
	if sErr == nil {
		t.Fatalf("expected StreamGenerate to fail closed when explicit ProxyId cannot be resolved")
	}

	if _, err := gwNoProxy.PullChannelModels(ctx, connect.NewRequest(&mgv1.PullChannelModelsRequest{ChannelId: "ch_proxied"})); err == nil {
		t.Fatalf("expected PullChannelModels to fail closed when explicit ProxyId cannot be resolved")
	}
	if _, err := gwNoProxy.SyncModelCatalog(ctx, connect.NewRequest(&mgv1.SyncModelCatalogRequest{ProxyIdOverride: "px-hk-01"})); err == nil {
		t.Fatalf("expected SyncModelCatalog to fail closed when explicit ProxyId cannot be resolved")
	}
	if _, err := gwNoProxy.TestChannelModel(ctx, connect.NewRequest(&mgv1.TestChannelModelRequest{
		ChannelId: "ch_proxied",
		ModelId:   "gpt-5.4",
	})); err == nil {
		t.Fatalf("expected TestChannelModel to fail closed when explicit ProxyId cannot be resolved")
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("SECURITY LEAK: upstream received %d direct requests despite unresolvable explicit ProxyId!", upstreamHits.Load())
	}

	// Case B: `"default"` proxy when `network-proxy` has a failing non-direct default proxy -> ALL 5 RPCs fail closed!
	brokenDefaultProxy := startProxyTestClient(t, &stubProxyServer{
		onResolve: func(_ context.Context, proxyID string) (*npv1.ResolveLocalProxyEndpointResponse, error) {
			return nil, connect.NewError(connect.CodeFailedPrecondition, fmt.Errorf("default Clash proxy %q is offline", proxyID))
		},
	})
	gwBrokenDef, err := NewHandler(t.TempDir(), Options{
		ProxyClient:    brokenDefaultProxy,
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": dClient},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gwBrokenDef.Close()

	_, _ = gwBrokenDef.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:    "ch_def_proxy",
			DialectId:    "openai-v1",
			RawBaseUrl:   directUpstream.URL,
			ProxyId:      "default",
			Enabled:      true,
			UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "gpt-5.4"}},
		},
	}))
	if _, err := gwBrokenDef.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}}},
		},
	})); err == nil {
		t.Fatalf("expected Generate with failing default proxy to fail closed")
	}
	if _, err := gwBrokenDef.PullChannelModels(ctx, connect.NewRequest(&mgv1.PullChannelModelsRequest{ChannelId: "ch_def_proxy"})); err == nil {
		t.Fatalf("expected PullChannelModels with failing default proxy to fail closed")
	}
	if _, err := gwBrokenDef.SyncModelCatalog(ctx, connect.NewRequest(&mgv1.SyncModelCatalogRequest{ProxyIdOverride: "default"})); err == nil {
		t.Fatalf("expected SyncModelCatalog with failing default proxy to fail closed")
	}
	if _, err := gwBrokenDef.TestChannelModel(ctx, connect.NewRequest(&mgv1.TestChannelModelRequest{
		ChannelId: "ch_def_proxy",
		ModelId:   "gpt-5.4",
	})); err == nil {
		t.Fatalf("expected TestChannelModel with failing default proxy to fail closed")
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("SECURITY LEAK: upstream received %d requests despite broken default proxy!", upstreamHits.Load())
	}

	// Case C: Ambient `HTTP_PROXY` environment variable must NEVER hijack `"direct"` (`proxyURL == ""`) requests!
	var poisonProxyHits atomic.Int32
	poisonEnvProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		poisonProxyHits.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer poisonEnvProxy.Close()

	t.Setenv("HTTP_PROXY", poisonEnvProxy.URL)
	t.Setenv("HTTPS_PROXY", poisonEnvProxy.URL)
	t.Setenv("http_proxy", poisonEnvProxy.URL)

	hc, closeIdle, err := buildOutboundHTTPClient("")
	if err != nil {
		t.Fatalf("buildOutboundHTTPClient: %v", err)
	}
	defer closeIdle()
	if tr, ok := hc.Transport.(*http.Transport); !ok || tr.Proxy != nil {
		t.Fatalf("expected Transport.Proxy == nil for direct client")
	}
	resp, err := hc.Get(directUpstream.URL + "/v1/models")
	if err != nil {
		t.Fatalf("direct GET failed: %v", err)
	}
	_ = resp.Body.Close()
	if poisonProxyHits.Load() != 0 {
		t.Fatalf("ambient HTTP_PROXY env var leaked traffic (%d hits)!", poisonProxyHits.Load())
	}
}

// TestStrictRouteMatchingAndCircuitBreakerCooldown verifies Mandate Part 1.2:
//   - Channel-qualified requests (`ch_xxx::modelId`) NEVER strip `ch_xxx::` or fall back to other channels/wildcards.
//   - Circuit-open targets are NOT re-appended or hammered during cooldown.
//   - `"default"` model requests only match enabled routes with healthy circuits.
func TestStrictRouteMatchingAndCircuitBreakerCooldown(t *testing.T) {
	ctx := context.Background()
	var alphaHits, betaHits, flakyHits atomic.Int32

	dClient := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "openai-v1",
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			base := req.GetTarget().GetBaseUrl()
			switch {
			case strings.Contains(base, "alpha"):
				alphaHits.Add(1)
			case strings.Contains(base, "beta"):
				betaHits.Add(1)
			case strings.Contains(base, "flaky"):
				flakyHits.Add(1)
				return stream.Send(&mgv1.StreamUpstreamResponse{
					UpstreamError: &mgv1.DialectUpstreamError{
						HttpStatus: 502,
						Code:       "bad_gateway",
						Message:    "upstream gateway down",
						Retryable:  true,
					},
				})
			}
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "m1"},
			})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "ok:" + base},
			})
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP},
			})
		},
	})

	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": dClient},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	// Seed ch_alpha (DISABLED) + ch_beta (ENABLED, both have `gpt-5.4`, ch_beta also has `beta-exclusive`) + wildcard `*`
	_, _ = gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:    "ch_alpha",
			Name:         "Alpha Private",
			DialectId:    "openai-v1",
			RawBaseUrl:   "https://alpha.internal/v1",
			Enabled:      false, // disabled!
			UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "gpt-5.4"}},
		},
	}))
	_, _ = gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:  "ch_beta",
			Name:       "Beta Public",
			DialectId:  "openai-v1",
			RawBaseUrl: "https://beta.public/v1",
			Enabled:    true,
			UsableModels: []*mgv1.ChannelUsableModel{
				{ModelId: "gpt-5.4"},
				{ModelId: "beta-exclusive"},
			},
		},
	}))
	_, _ = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "wildcard-fallback",
			ModelPattern: "*",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{TargetId: "t-wild", DialectId: "openai-v1", BaseUrl: "https://beta.public/v1", UpstreamModel: "gpt-5.4", Enabled: true},
			},
		},
	}))

	// 1. Disabled channel `ch_alpha::gpt-5.4` MUST fail fast (`no enabled model route matches`), NEVER reroute to `ch_beta`!
	_, err = gw.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "ch_alpha::gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "secret"}}}},
		},
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeNotFound || !strings.Contains(err.Error(), "no enabled model route matches") {
		t.Fatalf("expected CodeNotFound 'no enabled model route matches' for disabled channel, got: %v", err)
	}
	if betaHits.Load() != 0 || alphaHits.Load() != 0 {
		t.Fatalf("CHANNEL ISOLATION LEAK: alphaHits=%d betaHits=%d", alphaHits.Load(), betaHits.Load())
	}

	// 2. Enabled channel lacking requested model (`ch_beta::missing-model`) MUST fail fast too!
	_, err = gw.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "ch_beta::missing-model",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hi"}}}},
		},
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("expected CodeNotFound when channel lacks modelId, got: %v", err)
	}

	// 3. Circuit breaker (L76): a single-target route never opens its circuit — 5 failed requests in a row, and the 6th
	// still reaches the upstream and fails with the upstream's own error, never "open circuits in cooldown".
	gwCB, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": dClient},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gwCB.Close()

	_, _ = gwCB.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "route-flaky-first",
			ModelPattern: "flaky-model",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{TargetId: "t-flaky", DialectId: "openai-v1", BaseUrl: "https://flaky.up/v1", UpstreamModel: "flaky-model", Enabled: true},
			},
		},
	}))
	flakyReq := func(text string) *connect.Request[mgv1.GenerateRequest] {
		return connect.NewRequest(&mgv1.GenerateRequest{
			Request: &mgv1.CanonicalGenerateRequest{
				Model:    "flaky-model",
				Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: text}}}},
			},
		})
	}
	for i := 0; i < 5; i++ {
		_, _ = gwCB.Generate(ctx, flakyReq("fail"))
	}
	_, err = gwCB.Generate(ctx, flakyReq("sixth"))
	if flakyHits.Load() != 6 {
		t.Fatalf("a single-target route must keep taking requests: hits=%d, want 6", flakyHits.Load())
	}
	if err == nil || strings.Contains(err.Error(), "open circuits") || !strings.Contains(err.Error(), "upstream gateway down") {
		t.Fatalf("expected the upstream's own error, got: %v", err)
	}
	snap := gwCB.trackerFor("route-flaky-first", "t-flaky").snapshot("t-flaky", time.Now().UnixMilli())
	if snap.GetCircuitOpen() || snap.GetConsecutiveFailures() != 6 || !strings.Contains(snap.GetLastError(), "upstream gateway down") {
		t.Fatalf("single-target health must count failures without opening: %+v", snap)
	}

	// `"default"` without an explicit `"default"` (or `"*"`) route MUST fail fast with NotFound rather than silently falling back to `routes[0]` (`flaky-model`).
	if _, err := gwCB.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "default",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "def"}}}},
		},
	})); err == nil || connect.CodeOf(err) != connect.CodeNotFound || flakyHits.Load() != 6 {
		t.Fatalf("expected 'default' without an explicit default route to fail fast with NotFound (zero silent fallback to routes[0]), got err=%v hits=%d", err, flakyHits.Load())
	}

	// A two-target route still trips: with a healthy sibling, t-flaky's circuit opens after the threshold and requests
	// go to the sibling without touching it.
	_, _ = gwCB.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "route-pair",
			ModelPattern: "pair-model",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{
				{TargetId: "t-flaky", DialectId: "openai-v1", BaseUrl: "https://flaky.up/v1", UpstreamModel: "pair-model", Enabled: true},
				{TargetId: "t-ok", DialectId: "openai-v1", BaseUrl: "https://alpha.internal/v1", UpstreamModel: "pair-model", Enabled: true, Priority: 1},
			},
		},
	}))
	st, _ := gwCB.store.Get()
	var pair persistedRoute
	for _, r := range st.Routes {
		if r.RouteID == "route-pair" {
			pair = r
		}
	}
	for i := 0; i < CircuitFailureThreshold; i++ {
		nowMs := time.Now().UnixMilli()
		gwCB.trackerFor("route-pair", "t-flaky").recordFailure(nowMs, 0, "down", true, gwCB.routeHasOtherUsableTarget(pair, "t-flaky", nowMs))
	}
	if !gwCB.trackerFor("route-pair", "t-flaky").snapshot("t-flaky", time.Now().UnixMilli()).GetCircuitOpen() {
		t.Fatalf("with a healthy sibling the circuit must open after %d failures", CircuitFailureThreshold)
	}
	before := flakyHits.Load()
	pairRes, err := gwCB.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "pair-model",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "pair"}}}},
		},
	}))
	if err != nil || pairRes.Msg.GetResolvedTargetId() != "t-ok" || flakyHits.Load() != before {
		t.Fatalf("circuit-open target must be skipped while its sibling serves: res=%v err=%v hits %d→%d", pairRes, err, before, flakyHits.Load())
	}
	// The sibling now fails too: it cannot open (t-flaky is open), so the route keeps serving through it.
	for i := 0; i < CircuitFailureThreshold+2; i++ {
		nowMs := time.Now().UnixMilli()
		gwCB.trackerFor("route-pair", "t-ok").recordFailure(nowMs, 0, "down", false, gwCB.routeHasOtherUsableTarget(pair, "t-ok", nowMs))
	}
	if gwCB.trackerFor("route-pair", "t-ok").snapshot("t-ok", time.Now().UnixMilli()).GetCircuitOpen() {
		t.Fatalf("the last usable target must never open its circuit")
	}
	if got := gwCB.selectOrderedTargets(pair); len(got) == 0 {
		t.Fatalf("a route with enabled targets must never select none")
	}
}

// TestCustomModelVisionPreservedAndExplicitOverrideHonored verifies Mandate Part 1.3:
//   - Custom/unrecognized models not in NarraFork catalog default `SupportsVision = true` so user images are NEVER stripped.
//   - Explicit user override (`HasCustomOverrides: true, SupportsVision: false`) still strips images when opted out.
func TestCustomModelVisionPreservedAndExplicitOverrideHonored(t *testing.T) {
	ctx := context.Background()
	var observedImages atomic.Int32

	dClient := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "openai-v1",
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			imgs := 0
			for _, m := range req.GetRequest().GetMessages() {
				for _, b := range m.GetBlocks() {
					if b.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE {
						imgs++
					}
				}
			}
			observedImages.Store(int32(imgs))
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "saw image"},
			})
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP},
			})
		},
	})

	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": dClient},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	for _, customID := range []string{"my-custom-enterprise-vlm-70b", "qwen99-unrecognized-omni"} {
		mRes, err := gw.MatchCatalogModel(ctx, connect.NewRequest(&mgv1.MatchCatalogModelRequest{ModelId: customID}))
		if err != nil || !mRes.Msg.GetMetadata().GetSupportsVision() {
			t.Fatalf("expected SupportsVision=true for unrecognized model %q, got %+v (err=%v)", customID, mRes, err)
		}
	}

	_, err = gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:  "ch_custom",
			DialectId:  "openai-v1",
			RawBaseUrl: "https://relay.example.com/v1",
			Enabled:    true,
			UsableModels: []*mgv1.ChannelUsableModel{
				{ModelId: "my-custom-enterprise-vlm-70b", HasCustomOverrides: false},
				{ModelId: "explicit-text-only-model", HasCustomOverrides: true, SupportsVision: false, SupportsTools: true},
			},
		},
	}))
	if err != nil {
		t.Fatalf("UpsertModelChannel: %v", err)
	}

	makeImgReq := func(model string) *connect.Request[mgv1.GenerateRequest] {
		return connect.NewRequest(&mgv1.GenerateRequest{
			Request: &mgv1.CanonicalGenerateRequest{
				Model: model,
				Messages: []*mgv1.CanonicalMessage{{
					Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER,
					Blocks: []*mgv1.CanonicalContentBlock{
						{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "describe"},
						{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE, MediaType: "image/png", MediaUrl: "data:image/png;base64,iVBORw0KGgo="},
					},
				}},
			},
		})
	}

	// Both qualified and bare requests to custom model MUST preserve the user's attached image!
	for _, m := range []string{"ch_custom::my-custom-enterprise-vlm-70b", "my-custom-enterprise-vlm-70b"} {
		observedImages.Store(0)
		if _, err := gw.Generate(ctx, makeImgReq(m)); err != nil {
			t.Fatalf("Generate(%s): %v", m, err)
		}
		if observedImages.Load() != 1 {
			t.Fatalf("USER IMAGE SILENTLY STRIPPED on custom model %q! observedImages=%d", m, observedImages.Load())
		}
	}

	// Explicit user opt-out (`HasCustomOverrides: true, SupportsVision: false`) still strips vision blocks cleanly
	observedImages.Store(-1)
	if _, err := gw.Generate(ctx, makeImgReq("ch_custom::explicit-text-only-model")); err != nil {
		t.Fatalf("Generate explicit-text-only: %v", err)
	}
	if observedImages.Load() != 0 {
		t.Fatalf("expected explicit user SupportsVision=false to strip images, got %d", observedImages.Load())
	}
}

// TestPerIndexParallelToolCallsAndRichChunksPreserved verifies Mandate Part 1.4:
//   - Interleaved parallel tool calls (`BlockIndex: 0` & `BlockIndex: 1`) track per-index without overwriting.
//   - Both `Generate` and `/v3/llm-proxy` (streaming & non-streaming) preserve `THINKING_DELTA`/`REASONING_DELTA`,
//     `REFUSAL_DELTA`, `ANNOTATION`, and `NATIVE_ITEM` chunks.
func TestPerIndexParallelToolCallsAndRichChunksPreserved(t *testing.T) {
	ctx := context.Background()

	richDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "openai-v1",
		inboundPath: "/v1/chat/completions",
		onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			chunks := []*mgv1.CanonicalStreamChunk{
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "msg_parallel", Model: "gpt-5.4"},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, BlockIndex: 0, SummaryTextDelta: "Plan two parallel lookups."},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM, BlockIndex: 1, ItemId: "ws_1", NativeItemType: "web_search_call", NativeItemJson: `{"id":"ws_1","type":"web_search_call","status":"completed"}`},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, BlockIndex: 2, TextDelta: "Cited answer."},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION, BlockIndex: 2, AnnotationJson: `{"type":"url_citation","url":"https://vantaloom.dev"}`},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA, BlockIndex: 3, RefusalDelta: "Partial refusal note."},
				// Interleaved parallel tool calls at BlockIndex 0 and BlockIndex 1!
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 0, ToolCallId: "call_alpha", ToolName: "read_file"},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, BlockIndex: 1, ToolCallId: "call_beta", ToolName: "search_web"},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 0, ArgumentsJsonDelta: `{"path":`},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 1, ArgumentsJsonDelta: `{"query":`},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 0, ArgumentsJsonDelta: `"go.mod"}`},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA, BlockIndex: 1, ArgumentsJsonDelta: `"fail-fast"}`},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: &mgv1.CanonicalUsage{InputTokens: 50, OutputTokens: 30}},
				{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_TOOL_USE},
			}
			for _, c := range chunks {
				if err := stream.Send(&mgv1.StreamUpstreamResponse{Chunk: c}); err != nil {
					return err
				}
			}
			return nil
		},
	})

	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": richDialect},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	_, _ = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "r-rich",
			ModelPattern: "gpt-5.4",
			Enabled:      true,
			Targets:      []*mgv1.RouteTarget{{TargetId: "t1", DialectId: "openai-v1", UpstreamModel: "gpt-5.4", Enabled: true}},
		},
	}))

	// 1. Verify `Generate` unary accumulation
	genRes, err := gw.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "gpt-5.4",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "go"}}}},
		},
	}))
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	blocks := genRes.Msg.GetMessage().GetBlocks()
	if len(blocks) != 6 {
		t.Fatalf("expected 6 distinct blocks (thinking, native_item, text+annotation, refusal, tool_0, tool_1), got %d: %+v", len(blocks), blocks)
	}
	if blocks[0].GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING || blocks[0].GetThinking() != "Plan two parallel lookups." {
		t.Fatalf("thinking block mismatch: %+v", blocks[0])
	}
	if blocks[1].GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM || blocks[1].GetNativeItemType() != "web_search_call" {
		t.Fatalf("native_item block mismatch: %+v", blocks[1])
	}
	if blocks[2].GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT || !strings.Contains(blocks[2].GetCitationsJson(), "https://vantaloom.dev") {
		t.Fatalf("text+annotation block mismatch: %+v", blocks[2])
	}
	if blocks[3].GetKind() != mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL || blocks[3].GetText() != "Partial refusal note." {
		t.Fatalf("refusal block mismatch: %+v", blocks[3])
	}
	if blocks[4].GetToolCallId() != "call_alpha" || blocks[4].GetArgumentsJson() != `{"path":"go.mod"}` {
		t.Fatalf("parallel tool #0 corrupted: %+v", blocks[4])
	}
	if blocks[5].GetToolCallId() != "call_beta" || blocks[5].GetArgumentsJson() != `{"query":"fail-fast"}` {
		t.Fatalf("parallel tool #1 corrupted: %+v", blocks[5])
	}

	// 2. Verify `/v3/llm-proxy/v1/chat/completions` non-streaming & streaming transcoders preserve all chunk kinds
	mux := http.NewServeMux()
	mux.HandleFunc("/v3/llm-proxy/", gw.ServeLLMProxyHTTP)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	nonStreamResp, err := srv.Client().Post(srv.URL+"/v3/llm-proxy/v1/chat/completions", "application/json", strings.NewReader(`{"model":"gpt-5.4","prompt":"go","stream":false}`))
	if err != nil {
		t.Fatalf("non-stream proxy POST: %v", err)
	}
	nonStreamBody, _ := io.ReadAll(nonStreamResp.Body)
	_ = nonStreamResp.Body.Close()
	nsStr := string(nonStreamBody)
	for _, want := range []string{`"Plan two parallel lookups."`, `"Partial refusal note."`, `"https://vantaloom.dev"`, `"web_search_call"`, `{\"path\":\"go.mod\"}`, `{\"query\":\"fail-fast\"}`} {
		if !strings.Contains(nsStr, want) {
			t.Fatalf("non-streaming proxy dropped %s from output: %s", want, nsStr)
		}
	}

	streamResp, err := srv.Client().Post(srv.URL+"/v3/llm-proxy/v1/chat/completions", "application/json", strings.NewReader(`{"model":"gpt-5.4","prompt":"go","stream":true}`))
	if err != nil {
		t.Fatalf("stream proxy POST: %v", err)
	}
	streamBody, _ := io.ReadAll(streamResp.Body)
	_ = streamResp.Body.Close()
	stStr := string(streamBody)
	for _, want := range []string{"event: reasoning_delta", "event: refusal_delta", "event: annotation", "event: native_item", "event: tool_start", "event: tool_args_delta"} {
		if !strings.Contains(stStr, want) {
			t.Fatalf("streaming proxy dropped %s from SSE stream:\n%s", want, stStr)
		}
	}
}

// TestChannelModelEmptyStreamFailsFastAndSanitizesPreview verifies Mandate Part 1.5:
//   - HTTP 200 / `err == nil` with 0 output text, 0 thinking text, and 0 tool calls returns `Ok: false`
//     with `"upstream returned empty response (0 tokens/chunks decoded)"`.
//   - Request preview JSON masks both API key and sensitive auth headers in `extraHeaders`.
func TestChannelModelEmptyStreamFailsFastAndSanitizesPreview(t *testing.T) {
	ctx := context.Background()

	emptyDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "openai-v1",
		onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			// Emit only MESSAGE_START + USAGE + MESSAGE_STOP with ZERO visible/thinking/tool tokens!
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, Model: "broken-sse-relay"},
			})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE, Usage: &mgv1.CanonicalUsage{InputTokens: 12}},
			})
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP},
			})
		},
	})

	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": emptyDialect},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	_, _ = gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:  "ch_empty",
			DialectId:  "openai-v1",
			RawBaseUrl: "https://incompatible-relay.example.com/v1",
			Enabled:    true,
			UsableModels: []*mgv1.ChannelUsableModel{
				{
					ModelId:          "broken-sse-relay",
					ExtraHeadersJson: `{"X-Api-Key":"super-secret-header-999999","X-Custom":"visible-ok"}`,
				},
			},
		},
		ApiKeyPlaintext: "sk-live-secret-token-12345678",
	}))

	res, err := gw.TestChannelModel(ctx, connect.NewRequest(&mgv1.TestChannelModelRequest{
		ChannelId: "ch_empty",
		ModelId:   "broken-sse-relay",
		Stream:    true,
	}))
	if err != nil {
		t.Fatalf("TestChannelModel RPC error: %v", err)
	}
	if res.Msg.GetOk() {
		t.Fatalf("expected TestChannelModel Ok=false on 0-token empty stream, got Ok=true!")
	}
	if res.Msg.GetErrorSummary() != "upstream returned empty response (0 tokens/chunks decoded)" {
		t.Fatalf("unexpected ErrorSummary: %q", res.Msg.GetErrorSummary())
	}
	if strings.Contains(res.Msg.GetRequestPreviewJson(), "super-secret-header") ||
		strings.Contains(res.Msg.GetRequestPreviewJson(), "secret-token") {
		t.Fatalf("RequestPreviewJson leaked unmasked secret:\n%s", res.Msg.GetRequestPreviewJson())
	}
}

// TestAntigravityModelsOneSlotPerModelDeduplication verifies Mandate Part 1.6:
//   - Unique models across enabled channels emit bare `mid` ONLY (1 slot).
//   - Duplicate models across 2+ enabled channels emit `ch::mid` ONLY (1 slot per channel occurrence, no bare duplicate).
func TestAntigravityModelsOneSlotPerModelDeduplication(t *testing.T) {
	ctx := context.Background()
	gw, err := NewHandler(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	ch1Models := []*mgv1.ChannelUsableModel{{ModelId: "shared-sonnet"}, {ModelId: "only-ch1"}}
	for i := 1; i <= 18; i++ {
		ch1Models = append(ch1Models, &mgv1.ChannelUsableModel{ModelId: fmt.Sprintf("unique-m-%02d", i)})
	}

	_, _ = gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:    "ch_one",
			Name:         "Channel One",
			DialectId:    "anthropic-v1",
			RawBaseUrl:   "https://one.example.com",
			Enabled:      true,
			UsableModels: ch1Models,
		},
	}))
	_, _ = gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:  "ch_two",
			Name:       "Channel Two",
			DialectId:  "anthropic-v1",
			RawBaseUrl: "https://two.example.com",
			Enabled:    true,
			UsableModels: []*mgv1.ChannelUsableModel{
				{ModelId: "shared-sonnet"},
				{ModelId: "only-ch2"},
			},
		},
	}))
	// Disabled channel's `only-ch1` must NOT cause `only-ch1` to be counted as a multi-channel duplicate!
	_, _ = gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{
		Channel: &mgv1.ModelChannel{
			ChannelId:    "ch_disabled",
			Name:         "Disabled Three",
			DialectId:    "anthropic-v1",
			RawBaseUrl:   "https://three.example.com",
			Enabled:      false,
			UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "only-ch1"}},
		},
	}))

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/v3/llm-proxy/v1/models?format=antigravity", nil)
	gw.ServeLLMProxyHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	var payload struct {
		List []struct {
			ModelID string `json:"modelId"`
		} `json:"list"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal antigravity models: %v", err)
	}

	// Expected total slots: 20 models in ch_one + 2 models in ch_two = strictly 22 slots (NOT 43 duplicate slots capped at 32!)
	if len(payload.List) != 22 {
		t.Fatalf("expected strictly 22 deduplicated slots (1 per channel model), got %d: %+v", len(payload.List), payload.List)
	}
	ids := make(map[string]bool, len(payload.List))
	for _, item := range payload.List {
		if ids[item.ModelID] {
			t.Fatalf("duplicate modelId %q in antigravity list", item.ModelID)
		}
		ids[item.ModelID] = true
	}
	// Unique models must be bare `mid` (NOT `ch::mid`)
	if !ids["only-ch1"] || ids["ch_one::only-ch1"] {
		t.Fatalf("expected unique model 'only-ch1' emitted only as bare ID, got ids=%v", ids)
	}
	if !ids["only-ch2"] || ids["ch_two::only-ch2"] {
		t.Fatalf("expected unique model 'only-ch2' emitted only as bare ID, got ids=%v", ids)
	}
	// Shared model across 2+ enabled channels must be `ch_one::shared-sonnet` & `ch_two::shared-sonnet` (NOT bare `shared-sonnet`)
	if !ids["ch_one::shared-sonnet"] || !ids["ch_two::shared-sonnet"] || ids["shared-sonnet"] {
		t.Fatalf("expected shared model emitted only as ch_one::shared-sonnet and ch_two::shared-sonnet, got ids=%v", ids)
	}
}

// TestCountTokensPropagatesDialectAndRouteErrors verifies Mandate Part 1.7:
//   - Real dialect/upstream errors and missing-route errors propagate in `CountTokens` (and HTTP `/input_tokens`)
//     instead of being swallowed into a fake `len/4` HTTP 200 estimate!
func TestCountTokensPropagatesDialectAndRouteErrors(t *testing.T) {
	ctx := context.Background()

	failingTokDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID:   "openai-responses",
		inboundPath: "/v1/responses",
		onCountTok: func(_ context.Context, _ *mgv1.CountUpstreamTokensRequest) (*mgv1.CountUpstreamTokensResponse, error) {
			return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("upstream input_tokens HTTP 401: invalid_api_key"))
		},
	})

	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-responses": failingTokDialect},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	_, _ = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "r-tok",
			ModelPattern: "gpt-5-codex",
			Enabled:      true,
			Targets:      []*mgv1.RouteTarget{{TargetId: "t1", DialectId: "openai-responses", UpstreamModel: "gpt-5-codex", Enabled: true}},
		},
	}))

	// 1. Upstream 401 error MUST propagate (never return fake EstimatedLocally=true!)
	_, err = gw.CountTokens(ctx, connect.NewRequest(&mgv1.CountTokensRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "gpt-5-codex",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hello world"}}}},
		},
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("expected CountTokens to propagate CodeUnauthenticated, got: %v", err)
	}

	// 2. Unmatched route MUST return CodeNotFound (never return fake EstimatedLocally=true!)
	_, err = gw.CountTokens(ctx, connect.NewRequest(&mgv1.CountTokensRequest{
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "ch_missing::gpt-5-codex",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "hello"}}}},
		},
	}))
	if err == nil || connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("expected CountTokens to return CodeNotFound on unmatched route, got: %v", err)
	}

	// 3. HTTP `/v3/llm-proxy/v1/responses/input_tokens` MUST return HTTP 401 (NOT HTTP 200 fake estimate!)
	rec := httptest.NewRecorder()
	httpReq := httptest.NewRequest(http.MethodPost, "/v3/llm-proxy/v1/responses/input_tokens", strings.NewReader(`{"model":"gpt-5-codex","input":"hello"}`))
	httpReq.Header.Set("Content-Type", "application/json")
	gw.ServeLLMProxyHTTP(rec, httpReq)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected HTTP 401 on failing upstream input_tokens, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestUnconfiguredTTFTDoesNotKillSlowFirstTokenStream(t *testing.T) {
	ctx := context.Background()
	slowDialect := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "openai-v1",
		onStream: func(sCtx context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			select {
			case <-time.After(120 * time.Millisecond):
			case <-sCtx.Done():
				return sCtx.Err()
			}
			if err := stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, Model: "deep-thinker"},
			}); err != nil {
				return err
			}
			if err := stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "thoughtful-answer"},
			}); err != nil {
				return err
			}
			return stream.Send(&mgv1.StreamUpstreamResponse{
				Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP, StopReason: mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN},
			})
		},
	})

	gw, err := NewHandler(t.TempDir(), Options{
		DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": slowDialect},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()

	_, err = gw.UpsertRoute(ctx, connect.NewRequest(&mgv1.UpsertRouteRequest{
		Route: &mgv1.ModelRoute{
			RouteId:      "r-slow-thinker",
			ModelPattern: "ch_think::deep-thinker",
			Enabled:      true,
			Targets: []*mgv1.RouteTarget{{
				TargetId:      "t-think",
				DialectId:     "openai-v1",
				UpstreamModel: "deep-thinker",
				TtftTimeoutMs: 0, // Unconfigured: must NOT apply any default TTFT kill!
				Enabled:       true,
			}},
		},
	}))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Unconfigured TTFT (`TtftTimeoutMs == 0` on both route target and request) waits cleanly without killing slow first token.
	genRes, err := gw.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		TtftTimeoutMs: 0,
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "ch_think::deep-thinker",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "think"}}}},
		},
	}))
	if err != nil {
		t.Fatalf("expected unconfigured TTFT stream to succeed without watchdog kill, got: %v", err)
	}
	if len(genRes.Msg.GetMessage().GetBlocks()) == 0 || genRes.Msg.GetMessage().GetBlocks()[0].GetText() != "thoughtful-answer" {
		t.Fatalf("unexpected response blocks: %+v", genRes.Msg.GetMessage())
	}

	// 2. Explicit `TtftTimeoutMs: 35` on the request DOES engage the watchdog and aborts the 120ms first-token wait.
	_, err = gw.Generate(ctx, connect.NewRequest(&mgv1.GenerateRequest{
		TtftTimeoutMs: 35,
		Request: &mgv1.CanonicalGenerateRequest{
			Model:    "ch_think::deep-thinker",
			Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER, Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "think-fast"}}}},
		},
	}))
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "ttft") {
		t.Fatalf("expected explicit TtftTimeoutMs=35 to trigger TTFT timeout error, got: %v", err)
	}
}
