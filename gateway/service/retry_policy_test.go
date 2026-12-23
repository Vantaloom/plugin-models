package service

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/llmwire"
)

// L79 automatic retry settings: rules, order, override vs global, backoff, stream-started, breaker and failover.

// fastRetries is a policy with n same-target retries and (almost) no waiting.
func fastRetries(n uint32) *mgv1.RetryPolicy {
	return &mgv1.RetryPolicy{
		MaxRetries:        n,
		BackoffMode:       mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_EXPONENTIAL,
		InitialIntervalMs: 1,
		BackoffMultiplier: 1,
		MaxIntervalMs:     5,
	}
}

func retryRuleOf(kind mgv1.RetryRuleKind, value string) *mgv1.RetryRule {
	return &mgv1.RetryRule{Kind: kind, Value: value}
}

const (
	ruleStatus   = mgv1.RetryRuleKind_RETRY_RULE_KIND_HTTP_STATUS
	ruleCode     = mgv1.RetryRuleKind_RETRY_RULE_KIND_ERROR_CODE
	ruleContains = mgv1.RetryRuleKind_RETRY_RULE_KIND_MESSAGE_CONTAINS
	ruleRegex    = mgv1.RetryRuleKind_RETRY_RULE_KIND_MESSAGE_REGEX
)

func setGlobalRetry(t *testing.T, gw *Handler, p *mgv1.RetryPolicy) *mgv1.RetrySettings {
	t.Helper()
	res, err := gw.UpdateRetrySettings(context.Background(), connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_Global{Global: p},
	}))
	if err != nil {
		t.Fatalf("set global retry policy: %v", err)
	}
	return res.Msg.GetSettings()
}

func compiledPolicy(t *testing.T, p *mgv1.RetryPolicy) *retryPolicy {
	t.Helper()
	pp, err := retryPolicyFromProto(p)
	if err != nil {
		t.Fatalf("policy rejected: %v", err)
	}
	cp := compileRetryPolicy(pp, "test")
	if cp.invalid != nil {
		t.Fatalf("policy did not compile: %v", cp.invalid)
	}
	return cp
}

func textRequest(model string) *connect.Request[mgv1.GenerateRequest] {
	return connect.NewRequest(&mgv1.GenerateRequest{Request: &mgv1.CanonicalGenerateRequest{
		Model: model,
		Messages: []*mgv1.CanonicalMessage{{Role: mgv1.CanonicalRole_CANONICAL_ROLE_USER,
			Blocks: []*mgv1.CanonicalContentBlock{{Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT, Text: "x"}}}},
	}})
}

// The failures as the dialects report them (through the llmwire helpers), read back the way the orchestrator does.
var (
	failHTTP400 = llmwire.FailureFromDialectError(llmwire.HTTPErrorUpstreamError(400,
		`{"error":{"type":"invalid_request_error","code":"bad_param","message":"Unsupported parameter: foo"}}`, 0), false)
	failHTTP422 = llmwire.FailureFromDialectError(llmwire.HTTPErrorUpstreamError(422,
		`{"error":{"type":"invalid_request_error","message":"Unprocessable"}}`, 0), false)
	failHTTP500 = llmwire.FailureFromDialectError(llmwire.HTTPErrorUpstreamError(500,
		`{"error":{"type":"server_error","message":"Internal failure, Upstream Request Failed"}}`, 0), false)
	failInBody = llmwire.FailureFromDialectError(llmwire.InBodyUpstreamError("api_error", "upstream_timeout", "The upstream request failed", false), false)
)

func reasonOf(f llmwire.UpstreamFailure) string { return f.Message }

func TestRetryRulesHitAndMiss(t *testing.T) {
	type check struct {
		name    string
		failure llmwire.UpstreamFailure
		retry   bool // same-target retry
		rule    string
	}
	cases := []struct {
		name   string
		always []*mgv1.RetryRule
		never  []*mgv1.RetryRule
		checks []check
	}{
		{
			name:  "status: the upstream's own status, not the agent's",
			never: []*mgv1.RetryRule{retryRuleOf(ruleStatus, "422")},
			checks: []check{
				{name: "422 hits (the agent gets 400)", failure: failHTTP422, rule: "never-retry status 422"},
				{name: "500 misses → default class retries", failure: failHTTP500, retry: true},
			},
		},
		{
			name:  "status 200 = every error in a 200 body",
			never: []*mgv1.RetryRule{retryRuleOf(ruleStatus, "200")},
			checks: []check{
				{name: "in-body hits", failure: failInBody, rule: "never-retry status 200"},
				{name: "HTTP 500 misses", failure: failHTTP500, retry: true},
			},
		},
		{
			name:  "error code: error.type and error.code, word for word, any case",
			never: []*mgv1.RetryRule{retryRuleOf(ruleCode, "UPSTREAM_TIMEOUT"), retryRuleOf(ruleCode, "server_error")},
			checks: []check{
				{name: "in-body error.code hits", failure: failInBody, rule: "never-retry code UPSTREAM_TIMEOUT"},
				{name: "HTTP error.type hits", failure: failHTTP500, rule: "never-retry code server_error"},
			},
		},
		{
			name:  "error code miss",
			never: []*mgv1.RetryRule{retryRuleOf(ruleCode, "rate_limit_exceeded"), retryRuleOf(ruleCode, "server")},
			checks: []check{
				{name: "no partial word match", failure: failHTTP500, retry: true},
			},
		},
		{
			name:  "message contains, any case",
			never: []*mgv1.RetryRule{retryRuleOf(ruleContains, "upstream request failed")},
			checks: []check{
				{name: "HTTP 500 hits", failure: failHTTP500, rule: `never-retry contains "upstream request failed"`},
				{name: "in-body hits", failure: failInBody, rule: `never-retry contains "upstream request failed"`},
				{name: "400 misses (its class: no retry)", failure: failHTTP400},
			},
		},
		{
			name:  "message regex on the upstream's own words",
			never: []*mgv1.RetryRule{retryRuleOf(ruleRegex, `^Internal failure`)},
			checks: []check{
				{name: "anchored on the upstream message hits", failure: failHTTP500, rule: "never-retry regex ^Internal failure"},
				{name: "in-body misses", failure: failInBody, retry: true},
			},
		},
		{
			name:  "message regex on the readable sentence",
			never: []*mgv1.RetryRule{retryRuleOf(ruleRegex, `upstream HTTP 5\d\d`)},
			checks: []check{
				{name: "hits", failure: failHTTP500, rule: `never-retry regex upstream HTTP 5\d\d`},
				{name: "misses 400", failure: failHTTP400},
			},
		},
		{
			name:   "always-retry makes a request error retryable",
			always: []*mgv1.RetryRule{retryRuleOf(ruleContains, "unsupported parameter")},
			checks: []check{
				{name: "400 hits", failure: failHTTP400, retry: true, rule: `always-retry contains "unsupported parameter"`},
				{name: "422 misses", failure: failHTTP422},
			},
		},
		{
			name:   "always-retry beats never-retry",
			always: []*mgv1.RetryRule{retryRuleOf(ruleContains, "upstream request failed")},
			never:  []*mgv1.RetryRule{retryRuleOf(ruleStatus, "500"), retryRuleOf(ruleStatus, "200")},
			checks: []check{
				{name: "500 with the always text retries", failure: failHTTP500, retry: true, rule: `always-retry contains "upstream request failed"`},
				{name: "in-body with the always text retries", failure: failInBody, retry: true, rule: `always-retry contains "upstream request failed"`},
			},
		},
	}
	for _, tc := range cases {
		pol := fastRetries(2)
		pol.AlwaysRetry, pol.NeverRetry = tc.always, tc.never
		p := compiledPolicy(t, pol)
		for _, c := range tc.checks {
			d := p.decide(attemptFailure{failure: c.failure, reason: reasonOf(c.failure), hasNextCandidate: false})
			if d.retrySameTarget != c.retry || d.rule != c.rule {
				t.Errorf("%s / %s: retry=%v rule=%q, want retry=%v rule=%q", tc.name, c.name, d.retrySameTarget, d.rule, c.retry, c.rule)
			}
			if strings.HasPrefix(c.rule, "never-retry") {
				// A never-retry hit does not move to another target either.
				d2 := p.decide(attemptFailure{failure: c.failure, reason: reasonOf(c.failure), hasNextCandidate: true})
				if d2.failover || d2.retrySameTarget {
					t.Errorf("%s / %s: never-retry hit must stop, got %+v", tc.name, c.name, d2)
				}
			}
		}
	}
}

func TestRetryClassDefaultsWithoutRules(t *testing.T) {
	p := compiledPolicy(t, fastRetries(1))
	// Request error: no retry, no failover.
	if d := p.decide(attemptFailure{failure: failHTTP400, hasNextCandidate: true}); d.retrySameTarget || d.failover || d.countsForBreaker {
		t.Fatalf("400: %+v", d)
	}
	// Auth: no same-target retry, but another target.
	auth := llmwire.FailureFromDialectError(llmwire.HTTPErrorUpstreamError(401, `{"error":{"type":"authentication_error","message":"bad key"}}`, 0), false)
	if d := p.decide(attemptFailure{failure: auth, hasNextCandidate: true}); d.retrySameTarget || !d.failover || !d.countsForBreaker {
		t.Fatalf("401: %+v", d)
	}
	// Server error: retry until the count is used up, then fail over.
	if d := p.decide(attemptFailure{failure: failHTTP500, hasNextCandidate: true}); !d.retrySameTarget {
		t.Fatalf("500 first: %+v", d)
	}
	if d := p.decide(attemptFailure{failure: failHTTP500, sameTargetRetries: 1, hasNextCandidate: true}); d.retrySameTarget || !d.failover {
		t.Fatalf("500 after the retries: %+v", d)
	}
	// The zero policy is the behaviour before L79.
	var zero retryPolicy
	if d := zero.decide(attemptFailure{failure: failHTTP500, hasNextCandidate: true}); d.retrySameTarget || !d.failover {
		t.Fatalf("zero policy: %+v", d)
	}
}

func TestRetryBackoffDurationsAndRetryAfter(t *testing.T) {
	exp := compiledPolicy(t, &mgv1.RetryPolicy{
		MaxRetries: 5, BackoffMode: mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_EXPONENTIAL,
		InitialIntervalMs: 100, BackoffMultiplier: 2, MaxIntervalMs: 350,
	})
	for n, want := range []time.Duration{100, 200, 350, 350} {
		if got := exp.backoff(n); got != want*time.Millisecond {
			t.Errorf("exponential retry %d: %s, want %s", n+1, got, want*time.Millisecond)
		}
	}
	fixed := compiledPolicy(t, &mgv1.RetryPolicy{
		MaxRetries: 5, BackoffMode: mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_FIXED, InitialIntervalMs: 250, MaxIntervalMs: 1000,
	})
	for n := range 4 {
		if got := fixed.backoff(n); got != 250*time.Millisecond {
			t.Errorf("fixed retry %d: %s", n+1, got)
		}
	}
	rate := llmwire.FailureFromDialectError(llmwire.HTTPErrorUpstreamError(429, `{"error":{"type":"rate_limit_error","message":"slow down"}}`, 300), false)
	// Retry-After longer than the backoff: wait what the upstream asked.
	if d := exp.decide(attemptFailure{failure: rate, retryAfterMs: 300}); !d.retrySameTarget || d.wait != 300*time.Millisecond {
		t.Fatalf("Retry-After 300ms: %+v", d)
	}
	// Shorter: the backoff.
	if d := exp.decide(attemptFailure{failure: rate, retryAfterMs: 50, sameTargetRetries: 1}); d.wait != 200*time.Millisecond {
		t.Fatalf("Retry-After 50ms: %+v", d)
	}
	// Over the cap: no waiting on this target — the next one, or stop.
	if d := exp.decide(attemptFailure{failure: rate, retryAfterMs: 2000, hasNextCandidate: true}); d.retrySameTarget || !d.failover || !strings.Contains(d.note, "Retry-After") {
		t.Fatalf("Retry-After over the cap with a sibling: %+v", d)
	}
	if d := exp.decide(attemptFailure{failure: rate, retryAfterMs: 2000}); d.retrySameTarget || d.failover {
		t.Fatalf("Retry-After over the cap alone: %+v", d)
	}
}

func TestRetryBudgetsAndStop(t *testing.T) {
	for _, n := range []uint32{0, 3, 8} {
		gw, hits := channelGateway(t, 0)
		setGlobalRetry(t, gw, fastRetries(n))
		_, err := gw.Generate(t.Context(), textRequest("ch_a::m1"))
		if err == nil || hits["m1"].Load() != int32(n+1) || hits["m2"].Load() != 0 {
			t.Fatalf("budget %d, got %d requests", n, hits["m1"].Load())
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	timer := time.AfterFunc(10*time.Millisecond, cancel)
	defer timer.Stop()
	if err := sleepCtx(ctx, time.Minute); err != context.Canceled {
		t.Fatalf("stop: %v", err)
	}
}

func TestRetryThousand(t *testing.T) {
	gw, _ := channelGateway(t, 0)
	setGlobalRetry(t, gw, fastRetries(1000))
	override := fastRetries(1001)
	override.BackoffMultiplier = 10
	override.InitialIntervalMs = 0
	_, err := gw.UpdateRetrySettings(t.Context(), connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_SetOverride{SetOverride: &mgv1.RetryPolicyOverride{ChannelId: "ch_a", ModelId: "m1", Policy: override}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	state, _ := gw.store.Get()
	for model, limit := range map[string]int{"m1": 1001, "m2": 1000} {
		policy := gw.retryPolicyFor(state.RetrySettings, persistedTarget{ChannelID: "ch_a", UpstreamModel: model})
		for i := 0; i <= limit; i++ {
			d := policy.decide(attemptFailure{failure: llmwire.UpstreamFailure{HTTPStatus: 500}, sameTargetRetries: i})
			if d.retrySameTarget != (i < limit) || d.wait < 0 {
				t.Fatalf("%s retry %d: %+v", model, i, d)
			}
		}
	}
}

func TestRetrySettingsRejectBadPoliciesAtSave(t *testing.T) {
	gw, err := NewHandler(t.TempDir(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer gw.Close()
	before := setGlobalRetry(t, gw, fastRetries(1)).GetVersion()

	badRegex := fastRetries(1)
	badRegex.NeverRetry = []*mgv1.RetryRule{retryRuleOf(ruleStatus, "400"), retryRuleOf(ruleRegex, "(abc")}
	bad := map[string]*mgv1.RetryPolicy{
		"「不重试」第 2 条：正则无效 `(abc`": badRegex,
	}
	badStatus := fastRetries(1)
	badStatus.AlwaysRetry = []*mgv1.RetryRule{retryRuleOf(ruleStatus, "abc")}
	bad["「一定重试」第 1 条：状态码要是 100–599 的整数"] = badStatus
	empty := fastRetries(1)
	empty.NeverRetry = []*mgv1.RetryRule{retryRuleOf(ruleContains, "   ")}
	bad["「不重试」第 1 条：值不能为空"] = empty
	noFactor := fastRetries(1)
	noFactor.BackoffMultiplier = 0
	bad["倍数要在 1–10 之间"] = noFactor
	capBelow := fastRetries(1)
	capBelow.InitialIntervalMs, capBelow.MaxIntervalMs = 1000, 500
	bad["上限要在 1–600000 ms 之间且不小于间隔"] = capBelow
	noMode := fastRetries(1)
	noMode.BackoffMode = mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_UNSPECIFIED
	bad["未选退避方式"] = noMode

	for want, p := range bad {
		_, err := gw.UpdateRetrySettings(context.Background(), connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
			Change: &mgv1.UpdateRetrySettingsRequest_Global{Global: p},
		}))
		if connect.CodeOf(err) != connect.CodeInvalidArgument || !strings.Contains(err.Error(), want) {
			t.Errorf("want InvalidArgument containing %q, got %v", want, err)
		}
	}
	_, err = gw.UpdateRetrySettings(context.Background(), connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_Global{Global: badRegex},
	}))
	if !strings.Contains(err.Error(), "never-retry rule 2: invalid regex `(abc`: error parsing regexp: missing closing )") {
		t.Errorf("English half of the regex error: %v", err)
	}
	st, _ := gw.store.Get()
	if st.RetrySettings.Version != before || st.RetrySettings.Global.MaxRetries != 1 {
		t.Fatalf("a rejected policy must change nothing: %+v", st.RetrySettings)
	}
	// Optimistic lock: a stale expected version is refused.
	_, err = gw.UpdateRetrySettings(context.Background(), connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		ExpectedVersion: before + 5,
		Change:          &mgv1.UpdateRetrySettingsRequest_Global{Global: fastRetries(2)},
	}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("stale version: %v", err)
	}
}

// channelGateway: one openai-v1 channel "ch_a" with models m1 and m2; every request fails with a retryable in-body
// server error until `okAfter` attempts of that model have failed (0 = never succeeds).
func channelGateway(t *testing.T, okAfter int32) (*Handler, map[string]*atomic.Int32) {
	return channelGatewayWithDelay(t, okAfter, 0)
}

func TestRetryAfterLongerThanCapShowsAction(t *testing.T) {
	gw, hits := channelGatewayWithDelay(t, 0, 60000)
	p := fastRetries(8)
	p.MaxIntervalMs = 30000
	setGlobalRetry(t, gw, p)
	_, err := gw.Generate(t.Context(), textRequest("ch_a::m1"))
	if err == nil || !strings.Contains(err.Error(), "60000 ms") || !strings.Contains(err.Error(), "30s") || !strings.Contains(err.Error(), "try again") || hits["m1"].Load() != 1 {
		t.Fatalf("missing wait and cap: %v", err)
	}
}

func channelGatewayWithDelay(t *testing.T, okAfter int32, delay uint32) (*Handler, map[string]*atomic.Int32) {
	t.Helper()
	hits := map[string]*atomic.Int32{"m1": {}, "m2": {}}
	d := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "openai-v1",
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			n := hits[req.GetTarget().GetUpstreamModel()].Add(1)
			if okAfter > 0 && n > okAfter {
				_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "ok"}})
				_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "ok"}})
				return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP}})
			}
			upErr := llmwire.InBodyUpstreamError("server_error", "", "try again", false)
			upErr.RetryAfterMs = delay
			return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: upErr})
		},
	})
	gw, err := NewHandler(t.TempDir(), Options{DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": d}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	if _, err := gw.UpsertModelChannel(context.Background(), connect.NewRequest(&mgv1.UpsertModelChannelRequest{Channel: &mgv1.ModelChannel{
		ChannelId: "ch_a", Name: "A", DialectId: "openai-v1", RawBaseUrl: "https://a.example/v1", Enabled: true,
		UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "m1"}, {ModelId: "m2"}},
	}})); err != nil {
		t.Fatal(err)
	}
	return gw, hits
}

func TestRetryOverrideBeatsGlobalAndFollowsTheChannel(t *testing.T) {
	ctx := context.Background()
	gw, hits := channelGateway(t, 0)
	setGlobalRetry(t, gw, fastRetries(1))
	res, err := gw.UpdateRetrySettings(ctx, connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_SetOverride{SetOverride: &mgv1.RetryPolicyOverride{
			ChannelId: "ch_a", ModelId: "m1", Policy: fastRetries(3),
		}},
	}))
	if err != nil {
		t.Fatal(err)
	}
	v := res.Msg.GetSettings().GetVersion()

	_, err = gw.Generate(ctx, textRequest("ch_a::m1"))
	if err == nil || hits["m1"].Load() != 4 || !strings.Contains(err.Error(), "共尝试 4 次，重试 3 次 / 4 attempts, 3 retries") {
		t.Fatalf("override (3 retries): err=%v hits=%d", err, hits["m1"].Load())
	}
	_, err = gw.Generate(ctx, textRequest("ch_a::m2"))
	if err == nil || hits["m2"].Load() != 2 {
		t.Fatalf("global (1 retry) for the other model: err=%v hits=%d", err, hits["m2"].Load())
	}

	// The channel list carries the settings.
	list, err := gw.ListModelChannels(ctx, connect.NewRequest(&mgv1.ListModelChannelsRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	rs := list.Msg.GetRetrySettings()
	if rs.GetVersion() != v || rs.GetGlobal().GetMaxRetries() != 1 || len(rs.GetOverrides()) != 1 || rs.GetOverrides()[0].GetPolicy().GetMaxRetries() != 3 {
		t.Fatalf("listed retry settings: %+v", rs)
	}

	// An override for a model the channel does not have is refused.
	_, err = gw.UpdateRetrySettings(ctx, connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_SetOverride{SetOverride: &mgv1.RetryPolicyOverride{ChannelId: "ch_a", ModelId: "nope", Policy: fastRetries(1)}},
	}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("override for a missing model: %v", err)
	}

	// Taking m1 out of the usable models takes its override with it.
	if _, err := gw.UpsertModelChannel(ctx, connect.NewRequest(&mgv1.UpsertModelChannelRequest{Channel: &mgv1.ModelChannel{
		ChannelId: "ch_a", Name: "A", DialectId: "openai-v1", RawBaseUrl: "https://a.example/v1", Enabled: true,
		UsableModels: []*mgv1.ChannelUsableModel{{ModelId: "m2"}},
	}})); err != nil {
		t.Fatal(err)
	}
	st, _ := gw.store.Get()
	if len(st.RetrySettings.Overrides) != 0 || st.RetrySettings.Version != v+1 {
		t.Fatalf("override must go with the model: %+v", st.RetrySettings)
	}

	// Clearing an override returns the model to the global policy.
	if _, err := gw.UpdateRetrySettings(ctx, connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_SetOverride{SetOverride: &mgv1.RetryPolicyOverride{ChannelId: "ch_a", ModelId: "m2", Policy: fastRetries(0)}},
	})); err != nil {
		t.Fatal(err)
	}
	hits["m2"].Store(0)
	_, _ = gw.Generate(ctx, textRequest("ch_a::m2"))
	if hits["m2"].Load() != 1 {
		t.Fatalf("override with 0 retries: hits=%d", hits["m2"].Load())
	}
	if _, err := gw.UpdateRetrySettings(ctx, connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_ClearOverride{ClearOverride: &mgv1.ChannelModelRef{ChannelId: "ch_a", ModelId: "m2"}},
	})); err != nil {
		t.Fatal(err)
	}
	hits["m2"].Store(0)
	_, _ = gw.Generate(ctx, textRequest("ch_a::m2"))
	if hits["m2"].Load() != 2 {
		t.Fatalf("after clearing: hits=%d, want the global's 2", hits["m2"].Load())
	}

	// Deleting the channel removes whatever override is left.
	if _, err := gw.UpdateRetrySettings(ctx, connect.NewRequest(&mgv1.UpdateRetrySettingsRequest{
		Change: &mgv1.UpdateRetrySettingsRequest_SetOverride{SetOverride: &mgv1.RetryPolicyOverride{ChannelId: "ch_a", ModelId: "m2", Policy: fastRetries(2)}},
	})); err != nil {
		t.Fatal(err)
	}
	if _, err := gw.DeleteModelChannel(ctx, connect.NewRequest(&mgv1.DeleteModelChannelRequest{ChannelId: "ch_a"})); err != nil {
		t.Fatal(err)
	}
	st, _ = gw.store.Get()
	if len(st.RetrySettings.Overrides) != 0 {
		t.Fatalf("override must go with the channel: %+v", st.RetrySettings)
	}
}

func TestRetryAfterStreamStartedOnlyWhenEnabled(t *testing.T) {
	for _, tc := range []struct {
		name       string
		enabled    bool
		toolCall   bool
		whitespace bool
		wantHits   int32
		wantError  bool
	}{
		{name: "off: the partial answer ends with the error", enabled: false, wantHits: 1, wantError: true},
		{name: "on: the retry is appended", enabled: true, wantHits: 2},
		{name: "on, but a tool call went out: no retry", enabled: true, toolCall: true, wantHits: 1, wantError: true},
		{name: "a relay sent a space before response.failed", whitespace: true, wantHits: 2},
	} {
		var hits atomic.Int32
		d := startDialectTestClient(t, &syntheticDialectServer{
			dialectID: "openai-v1",
			onStream: func(_ context.Context, _ *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
				n := hits.Add(1)
				_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "m"}})
				if n == 1 {
					if tc.whitespace {
						_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: " "}})
					} else if tc.toolCall {
						_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, ToolCallId: "c1", ToolName: "f"}})
					} else {
						_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "part-"}})
					}
					return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: llmwire.InBodyUpstreamError("server_error", "", "boom", true)})
				}
				if tc.whitespace {
					_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "\t"}})
				}
				_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "full"}})
				return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP}})
			},
		})
		gw, err := NewHandler(t.TempDir(), Options{DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": d}})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = gw.UpsertRoute(context.Background(), connect.NewRequest(&mgv1.UpsertRouteRequest{Route: &mgv1.ModelRoute{
			RouteId: "r", ModelPattern: "m", Enabled: true,
			Targets: []*mgv1.RouteTarget{{TargetId: "t", DialectId: "openai-v1", UpstreamModel: "m", Enabled: true}},
		}}))
		pol := fastRetries(2)
		pol.RetryAfterStreamStarted = tc.enabled
		setGlobalRetry(t, gw, pol)

		var starts int
		var text strings.Builder
		_, err = gw.executeRoutedStream(context.Background(), "", 0, textRequest("m").Msg.GetRequest(), func(ch *mgv1.CanonicalStreamChunk, _ generateExecutionMeta) error {
			if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START {
				starts++
			}
			text.WriteString(ch.GetTextDelta())
			return nil
		})
		_ = gw.Close()
		if hits.Load() != tc.wantHits || (err != nil) != tc.wantError || starts != 1 {
			t.Fatalf("%s: hits=%d err=%v starts=%d", tc.name, hits.Load(), err, starts)
		}
		if tc.whitespace && text.String() != "\tfull" {
			t.Fatalf("leading whitespace from the wrong attempt: %q", text.String())
		}
		if tc.enabled && !tc.toolCall && text.String() != "part-full" {
			t.Fatalf("%s: text %q, want the retry appended", tc.name, text.String())
		}
		if tc.wantError && !strings.Contains(err.Error(), "boom") {
			t.Fatalf("%s: error %v", tc.name, err)
		}
	}
}

// twoTargetGateway: route "m" with target t1 (fails with `fail`) at priority 1 and t2 at priority 2 (fails too when
// t2Fails, else answers).
func twoTargetGateway(t *testing.T, fail func() *mgv1.DialectUpstreamError, t2Fails bool) (*Handler, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var t1, t2 atomic.Int32
	d := startDialectTestClient(t, &syntheticDialectServer{
		dialectID: "openai-v1",
		onStream: func(_ context.Context, req *mgv1.StreamUpstreamRequest, stream *connect.ServerStream[mgv1.StreamUpstreamResponse]) error {
			if strings.Contains(req.GetTarget().GetBaseUrl(), "one") {
				t1.Add(1)
				return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: fail()})
			}
			t2.Add(1)
			if t2Fails {
				return stream.Send(&mgv1.StreamUpstreamResponse{UpstreamError: fail()})
			}
			_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START, MessageId: "ok"}})
			_ = stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA, TextDelta: "ok"}})
			return stream.Send(&mgv1.StreamUpstreamResponse{Chunk: &mgv1.CanonicalStreamChunk{Kind: mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP}})
		},
	})
	gw, err := NewHandler(t.TempDir(), Options{DirectDialects: map[string]model_gatewayv1connect.LlmDialectServiceClient{"openai-v1": d}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = gw.Close() })
	_, _ = gw.UpsertRoute(context.Background(), connect.NewRequest(&mgv1.UpsertRouteRequest{Route: &mgv1.ModelRoute{
		RouteId: "r", ModelPattern: "m", Enabled: true,
		Targets: []*mgv1.RouteTarget{
			{TargetId: "t1", DialectId: "openai-v1", BaseUrl: "https://one.example", UpstreamModel: "m", Priority: 1, Enabled: true},
			{TargetId: "t2", DialectId: "openai-v1", BaseUrl: "https://two.example", UpstreamModel: "m", Priority: 2, Enabled: true},
		},
	}}))
	return gw, &t1, &t2
}

func serverFailure() *mgv1.DialectUpstreamError {
	return llmwire.InBodyUpstreamError("server_error", "", "try again", false)
}

func TestRetriesWorkWithTheBreakerAndFailover(t *testing.T) {
	ctx := context.Background()

	// Retries come first; when the failures open t1's circuit (3 in a row, t2 usable) the rest are skipped.
	gw, t1, t2 := twoTargetGateway(t, serverFailure, false)
	setGlobalRetry(t, gw, fastRetries(5))
	res, err := gw.Generate(ctx, textRequest("m"))
	if err != nil || t1.Load() != CircuitFailureThreshold || t2.Load() != 1 || res.Msg.GetResolvedTargetId() != "t2" {
		t.Fatalf("breaker cuts the retries short: err=%v t1=%d t2=%d", err, t1.Load(), t2.Load())
	}
	if snap := gw.trackerFor("r", "t1").snapshot("t1", time.Now().UnixMilli()); !snap.GetCircuitOpen() {
		t.Fatalf("t1's circuit should be open: %+v", snap)
	}
	totals, _ := gw.Ledger().Snapshot()
	if totals.GetRetries() != CircuitFailureThreshold-1 || totals.GetFailed() != CircuitFailureThreshold || totals.GetSucceeded() != 1 {
		t.Fatalf("ledger: %+v", totals)
	}

	// Both fail, 1 retry each: retry, move, retry — the error counts all of it.
	gw2, a1, a2 := twoTargetGateway(t, serverFailure, true)
	setGlobalRetry(t, gw2, fastRetries(1))
	_, err = gw2.Generate(ctx, textRequest("m"))
	if err == nil || a1.Load() != 2 || a2.Load() != 2 ||
		!strings.Contains(err.Error(), "try again（共尝试 4 次，重试 2 次，换目标 1 次 / 4 attempts, 2 retries, 1 failover）") {
		t.Fatalf("retry then failover: err=%v t1=%d t2=%d", err, a1.Load(), a2.Load())
	}

	// A never-retry hit neither retries nor moves on: the upstream's error, as it was.
	gw3, b1, b2 := twoTargetGateway(t, serverFailure, false)
	p := fastRetries(3)
	p.NeverRetry = []*mgv1.RetryRule{retryRuleOf(ruleCode, "server_error")}
	setGlobalRetry(t, gw3, p)
	_, err = gw3.Generate(ctx, textRequest("m"))
	if err == nil || b1.Load() != 1 || b2.Load() != 0 || strings.Contains(err.Error(), "共尝试") || !strings.Contains(err.Error(), "try again") {
		t.Fatalf("never-retry: err=%v t1=%d t2=%d", err, b1.Load(), b2.Load())
	}

	// A single-target route never opens its circuit: every configured retry is used, waits included.
	single, _, hits := failingGateway(t, "openai-v1", "/v1/chat/completions", serverFailure, 0)
	setGlobalRetry(t, single, &mgv1.RetryPolicy{
		MaxRetries: 4, BackoffMode: mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_FIXED, InitialIntervalMs: 20, MaxIntervalMs: 20,
	})
	start := time.Now()
	_, err = single.Generate(ctx, textRequest("flaky"))
	if err == nil || hits.Load() != 5 || !strings.Contains(err.Error(), "共尝试 5 次，重试 4 次 / 5 attempts, 4 retries") {
		t.Fatalf("single target: err=%v hits=%d", err, hits.Load())
	}
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("4 fixed waits of 20ms took only %s", elapsed)
	}
	if snap := single.trackerFor("r-flaky", "t1").snapshot("t1", time.Now().UnixMilli()); snap.GetCircuitOpen() || snap.GetConsecutiveFailures() != 5 {
		t.Fatalf("single target circuit: %+v", snap)
	}
}

func TestInvalidStoredPolicyStopsLoudly(t *testing.T) {
	p := compileRetryPolicy(persistedRetryPolicy{
		MaxRetries: 2, BackoffMode: retryBackoffFixed, InitialIntervalMs: 1, MaxIntervalMs: 1,
		NeverRetry: []persistedRetryRule{{Kind: retryRuleRegex, Value: "(oops"}},
	}, "global")
	if p.invalid == nil || !strings.Contains(p.invalid.Error(), "正则无效") {
		t.Fatalf("hand-edited bad regex must not compile: %+v", p)
	}
	if d := p.decide(attemptFailure{failure: failHTTP500, hasNextCandidate: true}); d.retrySameTarget || d.failover || !strings.Contains(d.note, "retry settings invalid") {
		t.Fatalf("invalid policy: %+v", d)
	}
}
