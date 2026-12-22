package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/config"
)

// Automatic retry settings (L79): one global policy plus whole-policy overrides per channel × model, stored in the
// gateway's own config (model-gateway.json `retrySettings`) with a version that goes up on every change. The gateway
// keeps the compiled form (regexes compiled once) keyed by that version, so a change applies to the next request.

const (
	maxRetryIntervalMs    = 600_000
	maxRetryMultiplier    = 10.0
	maxRetryRulesPerList  = 50
	maxRetryRuleValueLen  = 500
	defaultRetryInitialMs = 1_000
	defaultRetryMaxMs     = 30_000
	defaultRetryFactor    = 2.0

	retryBackoffExponential = "exponential"
	retryBackoffFixed       = "fixed"

	retryRuleStatus   = "http_status"
	retryRuleCode     = "error_code"
	retryRuleContains = "message_contains"
	retryRuleRegex    = "message_regex"
)

type persistedRetryRule struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
}

type persistedRetryPolicy struct {
	MaxRetries              uint32               `json:"maxRetries"`
	BackoffMode             string               `json:"backoffMode"`
	InitialIntervalMs       uint32               `json:"initialIntervalMs"`
	Multiplier              float64              `json:"multiplier,omitempty"`
	MaxIntervalMs           uint32               `json:"maxIntervalMs"`
	AlwaysRetry             []persistedRetryRule `json:"alwaysRetry,omitempty"`
	NeverRetry              []persistedRetryRule `json:"neverRetry,omitempty"`
	RetryAfterStreamStarted bool                 `json:"retryAfterStreamStarted,omitempty"`
}

type persistedRetryOverride struct {
	ChannelID string               `json:"channelId"`
	ModelID   string               `json:"modelId"`
	Policy    persistedRetryPolicy `json:"policy"`
}

type persistedRetrySettings struct {
	Version uint64 `json:"version,omitempty"`
	// nil = never configured: the default policy (no retries — today's behaviour).
	Global          *persistedRetryPolicy    `json:"global,omitempty"`
	Overrides       []persistedRetryOverride `json:"overrides,omitempty"`
	UpdatedAtUnixMs int64                    `json:"updatedAtUnixMs,omitempty"`
}

// defaultRetryPolicy is the global policy until the user sets one: no gateway retries (agents retry on their own), the
// backoff values only show what a first retry count would use.
func defaultRetryPolicy() persistedRetryPolicy {
	return persistedRetryPolicy{
		BackoffMode:       retryBackoffExponential,
		InitialIntervalMs: defaultRetryInitialMs,
		Multiplier:        defaultRetryFactor,
		MaxIntervalMs:     defaultRetryMaxMs,
	}
}

func (s persistedRetrySettings) globalPolicy() persistedRetryPolicy {
	if s.Global != nil {
		return *s.Global
	}
	return defaultRetryPolicy()
}

func retryOverrideKey(channelID, modelID string) string { return channelID + "\x00" + modelID }

// ---------------------------------------------------------------------------------------------------------------------
// proto ⇄ persisted, with the save-time validation

var errRetryVersionMismatch = errors.New("重试设置已被改动，请刷新后再改 / retry settings changed meanwhile; reload and try again")

func retryRuleKindToPersisted(k mgv1.RetryRuleKind) string {
	switch k {
	case mgv1.RetryRuleKind_RETRY_RULE_KIND_HTTP_STATUS:
		return retryRuleStatus
	case mgv1.RetryRuleKind_RETRY_RULE_KIND_ERROR_CODE:
		return retryRuleCode
	case mgv1.RetryRuleKind_RETRY_RULE_KIND_MESSAGE_CONTAINS:
		return retryRuleContains
	case mgv1.RetryRuleKind_RETRY_RULE_KIND_MESSAGE_REGEX:
		return retryRuleRegex
	}
	return ""
}

func retryRuleKindToProto(k string) mgv1.RetryRuleKind {
	switch k {
	case retryRuleStatus:
		return mgv1.RetryRuleKind_RETRY_RULE_KIND_HTTP_STATUS
	case retryRuleCode:
		return mgv1.RetryRuleKind_RETRY_RULE_KIND_ERROR_CODE
	case retryRuleContains:
		return mgv1.RetryRuleKind_RETRY_RULE_KIND_MESSAGE_CONTAINS
	case retryRuleRegex:
		return mgv1.RetryRuleKind_RETRY_RULE_KIND_MESSAGE_REGEX
	}
	return mgv1.RetryRuleKind_RETRY_RULE_KIND_UNSPECIFIED
}

// retryPolicyFromProto checks a policy as the user saves it and returns what is stored. Every error names the section
// and the rule number and says why, in Chinese and English.
func retryPolicyFromProto(p *mgv1.RetryPolicy) (persistedRetryPolicy, error) {
	if p == nil {
		return persistedRetryPolicy{}, errors.New("缺少重试策略 / retry policy is required")
	}
	out := persistedRetryPolicy{
		MaxRetries:              p.GetMaxRetries(),
		InitialIntervalMs:       p.GetInitialIntervalMs(),
		Multiplier:              p.GetBackoffMultiplier(),
		MaxIntervalMs:           p.GetMaxIntervalMs(),
		RetryAfterStreamStarted: p.GetRetryAfterStreamStarted(),
	}
	switch p.GetBackoffMode() {
	case mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_EXPONENTIAL:
		out.BackoffMode = retryBackoffExponential
	case mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_FIXED:
		out.BackoffMode = retryBackoffFixed
		out.Multiplier = 0
	default:
		return persistedRetryPolicy{}, errors.New("未选退避方式 / backoff mode is required (exponential or fixed)")
	}
	var rules [2][]persistedRetryRule
	for i, list := range [2][]*mgv1.RetryRule{p.GetAlwaysRetry(), p.GetNeverRetry()} {
		section := retrySectionName(i == 0)
		if len(list) > maxRetryRulesPerList {
			return persistedRetryPolicy{}, fmt.Errorf("「%s」最多 %d 条 / %s: at most %d rules", section.zh, maxRetryRulesPerList, section.en, maxRetryRulesPerList)
		}
		for j, r := range list {
			pr := persistedRetryRule{Kind: retryRuleKindToPersisted(r.GetKind()), Value: strings.TrimSpace(r.GetValue())}
			if pr.Kind == retryRuleContains || pr.Kind == retryRuleRegex {
				// Spaces can be part of what is matched: only an all-space value counts as empty.
				if strings.TrimSpace(r.GetValue()) != "" {
					pr.Value = r.GetValue()
				}
			}
			rules[i] = append(rules[i], pr)
			if _, err := compileRetryRule(pr); err != nil {
				return persistedRetryPolicy{}, fmt.Errorf("「%s」第 %d 条：%s / %s rule %d: %s", section.zh, j+1, err.zh, section.en, j+1, err.en)
			}
		}
	}
	out.AlwaysRetry, out.NeverRetry = rules[0], rules[1]
	if err := validateRetryNumbers(out); err != nil {
		return persistedRetryPolicy{}, err
	}
	return out, nil
}

func validateRetryNumbers(p persistedRetryPolicy) error {
	if p.InitialIntervalMs > maxRetryIntervalMs {
		return fmt.Errorf("间隔要在 0–%d ms 之间（现在是 %d） / interval must be 0–%d ms (got %d)", maxRetryIntervalMs, p.InitialIntervalMs, maxRetryIntervalMs, p.InitialIntervalMs)
	}
	if p.MaxIntervalMs < 1 || p.MaxIntervalMs > maxRetryIntervalMs || p.MaxIntervalMs < p.InitialIntervalMs {
		return fmt.Errorf("上限要在 1–%d ms 之间且不小于间隔（现在是 %d） / max interval must be 1–%d ms and not below the interval (got %d)",
			maxRetryIntervalMs, p.MaxIntervalMs, maxRetryIntervalMs, p.MaxIntervalMs)
	}
	if p.BackoffMode == retryBackoffExponential && (math.IsNaN(p.Multiplier) || p.Multiplier < 1 || p.Multiplier > maxRetryMultiplier) {
		return fmt.Errorf("倍数要在 1–%g 之间（现在是 %g） / multiplier must be 1–%g (got %g)", maxRetryMultiplier, p.Multiplier, maxRetryMultiplier, p.Multiplier)
	}
	return nil
}

type bilingualText struct{ zh, en string }

func retrySectionName(always bool) bilingualText {
	if always {
		return bilingualText{zh: "一定重试", en: "always-retry"}
	}
	return bilingualText{zh: "不重试", en: "never-retry"}
}

type retryRuleError struct{ zh, en string }

func (e *retryRuleError) Error() string { return e.zh + " / " + e.en }

func retryPolicyToProto(p persistedRetryPolicy) *mgv1.RetryPolicy {
	out := &mgv1.RetryPolicy{
		MaxRetries:              p.MaxRetries,
		InitialIntervalMs:       p.InitialIntervalMs,
		BackoffMultiplier:       p.Multiplier,
		MaxIntervalMs:           p.MaxIntervalMs,
		RetryAfterStreamStarted: p.RetryAfterStreamStarted,
		BackoffMode:             mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_EXPONENTIAL,
	}
	if p.BackoffMode == retryBackoffFixed {
		out.BackoffMode = mgv1.RetryBackoffMode_RETRY_BACKOFF_MODE_FIXED
	}
	for _, r := range p.AlwaysRetry {
		out.AlwaysRetry = append(out.AlwaysRetry, &mgv1.RetryRule{Kind: retryRuleKindToProto(r.Kind), Value: r.Value})
	}
	for _, r := range p.NeverRetry {
		out.NeverRetry = append(out.NeverRetry, &mgv1.RetryRule{Kind: retryRuleKindToProto(r.Kind), Value: r.Value})
	}
	return out
}

func retrySettingsToProto(s persistedRetrySettings) *mgv1.RetrySettings {
	out := &mgv1.RetrySettings{
		Version:         s.Version,
		Global:          retryPolicyToProto(s.globalPolicy()),
		UpdatedAtUnixMs: s.UpdatedAtUnixMs,
	}
	for _, o := range s.Overrides {
		out.Overrides = append(out.Overrides, &mgv1.RetryPolicyOverride{
			ChannelId: o.ChannelID,
			ModelId:   o.ModelID,
			Policy:    retryPolicyToProto(o.Policy),
		})
	}
	return out
}

// ---------------------------------------------------------------------------------------------------------------------
// compiled form

// retryRule is one compiled rule.
type retryRule struct {
	kind   string
	value  string
	status int
	lower  string
	re     *regexp.Regexp
}

func compileRetryRule(r persistedRetryRule) (retryRule, *retryRuleError) {
	out := retryRule{kind: r.Kind, value: r.Value}
	if strings.TrimSpace(r.Value) == "" {
		return out, &retryRuleError{zh: "值不能为空", en: "value is empty"}
	}
	if utf8.RuneCountInString(r.Value) > maxRetryRuleValueLen {
		return out, &retryRuleError{zh: fmt.Sprintf("值最长 %d 字", maxRetryRuleValueLen), en: fmt.Sprintf("value is longer than %d characters", maxRetryRuleValueLen)}
	}
	switch r.Kind {
	case retryRuleStatus:
		n, err := strconv.Atoi(strings.TrimSpace(r.Value))
		if err != nil || n < 100 || n > 599 {
			return out, &retryRuleError{
				zh: fmt.Sprintf("状态码要是 100–599 的整数（现在是 %q）", r.Value),
				en: fmt.Sprintf("HTTP status must be an integer 100–599 (got %q)", r.Value),
			}
		}
		out.status = n
	case retryRuleCode, retryRuleContains:
		out.lower = strings.ToLower(strings.TrimSpace(r.Value))
		if r.Kind == retryRuleContains {
			out.lower = strings.ToLower(r.Value)
		}
	case retryRuleRegex:
		re, err := regexp.Compile(r.Value)
		if err != nil {
			return out, &retryRuleError{
				zh: fmt.Sprintf("正则无效 `%s`：%v", r.Value, err),
				en: fmt.Sprintf("invalid regex `%s`: %v", r.Value, err),
			}
		}
		out.re = re
	default:
		return out, &retryRuleError{zh: "未知的规则类别", en: "unknown rule kind"}
	}
	return out, nil
}

// String is the rule as a log line shows it.
func (r retryRule) String() string {
	switch r.kind {
	case retryRuleStatus:
		return "status " + strconv.Itoa(r.status)
	case retryRuleCode:
		return "code " + r.value
	case retryRuleContains:
		return fmt.Sprintf("contains %q", r.value)
	case retryRuleRegex:
		return "regex " + r.value
	}
	return r.kind + " " + r.value
}

func compileRetryPolicy(p persistedRetryPolicy, scope string) *retryPolicy {
	out := &retryPolicy{
		scope:                   scope,
		maxRetries:              int(p.MaxRetries),
		fixed:                   p.BackoffMode == retryBackoffFixed,
		initial:                 time.Duration(p.InitialIntervalMs) * time.Millisecond,
		multiplier:              p.Multiplier,
		maxInterval:             time.Duration(p.MaxIntervalMs) * time.Millisecond,
		retryAfterStreamStarted: p.RetryAfterStreamStarted,
	}
	fail := func(err error) *retryPolicy {
		return &retryPolicy{scope: scope, invalid: err}
	}
	if err := validateRetryNumbers(p); err != nil {
		return fail(err)
	}
	for i, list := range [2][]persistedRetryRule{p.AlwaysRetry, p.NeverRetry} {
		section := retrySectionName(i == 0)
		for j, r := range list {
			cr, err := compileRetryRule(r)
			if err != nil {
				return fail(fmt.Errorf("「%s」第 %d 条：%s / %s rule %d: %s", section.zh, j+1, err.zh, section.en, j+1, err.en))
			}
			if i == 0 {
				out.alwaysRetry = append(out.alwaysRetry, cr)
			} else {
				out.neverRetry = append(out.neverRetry, cr)
			}
		}
	}
	return out
}

// compiledRetrySettings is the settings of one version, ready to decide with.
type compiledRetrySettings struct {
	version   uint64
	global    *retryPolicy
	overrides map[string]*retryPolicy
}

func compileRetrySettings(s persistedRetrySettings) *compiledRetrySettings {
	out := &compiledRetrySettings{
		version:   s.Version,
		global:    compileRetryPolicy(s.globalPolicy(), "global"),
		overrides: make(map[string]*retryPolicy, len(s.Overrides)),
	}
	for _, o := range s.Overrides {
		out.overrides[retryOverrideKey(o.ChannelID, o.ModelID)] = compileRetryPolicy(o.Policy, o.ChannelID+"::"+o.ModelID)
	}
	return out
}

// retrySettingsCache holds the compiled settings of the version last seen in the store.
type retrySettingsCache struct {
	cur atomic.Pointer[compiledRetrySettings]
}

func (c *retrySettingsCache) get(s persistedRetrySettings) *compiledRetrySettings {
	if cs := c.cur.Load(); cs != nil && cs.version == s.Version {
		return cs
	}
	cs := compileRetrySettings(s)
	c.cur.Store(cs)
	return cs
}

// retryPolicyFor is the policy for one target: its channel × model override when there is one, else the global one.
// Targets of hand-made routes (no channel) always use the global policy.
func (h *Handler) retryPolicyFor(s persistedRetrySettings, t persistedTarget) *retryPolicy {
	cs := h.retryCache.get(s)
	if t.ChannelID != "" {
		if p, ok := cs.overrides[retryOverrideKey(t.ChannelID, t.UpstreamModel)]; ok {
			return p
		}
	}
	return cs.global
}

// pruneRetryOverrides drops overrides whose channel × model no longer exists (channel deleted, model taken out of the
// usable list), so no hidden setting comes back with the model. It bumps the version when anything went.
func pruneRetryOverrides(st *persistedState, nowMs int64) {
	if len(st.RetrySettings.Overrides) == 0 {
		return
	}
	live := make(map[string]bool)
	for _, ch := range st.Channels {
		for _, um := range ch.UsableModels {
			live[retryOverrideKey(ch.ChannelID, strings.TrimSpace(um.ModelID))] = true
		}
	}
	kept := st.RetrySettings.Overrides[:0:0]
	for _, o := range st.RetrySettings.Overrides {
		if live[retryOverrideKey(o.ChannelID, o.ModelID)] {
			kept = append(kept, o)
		}
	}
	if len(kept) != len(st.RetrySettings.Overrides) {
		st.RetrySettings.Overrides = kept
		st.RetrySettings.Version++
		st.RetrySettings.UpdatedAtUnixMs = nowMs
	}
}

// ---------------------------------------------------------------------------------------------------------------------
// RPC

// UpdateRetrySettings changes the global policy, or sets / clears one channel × model override (L79).
func (h *Handler) UpdateRetrySettings(
	_ context.Context,
	req *connect.Request[mgv1.UpdateRetrySettingsRequest],
) (*connect.Response[mgv1.UpdateRetrySettingsResponse], error) {
	msg := req.Msg
	var mutate func(cur *persistedState) error
	switch c := msg.GetChange().(type) {
	case *mgv1.UpdateRetrySettingsRequest_Global:
		pol, err := retryPolicyFromProto(c.Global)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		mutate = func(cur *persistedState) error {
			cur.RetrySettings.Global = &pol
			return nil
		}
	case *mgv1.UpdateRetrySettingsRequest_SetOverride:
		chID := strings.TrimSpace(c.SetOverride.GetChannelId())
		modelID := strings.TrimSpace(c.SetOverride.GetModelId())
		if chID == "" || modelID == "" {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("覆盖要指定渠道和模型 / an override needs channel_id and model_id"))
		}
		pol, err := retryPolicyFromProto(c.SetOverride.GetPolicy())
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, err)
		}
		mutate = func(cur *persistedState) error {
			if !channelHasUsableModel(*cur, chID, modelID) {
				return connect.NewError(connect.CodeNotFound, fmt.Errorf("渠道 %q 没有可用模型 %q / channel %q has no usable model %q", chID, modelID, chID, modelID))
			}
			o := persistedRetryOverride{ChannelID: chID, ModelID: modelID, Policy: pol}
			// Copy before writing: the stored value's slices are shared with readers.
			next := slices.Clone(cur.RetrySettings.Overrides)
			idx := slices.IndexFunc(next, func(x persistedRetryOverride) bool { return x.ChannelID == chID && x.ModelID == modelID })
			if idx >= 0 {
				next[idx] = o
			} else {
				next = append(next, o)
			}
			cur.RetrySettings.Overrides = next
			return nil
		}
	case *mgv1.UpdateRetrySettingsRequest_ClearOverride:
		chID := strings.TrimSpace(c.ClearOverride.GetChannelId())
		modelID := strings.TrimSpace(c.ClearOverride.GetModelId())
		mutate = func(cur *persistedState) error {
			kept := cur.RetrySettings.Overrides[:0:0]
			for _, o := range cur.RetrySettings.Overrides {
				if o.ChannelID != chID || o.ModelID != modelID {
					kept = append(kept, o)
				}
			}
			cur.RetrySettings.Overrides = kept
			return nil
		}
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("没有要改的内容 / change is required (global, set_override or clear_override)"))
	}

	expected := msg.GetExpectedVersion()
	nowMs := time.Now().UnixMilli()
	saved, rev, err := h.store.Update(0, func(cur persistedState) (persistedState, error) {
		if expected != 0 && cur.RetrySettings.Version != expected {
			return cur, errRetryVersionMismatch
		}
		if err := mutate(&cur); err != nil {
			return cur, err
		}
		cur.RetrySettings.Version++
		cur.RetrySettings.UpdatedAtUnixMs = nowMs
		return cur, nil
	})
	if err != nil {
		var ce *connect.Error
		switch {
		case errors.As(err, &ce):
			return nil, ce
		case errors.Is(err, errRetryVersionMismatch), errors.Is(err, config.ErrRevisionMismatch):
			return nil, connect.NewError(connect.CodeAborted, err)
		}
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	h.bumpRev(rev)
	return connect.NewResponse(&mgv1.UpdateRetrySettingsResponse{
		Resource: h.resMeta(),
		Settings: retrySettingsToProto(saved.RetrySettings),
	}), nil
}

func channelHasUsableModel(st persistedState, channelID, modelID string) bool {
	for _, ch := range st.Channels {
		if ch.ChannelID != channelID {
			continue
		}
		for _, um := range ch.UsableModels {
			if strings.TrimSpace(um.ModelID) == modelID {
				return true
			}
		}
	}
	return false
}
