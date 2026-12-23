package service

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	"connectrpc.com/connect"

	"vantaloom.dev/sdk/go/llmwire"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/textclip"
)

// retryPolicy decides what happens after an upstream attempt failed (L79): retry the same target, move to the next
// one, or stop. One compiled policy per scope — the global one, or a channel × model override (retry_settings.go). The
// zero value is the behaviour before L79: no same-target retry, another target on the route is tried when the class
// allows it, and nothing is retried or moved once output has reached the client.
type retryPolicy struct {
	// "global" or "<channel>::<model>", for logs.
	scope string
	// How many times the same target is tried again before moving on (0 = never).
	maxRetries int
	// Fixed interval instead of exponential backoff.
	fixed       bool
	initial     time.Duration
	multiplier  float64
	maxInterval time.Duration
	// Checked first: any hit makes the failure retryable (and movable to another target), whatever its class.
	alwaysRetry []retryRule
	// Checked second: any hit stops right here — no retry, no other target; the upstream's error goes to the agent.
	neverRetry []retryRule
	// Retry even after output reached the client (the retry's output is appended to what was sent).
	retryAfterStreamStarted bool
	// The stored policy did not compile (a hand-edited config): nothing is retried and the error says why.
	invalid error
}

// attemptFailure is one failed attempt as the policy sees it.
type attemptFailure struct {
	failure llmwire.UpstreamFailure
	// The readable reason the agent would get (the gateway's whole sentence), also matched by message rules.
	reason       string
	retryAfterMs uint32
	// How many retries of this target already happened for this request.
	sameTargetRetries int
	hasNextCandidate  bool
	// Output that already reached the client held a tool call (only looked at when the stream started).
	emittedToolCall bool
}

// failureDecision is what the policy decided for one failed attempt.
type failureDecision struct {
	retrySameTarget  bool
	failover         bool
	countsForBreaker bool
	wait             time.Duration
	// The rule that decided, for the log ("always-retry status 400").
	rule string
	// Why there is no retry when that is not obvious from the class, for the log.
	note              string
	retryAfterOverCap time.Duration
}

// decide is the single retry / failover / breaker decision. Order (L79 做法 §2): stream already started → the
// always-retry rules → the never-retry rules → the L76 default class. Whether the failure counts against the target's
// circuit depends on the class only.
func (p *retryPolicy) decide(a attemptFailure) failureDecision {
	f := a.failure
	if f.Code == codeDialectOff {
		return failureDecision{failover: a.hasNextCandidate, note: "the protocol plugin is off"}
	}
	info := llmwire.ClassifyUpstreamFailure(f).Info()
	d := failureDecision{countsForBreaker: info.CountsForBreaker}
	if p.invalid != nil {
		d.note = "retry settings invalid: " + p.invalid.Error()
		return d
	}
	if f.StreamStarted {
		if !p.retryAfterStreamStarted {
			d.note = "output already reached the client"
			return d
		}
		if a.emittedToolCall {
			d.note = "a tool call already reached the client"
			return d
		}
	}
	retryable, failover := info.Retryable, info.Failover
	if r, ok := matchRetryRules(p.alwaysRetry, f, a.reason); ok {
		d.rule = "always-retry " + r.String()
		retryable, failover = true, true
	} else if r, ok := matchRetryRules(p.neverRetry, f, a.reason); ok {
		d.rule = "never-retry " + r.String()
		return d
	}
	if retryable && a.sameTargetRetries < p.maxRetries {
		wait := p.backoff(a.sameTargetRetries)
		ra := time.Duration(a.retryAfterMs) * time.Millisecond
		if p.maxInterval > 0 && ra > p.maxInterval {
			d.retryAfterOverCap = ra
			d.note = fmt.Sprintf("Retry-After %s is over the %s cap", ra, p.maxInterval)
		} else {
			d.retrySameTarget = true
			// Spread concurrent retries without extending the configured maximum
			// or shortening the server's requested minimum. Fixed waits stay exact.
			if !p.fixed && wait >= time.Second {
				wait -= time.Duration(rand.Int64N(int64(wait / 5)))
			}
			d.wait = max(wait, ra)
			return d
		}
	}
	d.failover = failover && a.hasNextCandidate
	return d
}

// backoff is the wait before retry number n+1 of a target (n retries already done): exponential initial × multiplier^n
// or the fixed interval, never above the cap.
func (p *retryPolicy) backoff(n int) time.Duration {
	wait := p.initial
	if !p.fixed && n > 0 && wait > 0 {
		f := float64(p.initial) * math.Pow(max(1, p.multiplier), float64(n))
		if f >= float64(math.MaxInt64) {
			wait = time.Duration(math.MaxInt64)
		} else {
			wait = time.Duration(f)
		}
	}
	if p.maxInterval > 0 && wait > p.maxInterval {
		wait = p.maxInterval
	}
	return wait
}

// matchRetryRules is the first rule that matches the failure (rules of one list are alternatives).
func matchRetryRules(rules []retryRule, f llmwire.UpstreamFailure, reason string) (retryRule, bool) {
	for _, r := range rules {
		if r.matches(f, reason) {
			return r, true
		}
	}
	return retryRule{}, false
}

func (r retryRule) matches(f llmwire.UpstreamFailure, reason string) bool {
	switch r.kind {
	case retryRuleStatus:
		return f.HTTPStatus != 0 && f.HTTPStatus == r.status
	case retryRuleCode:
		for _, c := range f.CodeTokens() {
			if strings.EqualFold(c, r.lower) {
				return true
			}
		}
		return false
	case retryRuleContains, retryRuleRegex:
		for _, text := range []string{f.UpstreamMessage, f.Message, reason} {
			if text == "" {
				continue
			}
			if r.kind == retryRuleContains && strings.Contains(strings.ToLower(text), r.lower) {
				return true
			}
			if r.kind == retryRuleRegex && r.re != nil && r.re.MatchString(text) {
				return true
			}
		}
	}
	return false
}

// Only aggregate counts are used in the final error. Do not retain a
// potentially large upstream error body for every retry.
type attemptLog struct{ attempts, retries int }

func (l *attemptLog) add(_ string, _ llmwire.FailureClass, _ string, retry bool) {
	l.attempts++
	if retry {
		l.retries++
	}
}
func (l *attemptLog) count() int { return l.attempts }
func (l *attemptLog) describe(last string) string {
	n, retries := l.attempts, l.retries
	if n <= 1 {
		return last
	}
	failovers := n - 1 - retries
	zh := fmt.Sprintf("共尝试 %d 次", n)
	en := fmt.Sprintf("%d attempts", n)
	if retries > 0 {
		zh += fmt.Sprintf("，重试 %d 次", retries)
		en += ", " + plural(retries, "retry", "retries")
	}
	if failovers > 0 {
		zh += fmt.Sprintf("，换目标 %d 次", failovers)
		en += ", " + plural(failovers, "failover", "failovers")
	}
	return fmt.Sprintf("%s（%s / %s）", last, zh, en)
}

const maxLoggedReason = 240

// logFailedAttempt writes one line per failed upstream attempt (the kernel keeps plugin stderr): where, which attempt,
// what the upstream said, which rule decided and what happens next.
func logFailedAttempt(routeID, targetID, scope string, attempt int, class llmwire.FailureClass, f llmwire.UpstreamFailure, d failureDecision, reason string) {
	next := "stop"
	switch {
	case d.retrySameTarget:
		next = fmt.Sprintf("retry same target in %s", d.wait)
	case d.failover:
		next = "fail over to the next target"
	}
	var extra []string
	if f.StreamStarted {
		extra = append(extra, "after output started")
	}
	if d.rule != "" {
		extra = append(extra, "rule: "+d.rule)
	}
	if d.note != "" {
		extra = append(extra, d.note)
	}
	detail := ""
	if len(extra) > 0 {
		detail = " (" + strings.Join(extra, "; ") + ")"
	}
	log.Printf("[model-gateway] %s / %s attempt %d failed: class=%s status=%d codes=%s policy=%s → %s%s: %s",
		routeID, targetID, attempt, class, f.HTTPStatus, strings.Join(f.CodeTokens(), ","), scope, next, detail, textclip.Clip(reason, maxLoggedReason))
}

func plural(n int, one, many string) string {
	if n == 1 {
		return "1 " + one
	}
	return fmt.Sprintf("%d %s", n, many)
}

// upstreamFailureError is what the routing core returns when the upstream failed. The class decides the status an
// agent gets on /v3/llm-proxy and the shape of the error body (writeProxyError).
type upstreamFailureError struct {
	class    llmwire.FailureClass
	status   int
	message  string
	attempts int
}

func (e *upstreamFailureError) Error() string { return e.message }

// newUpstreamFailureError wraps the failure in the connect code that matches its class.
func newUpstreamFailureError(f llmwire.UpstreamFailure, message string, attempts int) error {
	class := llmwire.ClassifyUpstreamFailure(f)
	status := f.StatusFor()
	if isConfigurationFailure(message) {
		status = 424
	}
	ufe := &upstreamFailureError{class: class, status: status, message: message, attempts: attempts}
	code := connect.CodeUnavailable
	switch class {
	case llmwire.FailureInvalidRequest, llmwire.FailureContextOverflow:
		code = connect.CodeInvalidArgument
	case llmwire.FailureAuth:
		code = connect.CodeUnauthenticated
		if status == 403 {
			code = connect.CodePermissionDenied
		}
	case llmwire.FailureNotFound:
		code = connect.CodeNotFound
	case llmwire.FailureQuota, llmwire.FailureRateLimit:
		code = connect.CodeResourceExhausted
	}
	return connect.NewError(code, ufe)
}

// isConfigurationFailure: failures a retry cannot fix (the upstream host does not resolve, the outbound proxy cannot
// be resolved, the protocol plugin is off). These keep HTTP 424 so an agent stops instead of retrying.
func isConfigurationFailure(msg string) bool {
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "no such host") || strings.Contains(lower, "enotfound") || strings.Contains(lower, "outbound proxy") ||
		strings.Contains(lower, dialectOffPhrase)
}

// codeDialectOff: no enabled plugin speaks the target's protocol. That says nothing about the target's health.
const (
	codeDialectOff   = "dialect_plugin_off"
	dialectOffPhrase = "no enabled plugin speaks"
)

// dialectCallError names the protocol whose plugin is off when that is why the call failed.
func dialectCallError(dialectID string, err error) error {
	if !plugin.IsCapabilityUnavailable(err) {
		return err
	}
	return connect.NewError(connect.CodeFailedPrecondition, errors.New(dialectOffMessage(dialectID)))
}

func dialectOffMessage(dialectID string) string {
	return fmt.Sprintf("没有启用支持 %s 协议的插件 / %s the %s protocol", dialectID, dialectOffPhrase, dialectID)
}

func asUpstreamFailure(err error) (*upstreamFailureError, bool) {
	var ufe *upstreamFailureError
	if errors.As(err, &ufe) {
		return ufe, true
	}
	return nil, false
}

// sleepCtx waits d or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
