package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
	"vantaloom.dev/sdk/go/plugin"
)

func isSubstantiveDelta(ch *mgv1.CanonicalStreamChunk) bool {
	switch ch.GetKind() {
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
		return strings.TrimSpace(ch.GetTextDelta()) != ""
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
		return strings.TrimSpace(ch.GetThinkingDelta()) != ""
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START,
		mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA,
		mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA,
		mgv1.StreamChunkKind_STREAM_CHUNK_KIND_AUDIO_DELTA,
		mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING,
		mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION,
		mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM,
		mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
		return true
	default:
		return false
	}
}

func (h *Handler) buildDialectTarget(
	ctx context.Context,
	routeID string,
	tCfg persistedTarget,
	fallbackModel string,
) (*mgv1.DialectUpstreamTarget, error) {
	proxyURL, pErr := h.resolveOutboundProxyURL(ctx, tCfg.ProxyID)
	if pErr != nil {
		return nil, &outboundProxyError{err: pErr}
	}
	apiKey, err := h.resolveSecret(ctx, tCfg.CredentialID)
	if err != nil {
		return nil, err
	}
	var backupKeys []string
	for _, bcID := range tCfg.BackupCredentialIDs {
		bk, bErr := h.resolveSecret(ctx, bcID)
		if bErr != nil {
			return nil, bErr
		}
		if strings.TrimSpace(bk) != "" {
			backupKeys = append(backupKeys, bk)
		}
	}
	upModel := tCfg.UpstreamModel
	if upModel == "" {
		upModel = fallbackModel
	}
	// What the model catalog says this model does not accept: the dialect leaves it out from the first request on
	// (llmwire.LearnedQuirks.WithModelTraits) instead of learning it from a 400.
	traits := h.catalog.match(upModel).GetTraits()
	if tCfg.RejectsNativeTools && !traits.GetRejectsNativeTools() {
		// The user said this model has no tool calling: the dialect sends tools as text from the first request.
		if traits == nil {
			traits = &mgv1.UpstreamModelTraits{}
		} else {
			traits = proto.CloneOf(traits)
		}
		traits.RejectsNativeTools = true
	}
	var turnState string
	if ts, ok := h.turnStates.Load(routeID + "::" + tCfg.TargetID); ok {
		turnState, _ = ts.(string)
	}
	return &mgv1.DialectUpstreamTarget{
		DialectId:             tCfg.DialectID,
		BaseUrl:               tCfg.BaseURL,
		UpstreamModel:         upModel,
		ApiKey:                apiKey,
		AuthHeader:            tCfg.AuthHeader,
		AuthPrefix:            tCfg.AuthPrefix,
		ExtraHeaders:          tCfg.ExtraHeaders,
		TransportMode:         tCfg.TransportMode,
		VendorHint:            tCfg.VendorHint,
		CodexMode:             tCfg.CodexMode,
		BackupApiKeys:         backupKeys,
		TurnStateToken:        turnState,
		RouteId:               routeID,
		OutboundProxyUrl:      proxyURL,
		EnableNativeWebSearch: tCfg.EnableNativeWebSearch,
		EnableNativeImageGen:  tCfg.EnableNativeImageGen,
		DisableStreaming:      tCfg.DisableStreaming || traits.GetRejectsStreaming(),
		ModelTraits:           traits,
	}, nil
}

type generateExecutionMeta struct {
	routeID         string
	targetID        string
	dialectID       string
	failoverAttempt uint32
	ttftMs          uint32
	totalMs         uint32
}

// executeRoutedStream is the single high-speed routing, TTFT hedging, cross-dialect failover, and accounting core.
// What happens after a failed attempt (retry the same target, move to the next one, count it against the target's
// circuit) is decided by the target's retry policy alone (L79: its channel × model override, else the global one);
// attemptLog counts the attempts so the final error says how many.
func (h *Handler) executeRoutedStream(
	ctx context.Context,
	explicitRouteID string,
	reqTtftTimeoutMs uint32,
	canon *mgv1.CanonicalGenerateRequest,
	emitChunk func(chunk *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error,
) (generateExecutionMeta, error) {
	if canon == nil || strings.TrimSpace(canon.GetModel()) == "" {
		return generateExecutionMeta{}, connect.NewError(connect.CodeInvalidArgument, errors.New("request.model is required"))
	}
	splice := &streamSplice{emit: withToolRestore(canon, emitChunk)}
	emitChunk = splice.emitChunk

	st, _ := h.store.Get()
	route, ok := h.matchRoute(st.Routes, strings.TrimSpace(explicitRouteID), canon.GetModel())
	if !ok {
		return generateExecutionMeta{}, connect.NewError(
			connect.CodeNotFound,
			fmt.Errorf("no enabled model route matches model %q", canon.GetModel()),
		)
	}

	candidates := h.selectOrderedTargets(route)
	if len(candidates) == 0 {
		return generateExecutionMeta{}, connect.NewError(
			connect.CodeFailedPrecondition,
			fmt.Errorf("route %q has no enabled targets", route.RouteID),
		)
	}

	overallStart := time.Now()
	var attempts attemptLog
	var lastErr error

	for attemptIdx := 0; attemptIdx < len(candidates); attemptIdx++ {
		cand := candidates[attemptIdx]
		hasNextCandidate := attemptIdx+1 < len(candidates)
		policy := h.retryPolicyFor(st.RetrySettings, cand.target)
		for retries := 0; ; retries++ {
			if ctx.Err() != nil {
				return generateExecutionMeta{}, connect.NewError(connect.CodeCanceled, ctx.Err())
			}
			res := h.runTargetAttempt(ctx, route, cand, uint32(attemptIdx), reqTtftTimeoutMs, canon, st, overallStart, emitChunk, retries > 0)
			if res.done {
				return res.meta, res.err
			}
			if res.setupErr != nil {
				if isOutboundProxyError(res.setupErr) {
					// Fail closed immediately on outbound proxy resolution failure — NEVER leak direct via fallback targets!
					return generateExecutionMeta{}, connect.NewError(connect.CodeFailedPrecondition, res.setupErr)
				}
				lastErr = res.setupErr
				nowMs := time.Now().UnixMilli()
				cand.tracker.recordFailure(nowMs, 0, res.setupErr.Error(), hasNextCandidate, h.routeHasOtherUsableTarget(route, cand.target.TargetID, nowMs))
				break
			}

			class := llmwire.ClassifyUpstreamFailure(res.failure)
			streamStarted := res.failure.StreamStarted
			decision := policy.decide(attemptFailure{
				failure:           res.failure,
				reason:            res.reason,
				retryAfterMs:      res.retryAfterMs,
				sameTargetRetries: retries,
				hasNextCandidate:  hasNextCandidate,
				emittedToolCall:   splice.sawToolCall,
			})
			attempts.add(cand.target.TargetID, class, res.reason, retries > 0)
			if !streamStarted {
				// A failure after output reached the client was noted and booked by runTargetAttempt (it never counts
				// against the target's circuit).
				now := time.Now()
				summary := failureSummary(ctx, canon, res.failure, res.reason, now)
				if decision.countsForBreaker {
					nowMs := now.UnixMilli()
					cand.tracker.recordFailure(nowMs, res.retryAfterMs, summary, decision.failover,
						h.routeHasOtherUsableTarget(route, cand.target.TargetID, nowMs))
					if decision.retrySameTarget && hasNextCandidate && cand.tracker.snapshot(cand.target.TargetID, nowMs).GetCircuitOpen() {
						// This failure opened the target's circuit: move on instead of using up the retries on it.
						decision.retrySameTarget, decision.wait, decision.failover = false, 0, true
						decision.note = "circuit opened"
					}
				} else {
					cand.tracker.noteFailure(summary)
				}
				h.ledger.Record(usageEventRecord{
					RouteID:   route.RouteID,
					TargetID:  cand.target.TargetID,
					DialectID: cand.target.DialectID,
					Model:     res.upstreamModel,
					Succeeded: false,
					Retry:     retries > 0,
				}, true)
			}
			logFailedAttempt(route.RouteID, cand.target.TargetID, policy.scope, attempts.count(), class, res.failure, decision, res.reason)

			message := attempts.describe(res.reason)
			if after := decision.retryAfterOverCap; after > 0 && !decision.failover {
				message = fmt.Sprintf("上游要求等待 %s，超过设定的 %s，本次已停止重试。可在模型渠道的自动重试中将等待间隔上限调到至少 %d ms。 / Retry-After %s exceeds the %s cap. To allow this retry, increase the channel retry interval cap to at least %d ms.\n%s", after, policy.maxInterval, after.Milliseconds(), after, policy.maxInterval, after.Milliseconds(), message)
			}
			if policy.invalid != nil {
				message += "（重试设置无效，未重试 / retry settings invalid, not retried: " + policy.invalid.Error() + "）"
			}
			lastErr = newUpstreamFailureError(res.failure, message, attempts.count())
			if streamStarted && res.err != nil && attempts.count() == 1 && policy.invalid == nil && decision.retryAfterOverCap == 0 {
				// The stream broke after output reached the client and nothing more is tried: the error as before L79.
				lastErr = res.err
			}
			if decision.retrySameTarget {
				if err := sleepCtx(ctx, decision.wait); err != nil {
					return generateExecutionMeta{}, connect.NewError(connect.CodeCanceled, err)
				}
				if streamStarted {
					splice.resume()
				}
				continue
			}
			if decision.failover {
				if streamStarted {
					splice.resume()
				}
				break
			}
			return generateExecutionMeta{}, lastErr
		}
	}

	if lastErr == nil {
		lastErr = connect.NewError(connect.CodeUnavailable, errors.New("all upstream route targets exhausted"))
	}
	return generateExecutionMeta{}, lastErr
}

// targetAttemptResult is how one attempt on one target ended.
type targetAttemptResult struct {
	// The request ended here: it succeeded, or it failed after output reached the client (err).
	done bool
	meta generateExecutionMeta
	err  error
	// Building the target failed (secret or outbound proxy) before anything was sent.
	setupErr error
	// The attempt failed: what the upstream said, for the policy. failure.StreamStarted says whether output had
	// already reached the client (then err is the error the request ends with when nothing more is tried).
	failure       llmwire.UpstreamFailure
	reason        string
	retryAfterMs  uint32
	upstreamModel string
}

// runTargetAttempt sends the request to one target once: TTFT watchdog, pre-commit buffering (so a failure before the
// first token stays invisible and can move to another target), accounting on success. retry says the attempt is a
// same-target retry (booked as such in the usage ledger).
func (h *Handler) runTargetAttempt(
	ctx context.Context,
	route persistedRoute,
	cand scoredTarget,
	attemptIdx uint32,
	reqTtftTimeoutMs uint32,
	canon *mgv1.CanonicalGenerateRequest,
	st persistedState,
	overallStart time.Time,
	emitChunk func(chunk *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error,
	retry bool,
) targetAttemptResult {
	tCfg := cand.target
	upTarget, secErr := h.buildDialectTarget(ctx, route.RouteID, tCfg, canon.GetModel())
	if secErr != nil {
		return targetAttemptResult{setupErr: secErr}
	}
	upModel := upTarget.GetUpstreamModel()

	ttftLimitMs := reqTtftTimeoutMs
	if ttftLimitMs == 0 {
		ttftLimitMs = tCfg.TtftTimeoutMs
	}

	attemptStart := time.Now()
	attemptCtx, attemptCancel := context.WithCancel(ctx)
	firstTokenCh := make(chan struct{})
	var ttftTimedOut atomic.Bool

	watchdogDone := make(chan struct{})
	if ttftLimitMs > 0 {
		go func(limit time.Duration) {
			defer close(watchdogDone)
			timer := time.NewTimer(limit)
			defer timer.Stop()
			select {
			case <-firstTokenCh:
			case <-attemptCtx.Done():
			case <-timer.C:
				ttftTimedOut.Store(true)
				attemptCancel()
			}
		}(time.Duration(ttftLimitMs) * time.Millisecond)
	} else {
		close(watchdogDone)
	}

	cand.tracker.mu.Lock()
	cand.tracker.totalRequests++
	cand.tracker.mu.Unlock()
	cand.tracker.inFlight.Add(1)

	committed := false
	var bufferedPreCommit []*mgv1.CanonicalStreamChunk
	latestUsage := &mgv1.CanonicalUsage{}
	var ttftUs uint64
	var ttftMs uint32
	var upErr *mgv1.DialectUpstreamError
	upErrAfterCommit := false

	effectiveReq := applyModelCapabilityOverrides(canon, st.ModelCapabilityOverrides, upModel, tCfg.ChannelID)
	if rawExtra := strings.TrimSpace(tCfg.ExtraBodyJSON); rawExtra != "" && strings.TrimSpace(effectiveReq.GetExtraBodyJson()) == "" {
		cp := proto.Clone(effectiveReq).(*mgv1.CanonicalGenerateRequest)
		cp.ExtraBodyJson = rawExtra
		effectiveReq = cp
	}

	meta := func() generateExecutionMeta {
		return generateExecutionMeta{
			routeID:         route.RouteID,
			targetID:        tCfg.TargetID,
			dialectID:       tCfg.DialectID,
			failoverAttempt: attemptIdx,
			ttftMs:          ttftMs,
		}
	}

	upStream, callErr := h.dialectClient(tCfg.DialectID).StreamUpstream(
		attemptCtx,
		connect.NewRequest(&mgv1.StreamUpstreamRequest{
			Target:  upTarget,
			Request: effectiveReq,
		}),
	)

	var streamErr error
	// streamErr came from handing a chunk to the client (it went away), not from the upstream: never retried.
	clientErr := false
	if callErr != nil {
		streamErr = callErr
	} else {
		for upStream.Receive() {
			msg := upStream.Msg()
			if e := msg.GetUpstreamError(); e != nil {
				upErr = e
				upErrAfterCommit = committed
				break
			}
			ch := msg.GetChunk()
			if ch == nil {
				continue
			}
			stampReasoningSource(ch, tCfg.DialectID, route.RouteID)
			if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA && ch.GetTurnStateToken() != "" {
				h.turnStates.Store(route.RouteID+"::"+tCfg.TargetID, ch.GetTurnStateToken())
			}
			if ch.GetKind() == mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE && ch.GetUsage() != nil {
				latestUsage = ch.GetUsage()
			}
			// Buffer pre-commit headers (`MESSAGE_START`, `METADATA`, initial `USAGE`) until first substantive token
			// arrives so pre-first-token failover stays 100% invisible without dropping initial usage!
			// Relays sometimes send a single space before response.failed. Keep
			// indentation for successful replies but don't expose failed attempts.
			if !committed && !isSubstantiveDelta(ch) && ch.GetKind() != mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP {
				bufferedPreCommit = append(bufferedPreCommit, ch)
				continue
			}
			if !committed {
				committed = true
				close(firstTokenCh)
				elapsed := time.Since(attemptStart)
				ttftUs = uint64(max(1, elapsed.Microseconds()))
				ttftMs = uint32(math.Round(float64(ttftUs) / 1000.0))
				cand.tracker.recordSuccess(float64(ttftUs) / 1000.0)
				for _, pre := range bufferedPreCommit {
					if dErr := emitChunk(pre, meta()); dErr != nil {
						streamErr, clientErr = dErr, true
						break
					}
				}
				bufferedPreCommit = nil
				if streamErr != nil {
					break
				}
			}
			if dErr := emitChunk(ch, meta()); dErr != nil {
				streamErr, clientErr = dErr, true
				break
			}
		}
		if streamErr == nil {
			streamErr = upStream.Err()
		}
		_ = upStream.Close()
	}

	if !committed {
		select {
		case <-firstTokenCh:
		default:
			close(firstTokenCh)
		}
	}
	attemptCancel()
	<-watchdogDone
	cand.tracker.inFlight.Add(-1)

	if ctx.Err() != nil {
		return targetAttemptResult{done: true, err: connect.NewError(connect.CodeCanceled, ctx.Err())}
	}

	if !committed {
		res := targetAttemptResult{upstreamModel: upModel}
		switch {
		case ttftTimedOut.Load():
			res.reason = fmt.Sprintf("首字超时 / TTFT exceeded %dms on target %s", ttftLimitMs, tCfg.TargetID)
			res.failure = llmwire.UpstreamFailure{Code: "ttft_timeout", Message: res.reason}
		case upErr != nil:
			res.reason = upstreamErrorReason(upErr)
			res.failure = llmwire.FailureFromDialectError(upErr, false)
			res.retryAfterMs = upErr.GetRetryAfterMs()
		case streamErr != nil && connect.CodeOf(streamErr) == connect.CodeInvalidArgument:
			// The dialect could not express the request for its upstream (a tool with no counterpart, a name collision,
			// previous_response_id on a stateless upstream…): the request's error, not the target's.
			res.reason = connectErrorMessage(streamErr)
			res.failure = llmwire.UpstreamFailure{HTTPStatus: 400, Code: "invalid_request", Message: res.reason}
		case plugin.IsCapabilityUnavailable(streamErr):
			res.reason = dialectOffMessage(tCfg.DialectID)
			res.failure = llmwire.UpstreamFailure{Code: codeDialectOff, Message: res.reason}
		case streamErr != nil:
			res.reason = streamErr.Error()
			res.failure = llmwire.UpstreamFailure{Code: "dialect_stream_error", Message: res.reason}
		default:
			res.reason = "上游没有输出就关闭了流 / upstream closed the stream without emitting tokens"
			res.failure = llmwire.UpstreamFailure{Code: "empty_stream", Message: res.reason}
		}
		return res
	}

	costMicro := (int64(latestUsage.GetInputTokens())*tCfg.InputCostMicroPer1K +
		int64(latestUsage.GetOutputTokens())*tCfg.OutputCostMicroPer1K) / 1000
	h.ledger.Record(usageEventRecord{
		RouteID:    route.RouteID,
		TargetID:   tCfg.TargetID,
		DialectID:  tCfg.DialectID,
		Model:      upModel,
		Succeeded:  streamErr == nil && upErr == nil,
		Failovers:  attemptIdx,
		Retry:      retry,
		TtftUs:     ttftUs,
		InputTok:   latestUsage.GetInputTokens(),
		OutputTok:  latestUsage.GetOutputTokens(),
		CacheRead:  latestUsage.GetCacheReadTokens(),
		CacheWrite: latestUsage.GetCacheWriteTokens(),
		ReasonTok:  latestUsage.GetReasoningTokens(),
		CostMicro:  costMicro,
	}, true)

	if upErr != nil && upErrAfterCommit {
		// Output already reached the client: the failure goes to the policy marked as such (by default nothing more is
		// tried), and never counts against the target's circuit.
		f := llmwire.FailureFromDialectError(upErr, true)
		reason := upstreamErrorReason(upErr)
		cand.tracker.noteFailure(failureSummary(ctx, canon, f, reason, time.Now()))
		return targetAttemptResult{failure: f, reason: reason, retryAfterMs: upErr.GetRetryAfterMs(), upstreamModel: upModel}
	}
	if streamErr != nil {
		if clientErr {
			return targetAttemptResult{done: true, err: streamErr}
		}
		// The upstream stream broke after output reached the client.
		reason := streamErr.Error()
		f := llmwire.UpstreamFailure{Code: "dialect_stream_error", Message: reason, StreamStarted: true}
		cand.tracker.noteFailure(failureSummary(ctx, canon, f, reason, time.Now()))
		return targetAttemptResult{err: streamErr, failure: f, reason: reason, upstreamModel: upModel}
	}
	m := meta()
	m.totalMs = uint32(time.Since(overallStart).Milliseconds())
	return targetAttemptResult{done: true, meta: m}
}

// upstreamErrorReason is the readable reason for a dialect's error: its message, with the code in front when the
// message does not already say it.
func upstreamErrorReason(e *mgv1.DialectUpstreamError) string {
	msg := strings.TrimSpace(e.GetMessage())
	code := strings.TrimSpace(e.GetCode())
	if code == "" || strings.HasPrefix(msg, code) || strings.Contains(msg, "("+code+")") {
		return msg
	}
	return code + ": " + msg
}

// stampReasoningSource marks reasoning chunks with the dialect and route that produced them, so an inbound encoder
// can seal opaque reasoning (signature / encrypted content) for replay to the same family only.
func stampReasoningSource(ch *mgv1.CanonicalStreamChunk, dialectID, routeID string) {
	switch ch.GetKind() {
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA, mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
		if ch.SourceDialectId == "" {
			ch.SourceDialectId = dialectID
		}
		if ch.SourceRouteId == "" {
			ch.SourceRouteId = routeID
		}
	}
}

func (h *Handler) StreamGenerate(
	ctx context.Context,
	req *connect.Request[mgv1.StreamGenerateRequest],
	stream *connect.ServerStream[mgv1.StreamGenerateResponse],
) error {
	_, err := h.executeRoutedStream(
		ctx,
		req.Msg.GetRouteId(),
		req.Msg.GetTtftTimeoutMs(),
		req.Msg.GetRequest(),
		func(chunk *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error {
			return stream.Send(&mgv1.StreamGenerateResponse{
				Chunk:             chunk,
				ResolvedRouteId:   meta.routeID,
				ResolvedTargetId:  meta.targetID,
				ResolvedDialectId: meta.dialectID,
				FailoverAttempt:   meta.failoverAttempt,
				TtftMs:            meta.ttftMs,
			})
		},
	)
	return err
}

type thinkBlockAcc struct {
	block      *mgv1.CanonicalContentBlock
	thinkBuf   strings.Builder
	summaryBuf strings.Builder
	sigBuf     strings.Builder
}

func (a *thinkBlockAcc) sync() {
	txt := a.thinkBuf.String()
	sum := a.summaryBuf.String()
	if txt == "" && sum != "" {
		txt = sum
	}
	a.block.Thinking = txt
	a.block.Signature = a.sigBuf.String()
	if sum != "" {
		a.block.SummaryTexts = []string{sum}
	}
}

type textBlockAcc struct {
	block       *mgv1.CanonicalContentBlock
	textBuf     strings.Builder
	annotations []json.RawMessage
}

func (a *textBlockAcc) sync() {
	a.block.Text = a.textBuf.String()
	if len(a.annotations) > 0 {
		if raw, err := json.Marshal(a.annotations); err == nil {
			a.block.CitationsJson = string(raw)
		}
	}
}

type refusalBlockAcc struct {
	block   *mgv1.CanonicalContentBlock
	textBuf strings.Builder
}

func (a *refusalBlockAcc) sync() {
	a.block.Text = a.textBuf.String()
}

type audioBlockAcc struct {
	block         *mgv1.CanonicalContentBlock
	dataBuf       strings.Builder
	transcriptBuf strings.Builder
}

func (a *audioBlockAcc) sync() {
	a.block.MediaUrl = a.dataBuf.String()
	a.block.Transcript = a.transcriptBuf.String()
}

type toolBlockAcc struct {
	block   *mgv1.CanonicalContentBlock
	argsBuf strings.Builder
}

func (a *toolBlockAcc) sync() {
	a.block.ArgumentsJson = a.argsBuf.String()
}

func (h *Handler) Generate(
	ctx context.Context,
	req *connect.Request[mgv1.GenerateRequest],
) (*connect.Response[mgv1.GenerateResponse], error) {
	var blocks []*mgv1.CanonicalContentBlock
	thinkByIdx := make(map[uint32]*thinkBlockAcc)
	textByIdx := make(map[uint32]*textBlockAcc)
	refusalByIdx := make(map[uint32]*refusalBlockAcc)
	toolsByIdx := make(map[uint32]*toolBlockAcc)
	toolsByID := make(map[string]*toolBlockAcc)

	var allThinks []*thinkBlockAcc
	var allTexts []*textBlockAcc
	var allRefusals []*refusalBlockAcc
	var allTools []*toolBlockAcc
	var lastText *textBlockAcc
	var audioAcc *audioBlockAcc

	usage := &mgv1.CanonicalUsage{}
	var responseID, msgPhase string
	stopReason := mgv1.CanonicalStopReason_CANONICAL_STOP_REASON_END_TURN

	closeThink := func() {
		for k, a := range thinkByIdx {
			a.sync()
			delete(thinkByIdx, k)
		}
	}
	closeText := func() {
		for k, a := range textByIdx {
			a.sync()
			delete(textByIdx, k)
		}
	}
	closeRefusal := func() {
		for k, a := range refusalByIdx {
			a.sync()
			delete(refusalByIdx, k)
		}
	}
	closeProse := func() {
		closeThink()
		closeText()
		closeRefusal()
	}

	meta, err := h.executeRoutedStream(
		ctx,
		req.Msg.GetRouteId(),
		req.Msg.GetTtftTimeoutMs(),
		req.Msg.GetRequest(),
		func(ch *mgv1.CanonicalStreamChunk, _ generateExecutionMeta) error {
			idx := ch.GetBlockIndex()
			switch ch.GetKind() {
			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
				if ch.GetResponseId() != "" {
					responseID = ch.GetResponseId()
				} else if ch.GetMessageId() != "" {
					responseID = ch.GetMessageId()
				}
				if ch.GetPhase() != "" {
					msgPhase = ch.GetPhase()
				}

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_THINKING_DELTA:
				closeText()
				closeRefusal()
				acc := thinkByIdx[idx]
				if acc == nil {
					acc = &thinkBlockAcc{
						block: &mgv1.CanonicalContentBlock{
							Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_THINKING,
							ItemId:          ch.GetItemId(),
							SourceDialectId: ch.GetSourceDialectId(),
							SourceRouteId:   ch.GetSourceRouteId(),
						},
					}
					blocks = append(blocks, acc.block)
					thinkByIdx[idx] = acc
					allThinks = append(allThinks, acc)
				}
				acc.thinkBuf.WriteString(ch.GetThinkingDelta())
				acc.summaryBuf.WriteString(ch.GetSummaryTextDelta())
				acc.sigBuf.WriteString(ch.GetSignatureDelta())
				if acc.block.ItemId == "" && ch.GetItemId() != "" {
					acc.block.ItemId = ch.GetItemId()
				}
				if acc.block.ReasoningDetailsJson == "" && ch.GetExtraContentJson() != "" {
					acc.block.ReasoningDetailsJson = ch.GetExtraContentJson()
				}

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REDACTED_THINKING:
				closeProse()
				blocks = append(blocks, &mgv1.CanonicalContentBlock{
					Kind:            mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REDACTED_THINKING,
					ItemId:          ch.GetItemId(),
					RedactedData:    ch.GetRedactedData(),
					SourceDialectId: ch.GetSourceDialectId(),
					SourceRouteId:   ch.GetSourceRouteId(),
				})

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_COMPACTION:
				closeProse()
				blocks = append(blocks, &mgv1.CanonicalContentBlock{
					Kind:         mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_COMPACTION,
					ItemId:       ch.GetItemId(),
					RedactedData: ch.GetRedactedData(),
				})

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_NATIVE_ITEM:
				closeProse()
				blocks = append(blocks, &mgv1.CanonicalContentBlock{
					Kind:           mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_NATIVE_ITEM,
					ItemId:         ch.GetItemId(),
					NativeItemType: ch.GetNativeItemType(),
					RawJson:        ch.GetNativeItemJson(),
				})

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TEXT_DELTA:
				closeThink()
				closeRefusal()
				acc := textByIdx[idx]
				if acc == nil {
					acc = &textBlockAcc{
						block: &mgv1.CanonicalContentBlock{
							Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
						},
					}
					blocks = append(blocks, acc.block)
					textByIdx[idx] = acc
					allTexts = append(allTexts, acc)
				}
				lastText = acc
				acc.textBuf.WriteString(ch.GetTextDelta())
				if ch.GetThoughtSignature() != "" {
					acc.block.ThoughtSignature = ch.GetThoughtSignature()
				}
				if ch.GetExtraContentJson() != "" {
					acc.block.ExtraContentJson = ch.GetExtraContentJson()
				}
				if ch.GetPhase() != "" {
					msgPhase = ch.GetPhase()
				}

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_ANNOTATION:
				if rawAnn := strings.TrimSpace(ch.GetAnnotationJson()); rawAnn != "" {
					acc := textByIdx[idx]
					if acc == nil {
						acc = lastText
					}
					if acc == nil {
						acc = &textBlockAcc{
							block: &mgv1.CanonicalContentBlock{
								Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TEXT,
							},
						}
						blocks = append(blocks, acc.block)
						textByIdx[idx] = acc
						allTexts = append(allTexts, acc)
						lastText = acc
					}
					var valid any
					if json.Unmarshal([]byte(rawAnn), &valid) == nil {
						acc.annotations = append(acc.annotations, json.RawMessage(rawAnn))
					} else {
						quoted, _ := json.Marshal(rawAnn)
						acc.annotations = append(acc.annotations, json.RawMessage(quoted))
					}
				}

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_REFUSAL_DELTA:
				closeThink()
				closeText()
				acc := refusalByIdx[idx]
				if acc == nil {
					acc = &refusalBlockAcc{
						block: &mgv1.CanonicalContentBlock{
							Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_REFUSAL,
						},
					}
					blocks = append(blocks, acc.block)
					refusalByIdx[idx] = acc
					allRefusals = append(allRefusals, acc)
				}
				acc.textBuf.WriteString(ch.GetRefusalDelta())

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_AUDIO_DELTA:
				if audioAcc == nil {
					audioAcc = &audioBlockAcc{
						block: &mgv1.CanonicalContentBlock{
							Kind: mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_AUDIO,
						},
					}
					blocks = append(blocks, audioAcc.block)
				}
				if ch.GetAudioId() != "" {
					audioAcc.block.AudioId = ch.GetAudioId()
				}
				audioAcc.dataBuf.WriteString(ch.GetAudioDataB64())
				audioAcc.transcriptBuf.WriteString(ch.GetAudioTranscriptDelta())

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START:
				closeProse()
				if prev, exists := toolsByIdx[idx]; exists {
					prev.sync()
				}
				acc := &toolBlockAcc{
					block: &mgv1.CanonicalContentBlock{
						Kind:             mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE,
						ToolCallId:       ch.GetToolCallId(),
						ItemId:           ch.GetItemId(),
						ToolName:         ch.GetToolName(),
						IsCustomFreeform: ch.GetIsCustomFreeform(),
						ThoughtSignature: ch.GetThoughtSignature(),
						ExtraContentJson: ch.GetExtraContentJson(),
					},
				}
				if ch.GetArgumentsJsonDelta() != "" {
					acc.argsBuf.WriteString(ch.GetArgumentsJsonDelta())
				}
				blocks = append(blocks, acc.block)
				toolsByIdx[idx] = acc
				allTools = append(allTools, acc)
				if ch.GetToolCallId() != "" {
					toolsByID[ch.GetToolCallId()] = acc
				}
				if ch.GetItemId() != "" {
					toolsByID[ch.GetItemId()] = acc
				}

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
				var acc *toolBlockAcc
				if ch.GetToolCallId() != "" {
					acc = toolsByID[ch.GetToolCallId()]
				}
				if acc == nil && ch.GetItemId() != "" {
					acc = toolsByID[ch.GetItemId()]
				}
				if acc == nil {
					acc = toolsByIdx[idx]
				}
				if acc == nil {
					acc = &toolBlockAcc{
						block: &mgv1.CanonicalContentBlock{
							Kind:       mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_TOOL_USE,
							ToolCallId: ch.GetToolCallId(),
							ItemId:     ch.GetItemId(),
							ToolName:   ch.GetToolName(),
						},
					}
					blocks = append(blocks, acc.block)
					toolsByIdx[idx] = acc
					allTools = append(allTools, acc)
				}
				acc.argsBuf.WriteString(ch.GetArgumentsJsonDelta())

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_USAGE:
				if ch.GetUsage() != nil {
					usage = ch.GetUsage()
				}

			case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_STOP:
				stopReason = ch.GetStopReason()
				if ch.GetResponseId() != "" {
					responseID = ch.GetResponseId()
				}
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}

	for _, a := range allThinks {
		a.sync()
	}
	for _, a := range allTexts {
		a.sync()
	}
	for _, a := range allRefusals {
		a.sync()
	}
	if audioAcc != nil {
		audioAcc.sync()
	}
	for _, a := range allTools {
		a.sync()
	}

	return connect.NewResponse(&mgv1.GenerateResponse{
		Message: &mgv1.CanonicalMessage{
			Role:   mgv1.CanonicalRole_CANONICAL_ROLE_ASSISTANT,
			Blocks: blocks,
			Phase:  msgPhase,
		},
		Usage:             usage,
		StopReason:        stopReason,
		ResolvedRouteId:   meta.routeID,
		ResolvedTargetId:  meta.targetID,
		ResolvedDialectId: meta.dialectID,
		FailoverAttempt:   meta.failoverAttempt,
		TtftMs:            meta.ttftMs,
		TotalMs:           meta.totalMs,
		ResponseId:        responseID,
	}), nil
}

// EvaluateSystemOne executes calibrated probabilistic decision queries (`noul`, `choice`, `score`, `box`)
// against native `typesafe-systemone` targets OR falls over transparently to generative LLM targets.
func (h *Handler) EvaluateSystemOne(
	ctx context.Context,
	req *connect.Request[mgv1.EvaluateSystemOneRequest],
) (*connect.Response[mgv1.EvaluateSystemOneResponse], error) {
	payload := req.Msg.GetPayload()
	if payload == nil || len(payload.GetQuestions()) == 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("payload.questions is required"))
	}

	routeLookupModel := strings.TrimSpace(payload.GetModel())
	if routeLookupModel == "" {
		routeLookupModel = "jev-latest"
	}

	st, _ := h.store.Get()
	route, ok := h.matchRoute(st.Routes, strings.TrimSpace(req.Msg.GetRouteId()), routeLookupModel)
	if !ok {
		return nil, connect.NewError(
			connect.CodeNotFound,
			fmt.Errorf("no enabled model route matches SystemOne model %q", routeLookupModel),
		)
	}

	candidates := h.selectOrderedTargets(route)
	if len(candidates) == 0 {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("route %q has no healthy enabled targets", route.RouteID))
	}

	overallStart := time.Now()
	var lastErr error

	for attemptIdx, cand := range candidates {
		if ctx.Err() != nil {
			return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
		}
		tCfg := cand.target
		fallbackModel := payload.GetModel()
		if tCfg.DialectID != "typesafe-systemone" && fallbackModel == "" {
			fallbackModel = routeLookupModel
		}
		upTarget, secErr := h.buildDialectTarget(ctx, route.RouteID, tCfg, fallbackModel)
		if secErr != nil {
			if isOutboundProxyError(secErr) {
				return nil, connect.NewError(connect.CodeFailedPrecondition, secErr)
			}
			lastErr = secErr
			nowMs := time.Now().UnixMilli()
			cand.tracker.recordFailure(nowMs, 0, secErr.Error(), attemptIdx+1 < len(candidates), h.routeHasOtherUsableTarget(route, tCfg.TargetID, nowMs))
			continue
		}

		var (
			attemptCtx    context.Context
			attemptCancel context.CancelFunc
		)
		if timeoutMs := req.Msg.GetTimeoutMs(); timeoutMs > 0 {
			attemptCtx, attemptCancel = context.WithTimeout(ctx, time.Duration(timeoutMs)*time.Millisecond)
		} else {
			attemptCtx, attemptCancel = context.WithCancel(ctx)
		}
		attemptStart := time.Now()

		cand.tracker.mu.Lock()
		cand.tracker.totalRequests++
		cand.tracker.mu.Unlock()
		cand.tracker.inFlight.Add(1)

		requestPayload := payload
		if tCfg.DialectID == "typesafe-systemone" {
			requestPayload = tCfg.Decision.apply(payload)
		}
		evalRes, callErr := h.dialectClient(tCfg.DialectID).EvaluateUpstreamSystemOne(
			attemptCtx,
			connect.NewRequest(&mgv1.EvaluateUpstreamSystemOneRequest{
				Target:  upTarget,
				Payload: requestPayload,
			}),
		)
		attemptCancel()
		cand.tracker.inFlight.Add(-1)

		if ctx.Err() != nil {
			return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
		}

		hasNext := attemptIdx+1 < len(candidates)
		billingModel := defaultModelName(upTarget.GetUpstreamModel(), routeLookupModel)

		if plugin.IsCapabilityUnavailable(callErr) {
			lastErr = dialectCallError(tCfg.DialectID, callErr)
			if hasNext {
				continue
			}
			return nil, lastErr
		}
		if callErr != nil || evalRes == nil || evalRes.Msg.GetUpstreamError() != nil {
			var reason string
			var retryAfter uint32
			canFailover := true
			if upErr := extractEvalUpstreamError(evalRes, callErr); upErr != nil {
				reason = fmt.Sprintf("HTTP %d: %s: %s", upErr.GetHttpStatus(), upErr.GetCode(), upErr.GetMessage())
				retryAfter = upErr.GetRetryAfterMs()
				if !upErr.GetRetryable() && upErr.GetHttpStatus() != 401 && upErr.GetHttpStatus() != 403 && upErr.GetHttpStatus() != 404 {
					canFailover = false
				}
			} else if callErr != nil {
				reason = callErr.Error()
			}
			nowMs := time.Now().UnixMilli()
			cand.tracker.recordFailure(nowMs, retryAfter, reason, hasNext && canFailover, h.routeHasOtherUsableTarget(route, tCfg.TargetID, nowMs))
			h.ledger.Record(usageEventRecord{
				RouteID:   route.RouteID,
				TargetID:  tCfg.TargetID,
				DialectID: tCfg.DialectID,
				Model:     billingModel,
				Succeeded: false,
			}, true)
			lastErr = errors.New(reason)
			if hasNext && canFailover {
				continue
			}
			failure := connect.NewError(connect.CodeUnavailable, lastErr)
			if retryAfter > 0 {
				failure.Meta().Set("X-Vtl-Retry-After-Ms", fmt.Sprint(retryAfter))
			}
			return nil, failure
		}

		elapsed := time.Since(attemptStart)
		ttftUs := uint64(max(1, elapsed.Microseconds()))
		cand.tracker.recordSuccess(float64(ttftUs) / 1000.0)

		u := evalRes.Msg.GetUsage()
		if u == nil {
			u = &mgv1.CanonicalUsage{}
		}
		costMicro := (int64(u.GetInputTokens())*tCfg.InputCostMicroPer1K +
			int64(u.GetOutputTokens())*tCfg.OutputCostMicroPer1K) / 1000
		h.ledger.Record(usageEventRecord{
			RouteID:   route.RouteID,
			TargetID:  tCfg.TargetID,
			DialectID: tCfg.DialectID,
			Model:     defaultModelName(evalRes.Msg.GetModel(), billingModel),
			Succeeded: true,
			Failovers: uint32(attemptIdx),
			TtftUs:    ttftUs,
			InputTok:  u.GetInputTokens(),
			OutputTok: u.GetOutputTokens(),
			CostMicro: costMicro,
		}, true)

		return connect.NewResponse(&mgv1.EvaluateSystemOneResponse{
			Model:             defaultModelName(evalRes.Msg.GetModel(), billingModel),
			Answers:           evalRes.Msg.GetAnswers(),
			Usage:             u,
			ResolvedRouteId:   route.RouteID,
			ResolvedTargetId:  tCfg.TargetID,
			ResolvedDialectId: tCfg.DialectID,
			FailoverAttempt:   uint32(attemptIdx),
			TotalMs:           uint32(time.Since(overallStart).Milliseconds()),
			UsedLlmAdapter:    tCfg.DialectID != "typesafe-systemone",
		}), nil
	}

	if lastErr == nil {
		lastErr = errors.New("all SystemOne upstream targets exhausted")
	}
	return nil, connect.NewError(connect.CodeUnavailable, lastErr)
}

func defaultModelName(s, def string) string {
	if strings.TrimSpace(s) == "" {
		return def
	}
	return s
}

func extractEvalUpstreamError(res *connect.Response[mgv1.EvaluateUpstreamSystemOneResponse], callErr error) *mgv1.DialectUpstreamError {
	if callErr != nil || res == nil || res.Msg == nil {
		return nil
	}
	return res.Msg.GetUpstreamError()
}

// CountTokens routes to the matched target's `CountUpstreamTokens` endpoint and propagates real
// route, proxy, auth, and dialect/upstream errors without masking failures behind a fake `len/4` estimate.
func (h *Handler) CountTokens(
	ctx context.Context,
	req *connect.Request[mgv1.CountTokensRequest],
) (*connect.Response[mgv1.CountTokensResponse], error) {
	canon := req.Msg.GetRequest()
	if canon == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("request is required"))
	}
	explicitRoute := strings.TrimSpace(req.Msg.GetRouteId())
	if strings.TrimSpace(canon.GetModel()) == "" && explicitRoute == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("request.model is required"))
	}

	st, _ := h.store.Get()
	route, ok := h.matchRoute(st.Routes, explicitRoute, canon.GetModel())
	if !ok {
		return nil, connect.NewError(
			connect.CodeNotFound,
			fmt.Errorf("no enabled model route matches model %q", canon.GetModel()),
		)
	}
	candidates := h.selectOrderedTargets(route)
	if len(candidates) == 0 {
		return nil, connect.NewError(
			connect.CodeUnavailable,
			fmt.Errorf("route %q has no healthy enabled targets", route.RouteID),
		)
	}

	var lastErr error
	for attemptIdx, cand := range candidates {
		if ctx.Err() != nil {
			return nil, connect.NewError(connect.CodeCanceled, ctx.Err())
		}
		upTarget, err := h.buildDialectTarget(ctx, route.RouteID, cand.target, canon.GetModel())
		if err != nil {
			if isOutboundProxyError(err) {
				return nil, connect.NewError(connect.CodeFailedPrecondition, err)
			}
			lastErr = connect.NewError(connect.CodeFailedPrecondition, err)
			continue
		}
		effectiveReq := applyModelCapabilityOverrides(canon, st.ModelCapabilityOverrides, upTarget.GetUpstreamModel(), cand.target.ChannelID)
		cRes, cErr := h.dialectClient(cand.target.DialectID).CountUpstreamTokens(
			ctx,
			connect.NewRequest(&mgv1.CountUpstreamTokensRequest{
				Target:  upTarget,
				Request: effectiveReq,
			}),
		)
		if cErr == nil && cRes != nil && cRes.Msg != nil {
			return connect.NewResponse(&mgv1.CountTokensResponse{
				InputTokens:       cRes.Msg.GetInputTokens(),
				EstimatedLocally:  cRes.Msg.GetEstimatedLocally(),
				ResolvedRouteId:   route.RouteID,
				ResolvedTargetId:  cand.target.TargetID,
				ResolvedDialectId: cand.target.DialectID,
			}), nil
		}
		if cErr != nil {
			cErr = dialectCallError(cand.target.DialectID, cErr)
			lastErr = cErr
			if connect.CodeOf(cErr) == connect.CodeInvalidArgument || attemptIdx+1 >= len(candidates) {
				return nil, cErr
			}
		}
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, connect.NewError(connect.CodeUnavailable, errors.New("all route targets failed CountTokens"))
}

// CompactContext routes to `/v1/responses/compact` (or dialect compaction handler) with failover & usage accounting.
func (h *Handler) CompactContext(
	ctx context.Context,
	req *connect.Request[mgv1.CompactContextRequest],
) (*connect.Response[mgv1.CompactContextResponse], error) {
	canon := req.Msg.GetRequest()
	if canon == nil || strings.TrimSpace(canon.GetModel()) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("request.model is required"))
	}
	st, _ := h.store.Get()
	route, ok := h.matchRoute(st.Routes, strings.TrimSpace(req.Msg.GetRouteId()), canon.GetModel())
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("no enabled model route matches model %q", canon.GetModel()))
	}
	candidates := h.selectOrderedTargets(route)
	if len(candidates) == 0 {
		return nil, connect.NewError(connect.CodeUnavailable, fmt.Errorf("route %q has no healthy enabled targets", route.RouteID))
	}
	var lastErr error
	for attemptIdx, cand := range candidates {
		upTarget, err := h.buildDialectTarget(ctx, route.RouteID, cand.target, canon.GetModel())
		if err != nil {
			if isOutboundProxyError(err) {
				return nil, connect.NewError(connect.CodeFailedPrecondition, err)
			}
			lastErr = err
			continue
		}
		cRes, cErr := h.dialectClient(cand.target.DialectID).CompactUpstreamContext(
			ctx,
			connect.NewRequest(&mgv1.CompactUpstreamContextRequest{
				Target:  upTarget,
				Request: canon,
			}),
		)
		if cErr != nil {
			cErr = dialectCallError(cand.target.DialectID, cErr)
			lastErr = cErr
			continue
		}
		u := cRes.Msg.GetUsage()
		if u != nil {
			costMicro := (int64(u.GetInputTokens())*cand.target.InputCostMicroPer1K +
				int64(u.GetOutputTokens())*cand.target.OutputCostMicroPer1K) / 1000
			h.ledger.Record(usageEventRecord{
				RouteID:   route.RouteID,
				TargetID:  cand.target.TargetID,
				DialectID: cand.target.DialectID,
				Model:     upTarget.GetUpstreamModel(),
				Succeeded: true,
				Failovers: uint32(attemptIdx),
				InputTok:  u.GetInputTokens(),
				OutputTok: u.GetOutputTokens(),
				CacheRead: u.GetCacheReadTokens(),
				ReasonTok: u.GetReasoningTokens(),
				CostMicro: costMicro,
			}, true)
		}
		return connect.NewResponse(&mgv1.CompactContextResponse{
			CompactedMessages: cRes.Msg.GetCompactedMessages(),
			Usage:             u,
			ResolvedRouteId:   route.RouteID,
			ResolvedTargetId:  cand.target.TargetID,
			ResolvedDialectId: cand.target.DialectID,
		}), nil
	}
	if lastErr == nil {
		lastErr = errors.New("all route targets failed CompactContext")
	}
	return nil, connect.NewError(connect.CodeUnavailable, lastErr)
}

func matchCapabilityOverride(overrides []persistedModelCapabilityOverride, requestedModel, upstreamModel, channelID string) (persistedModelCapabilityOverride, bool) {
	if len(overrides) == 0 {
		return persistedModelCapabilityOverride{}, false
	}
	var models []string
	if channelID != "" && upstreamModel != "" {
		models = append(models, channelID+"::"+upstreamModel)
	}
	models = append(models, requestedModel, upstreamModel)
	for _, m := range models {
		if m == "" {
			continue
		}
		for _, ov := range overrides {
			if ov.ModelPattern == m {
				return ov, true
			}
		}
	}
	var best persistedModelCapabilityOverride
	bestLen := -1
	for _, m := range models {
		if m == "" {
			continue
		}
		for _, ov := range overrides {
			pat := ov.ModelPattern
			if pat == "*" && bestLen < 0 {
				best = ov
				bestLen = 0
			} else if strings.HasSuffix(pat, "*") {
				prefix := strings.TrimSuffix(pat, "*")
				if strings.HasPrefix(m, prefix) && len(prefix) > bestLen {
					best = ov
					bestLen = len(prefix)
				}
			}
		}
	}
	return best, bestLen >= 0
}

func stripVisionBlocks(blocks []*mgv1.CanonicalContentBlock) []*mgv1.CanonicalContentBlock {
	if len(blocks) == 0 {
		return blocks
	}
	out := make([]*mgv1.CanonicalContentBlock, 0, len(blocks))
	for _, b := range blocks {
		if b == nil || b.GetKind() == mgv1.CanonicalBlockKind_CANONICAL_BLOCK_KIND_IMAGE {
			continue
		}
		if len(b.GetNestedBlocks()) > 0 {
			cloned := proto.Clone(b).(*mgv1.CanonicalContentBlock)
			cloned.NestedBlocks = stripVisionBlocks(cloned.GetNestedBlocks())
			out = append(out, cloned)
			continue
		}
		out = append(out, b)
	}
	return out
}

func applyModelCapabilityOverrides(
	canon *mgv1.CanonicalGenerateRequest,
	overrides []persistedModelCapabilityOverride,
	upstreamModel string,
	channelID string,
) *mgv1.CanonicalGenerateRequest {
	ov, ok := matchCapabilityOverride(overrides, canon.GetModel(), upstreamModel, channelID)
	if !ok {
		return canon
	}
	cloned := proto.Clone(canon).(*mgv1.CanonicalGenerateRequest)
	if ov.MaxOutputTokens > 0 && (cloned.MaxOutputTokens == 0 || cloned.MaxOutputTokens > ov.MaxOutputTokens) {
		cloned.MaxOutputTokens = ov.MaxOutputTokens
	}
	if ov.SupportsThinking != nil && !*ov.SupportsThinking {
		cloned.Thinking = nil
	}
	if ov.SupportsTools != nil && !*ov.SupportsTools {
		cloned.Tools = nil
		cloned.ToolChoiceMode = mgv1.ToolChoiceMode_TOOL_CHOICE_MODE_UNSPECIFIED
		cloned.ToolChoiceName = ""
		cloned.AllowedToolNames = nil
	}
	if ov.SupportsVision != nil && !*ov.SupportsVision {
		cloned.System = stripVisionBlocks(cloned.GetSystem())
		for _, msg := range cloned.GetMessages() {
			if msg != nil {
				msg.Blocks = stripVisionBlocks(msg.GetBlocks())
			}
		}
	}
	return cloned
}
