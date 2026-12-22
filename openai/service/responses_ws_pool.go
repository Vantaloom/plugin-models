package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/gorilla/websocket"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

const (
	wsResponsesBetaHeader = "responses_websockets=2026-02-06"
	wsMaxMessageBytes     = 32 << 20 // 32 MiB
	wsSessionMaxAge       = 55 * time.Minute
	wsSessionIdleTTL      = 8 * time.Minute
	wsMaxPooledSessions   = 32
)

type wsIncomingFrame struct {
	payload []byte
	err     error
}

type wsSession struct {
	key               string
	conn              *websocket.Conn
	createdAt         time.Time
	lastUsedUnixNano  atomic.Int64
	handshakeTurnStat string
	handshakeModel    string

	writeMu  sync.Mutex
	lanesMu  sync.Mutex
	lanes    map[string]chan wsIncomingFrame
	inUse    atomic.Int32
	closed   atomic.Bool
	closeCh  chan struct{}
	closeErr error
}

func newWSSession(key string, conn *websocket.Conn, hsHdr http.Header) *wsSession {
	conn.SetReadLimit(wsMaxMessageBytes)
	s := &wsSession{
		key:               key,
		conn:              conn,
		createdAt:         time.Now(),
		handshakeTurnStat: strings.TrimSpace(hsHdr.Get("x-codex-turn-state")),
		handshakeModel:    strings.TrimSpace(hsHdr.Get("openai-model")),
		lanes:             make(map[string]chan wsIncomingFrame),
		closeCh:           make(chan struct{}),
	}
	s.lastUsedUnixNano.Store(time.Now().UnixNano())

	conn.SetPingHandler(func(appData string) error {
		s.writeMu.Lock()
		defer s.writeMu.Unlock()
		return conn.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(5*time.Second))
	})

	go s.readerLoop()
	return s
}

func (s *wsSession) readerLoop() {
	for {
		msgType, data, err := s.conn.ReadMessage()
		if err != nil {
			s.failAllLanes(err)
			return
		}
		s.lastUsedUnixNano.Store(time.Now().UnixNano())
		if msgType != websocket.TextMessage {
			s.failAllLanes(errors.New("openai responses ws: unexpected binary websocket frame"))
			return
		}

		var envelope struct {
			StreamID string `json:"stream_id"`
		}
		_ = json.Unmarshal(data, &envelope)
		laneKey := envelope.StreamID
		if laneKey == "" {
			laneKey = "__default__"
		}

		s.lanesMu.Lock()
		ch, ok := s.lanes[laneKey]
		if !ok && laneKey != "__default__" {
			ch = nil
		} else if !ok && len(s.lanes) == 1 {
			for _, onlyCh := range s.lanes {
				ch = onlyCh
			}
		}
		if ch != nil {
			select {
			case ch <- wsIncomingFrame{payload: data}:
			default:
				s.lanesMu.Unlock()
				select {
				case ch <- wsIncomingFrame{payload: data}:
				case <-s.closeCh:
					return
				}
				continue
			}
		} else if envelope.StreamID == "" {
			for _, lch := range s.lanes {
				select {
				case lch <- wsIncomingFrame{payload: data}:
				default:
				}
			}
		}
		s.lanesMu.Unlock()
	}
}

func (s *wsSession) failAllLanes(err error) {
	if s.closed.Swap(true) {
		return
	}
	s.lanesMu.Lock()
	s.closeErr = err
	close(s.closeCh)
	for k, ch := range s.lanes {
		select {
		case ch <- wsIncomingFrame{err: err}:
		default:
		}
		delete(s.lanes, k)
	}
	s.lanesMu.Unlock()
	_ = s.conn.Close()
}

func (s *wsSession) getCloseErr() error {
	s.lanesMu.Lock()
	defer s.lanesMu.Unlock()
	if s.closeErr != nil {
		return s.closeErr
	}
	return errors.New("ws lane closed before terminal response event")
}

func (s *wsSession) Close() {
	s.failAllLanes(errors.New("ws session closed"))
}

func (s *wsSession) isHealthy(now time.Time) bool {
	if s.closed.Load() {
		return false
	}
	if now.Sub(s.createdAt) >= wsSessionMaxAge {
		return false
	}
	idle := now.Sub(time.Unix(0, s.lastUsedUnixNano.Load()))
	return idle < wsSessionIdleTTL
}

func (s *wsSession) registerLane(streamID string) (string, chan wsIncomingFrame, error) {
	laneKey := streamID
	if laneKey == "" {
		laneKey = "__default__"
	}
	s.lanesMu.Lock()
	defer s.lanesMu.Unlock()
	if s.closed.Load() {
		if s.closeErr != nil {
			return "", nil, s.closeErr
		}
		return "", nil, errors.New("ws session closed")
	}
	if _, busy := s.lanes[laneKey]; busy {
		return "", nil, errLaneBusy
	}
	ch := make(chan wsIncomingFrame, 512)
	s.lanes[laneKey] = ch
	s.inUse.Add(1)
	return laneKey, ch, nil
}

func (s *wsSession) unregisterLane(laneKey string) {
	s.lanesMu.Lock()
	delete(s.lanes, laneKey)
	s.lanesMu.Unlock()
	s.inUse.Add(-1)
}

func (s *wsSession) writeJSON(v any) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_ = s.conn.SetWriteDeadline(time.Now().Add(15 * time.Second))
	err := s.conn.WriteJSON(v)
	_ = s.conn.SetWriteDeadline(time.Time{})
	if err == nil {
		s.lastUsedUnixNano.Store(time.Now().UnixNano())
	}
	return err
}

var errLaneBusy = errors.New("ws lane already active on session")

// ResponsesWSPool manages persistent, reusable, lane-multiplexed WebSocket connections to `wss://.../responses`,
// strictly partitioned by upstream URL, API key, outbound proxy URL, and Codex mode.
type ResponsesWSPool struct {
	mu          sync.Mutex
	sessions    map[string][]*wsSession
	dialTimeout time.Duration
}

func NewResponsesWSPool() *ResponsesWSPool {
	return &ResponsesWSPool{
		sessions:    make(map[string][]*wsSession),
		dialTimeout: 8 * time.Second,
	}
}

func (p *ResponsesWSPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, list := range p.sessions {
		for _, s := range list {
			s.Close()
		}
		delete(p.sessions, k)
	}
}

func wsPoolKey(wsURL, apiKey, outboundProxyURL string, codexMode bool) string {
	h := sha256.Sum256([]byte(apiKey))
	return fmt.Sprintf("%s|%s|proxy=%s|codex=%v", wsURL, hex.EncodeToString(h[:8]), strings.TrimSpace(outboundProxyURL), codexMode)
}

func resolveWSDialerProxy(rawProxy string) (func(*http.Request) (*url.URL, error), error) {
	trimmed := strings.TrimSpace(rawProxy)
	switch {
	case trimmed == "" || strings.EqualFold(trimmed, "direct"):
		// Explicitly nil: NEVER leak via ambient `http.ProxyFromEnvironment`!
		return nil, nil
	case strings.EqualFold(trimmed, "env") || strings.EqualFold(trimmed, "environment"):
		return http.ProxyFromEnvironment, nil
	default:
		parsed, err := llmwire.ValidateOutboundProxyURL(trimmed)
		if err != nil {
			return nil, err
		}
		return http.ProxyURL(parsed), nil
	}
}

func (p *ResponsesWSPool) acquireLane(
	ctx context.Context,
	wsURL string,
	target *mgv1.DialectUpstreamTarget,
	apiKey string,
	vendor VendorKind,
	streamID string,
) (*wsSession, string, chan wsIncomingFrame, bool, int, http.Header, string, error) {
	proxyFn, proxyErr := resolveWSDialerProxy(target.GetOutboundProxyUrl())
	if proxyErr != nil {
		return nil, "", nil, false, 0, nil, proxyErr.Error(), proxyErr
	}

	key := wsPoolKey(wsURL, apiKey, target.GetOutboundProxyUrl(), vendor == VendorCodex || target.GetCodexMode())
	now := time.Now()

	p.mu.Lock()
	list := p.sessions[key]
	kept := list[:0]
	var chosen *wsSession
	var laneKey string
	var laneCh chan wsIncomingFrame

	for _, s := range list {
		if !s.isHealthy(now) {
			go s.Close()
			continue
		}
		kept = append(kept, s)
		if chosen == nil {
			if lk, lch, err := s.registerLane(streamID); err == nil {
				chosen = s
				laneKey = lk
				laneCh = lch
			}
		}
	}
	p.sessions[key] = kept
	p.mu.Unlock()

	if chosen != nil {
		return chosen, laneKey, laneCh, true, 101, nil, "", nil
	}

	dialCtx, cancel := context.WithTimeout(ctx, p.dialTimeout)
	defer cancel()

	dialer := websocket.Dialer{
		Proxy:             proxyFn,
		HandshakeTimeout:  p.dialTimeout,
		EnableCompression: true,
	}
	hdr := make(http.Header)
	applyResponsesHeaders(hdr, target, apiKey, vendor, true)

	conn, resp, err := dialer.DialContext(dialCtx, wsURL, hdr)
	if err != nil {
		status := 0
		var respHdr http.Header
		errBody := err.Error()
		if resp != nil {
			status = resp.StatusCode
			respHdr = resp.Header
			if resp.Body != nil {
				raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16*1024))
				_ = resp.Body.Close()
				if trimmed := strings.TrimSpace(string(raw)); trimmed != "" {
					errBody = trimmed
				}
			}
		}
		return nil, "", nil, false, status, respHdr, errBody, err
	}

	var hsHdr http.Header
	if resp != nil {
		hsHdr = resp.Header
	}
	sess := newWSSession(key, conn, hsHdr)
	lk, lch, lErr := sess.registerLane(streamID)
	if lErr != nil {
		sess.Close()
		return nil, "", nil, false, 0, hsHdr, lErr.Error(), lErr
	}

	p.mu.Lock()
	totalCount := 0
	for _, sl := range p.sessions {
		totalCount += len(sl)
	}
	if totalCount >= wsMaxPooledSessions {
		for pk, sl := range p.sessions {
			for i, cand := range sl {
				if cand.inUse.Load() == 0 {
					go cand.Close()
					p.sessions[pk] = append(sl[:i], sl[i+1:]...)
					break
				}
			}
			break
		}
	}
	p.sessions[key] = append(p.sessions[key], sess)
	p.mu.Unlock()

	return sess, lk, lch, false, 101, hsHdr, "", nil
}

func (p *ResponsesWSPool) evictSession(sess *wsSession) {
	if sess == nil {
		return
	}
	sess.Close()
	p.mu.Lock()
	list := p.sessions[sess.key]
	out := list[:0]
	for _, item := range list {
		if item != sess {
			out = append(out, item)
		}
	}
	p.sessions[sess.key] = out
	p.mu.Unlock()
}

func applyResponsesHeaders(h http.Header, target *mgv1.DialectUpstreamTarget, apiKey string, vendor VendorKind, isWS bool) {
	isCodex := vendor == VendorCodex || target.GetCodexMode()
	if isCodex {
		h.Set("User-Agent", "codex_cli_rs/0.98.0")
		h.Set("originator", "codex_cli_rs")
	}
	if isWS {
		h.Set("OpenAI-Beta", wsResponsesBetaHeader)
		u, err := url.Parse(strings.TrimSpace(target.GetBaseUrl()))
		if err == nil && u.Host != "" {
			hostLower := strings.ToLower(u.Host)
			if strings.Contains(hostLower, "openai.com") || strings.Contains(hostLower, "chatgpt.com") {
				h.Set("Origin", "https://chatgpt.com")
			} else {
				scheme := "https"
				if u.Scheme == "http" || u.Scheme == "ws" {
					scheme = "http"
				}
				h.Set("Origin", scheme+"://"+u.Host)
			}
		}
	}
	if target.GetTurnStateToken() != "" {
		h.Set("x-codex-turn-state", target.GetTurnStateToken())
	}
	applyAuthHeadersWithKey(h, target, apiKey)
}

func shouldPreferResponsesWS(target *mgv1.DialectUpstreamTarget, canon *mgv1.CanonicalGenerateRequest, vendor VendorKind) bool {
	switch target.GetTransportMode() {
	case mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_HTTP_SSE:
		return false
	case mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET:
		return true
	default:
		if vendor == VendorCodex || target.GetCodexMode() {
			return true
		}
		if canon.GetStreamId() != "" || (canon.Generate != nil && !canon.GetGenerate()) {
			return true
		}
		baseLower := strings.ToLower(strings.TrimSpace(target.GetBaseUrl()))
		return strings.HasPrefix(baseLower, "ws://") || strings.HasPrefix(baseLower, "wss://")
	}
}

// streamResponsesWS executes the `/v1/responses` turn over a pooled WebSocket (`wss://.../responses`).
// FAIL-FAST MANDATE: When WebSocket mode is selected (`shouldPreferResponsesWS == true`), connection,
// proxy, handshake, or frame errors NEVER silently fall back to HTTP SSE — the real WebSocket error is
// emitted/returned immediately!
func (h *Handler) streamResponsesWS(
	ctx context.Context,
	target *mgv1.DialectUpstreamTarget,
	canon *mgv1.CanonicalGenerateRequest,
	model string,
	vendor VendorKind,
	emit func(ch *mgv1.CanonicalStreamChunk) error,
	emitErr func(upErr *mgv1.DialectUpstreamError) error,
) error {
	wsURL := resolveResponsesWSURL(target.GetBaseUrl(), vendor, target)
	routeKey := defaultIfEmpty(target.GetRouteId(), wsURL)
	keys := collectTargetKeys(target)
	maxAttempts := max(2, len(keys))

	for attempt := 0; attempt < maxAttempts; attempt++ {
		quirks := llmwire.DefaultLearner.Snapshot(routeKey, model).WithModelTraits(target.GetModelTraits())
		payloadMap, bErr := buildResponsesPayload(canon, target, model, vendor, quirks, true, false, false)
		if bErr != nil {
			return connect.NewError(connect.CodeInvalidArgument, bErr)
		}

		apiKey := keys[min(attempt, len(keys)-1)]
		sess, laneKey, laneCh, reused, status, hsHdr, hsErrBody, dialErr := h.wsPool.acquireLane(
			ctx, wsURL, target, apiKey, vendor, canon.GetStreamId(),
		)
		if dialErr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if (status == 401 || status == 403 || status == 429) && attempt+1 < len(keys) {
				continue
			}
			code := "ws_handshake_failed"
			retryable := true
			if status > 0 {
				code = fmt.Sprintf("ws_http_%d", status)
				retryable = llmwire.IsRetryableHTTPStatus(status)
			}
			return emitErr(&mgv1.DialectUpstreamError{
				HttpStatus:   uint32(max(0, status)),
				Code:         code,
				Message:      fmt.Sprintf("websocket handshake failed (%s): %s", wsURL, hsErrBody),
				Retryable:    retryable,
				RetryAfterMs: llmwire.ParseRetryAfterMs(hsHdr),
			})
		}

		if wErr := sess.writeJSON(payloadMap); wErr != nil {
			sess.unregisterLane(laneKey)
			h.wsPool.evictSession(sess)
			if reused && attempt == 0 {
				continue
			}
			return emitErr(&mgv1.DialectUpstreamError{
				Code:      "ws_write_failed",
				Message:   "websocket write failed: " + wErr.Error(),
				Retryable: true,
			})
		}

		if sess.handshakeTurnStat != "" || sess.handshakeModel != "" {
			_ = emit(&mgv1.CanonicalStreamChunk{
				Kind:           mgv1.StreamChunkKind_STREAM_CHUNK_KIND_METADATA,
				TurnStateToken: sess.handshakeTurnStat,
				Model:          sess.handshakeModel,
			})
		}

		dec := newResponsesDecoder(model, emit)
		var loopErr error
		retryFresh := false

	readLoop:
		for {
			select {
			case <-ctx.Done():
				if dec.ResponseID != "" {
					_ = sess.writeJSON(map[string]any{
						"type":        "response.cancel",
						"response_id": dec.ResponseID,
					})
				}
				h.wsPool.evictSession(sess)
				sess.unregisterLane(laneKey)
				return ctx.Err()

			case <-sess.closeCh:
				select {
				case frame, ok := <-laneCh:
					if ok && frame.err == nil && len(frame.payload) > 0 {
						if pErr := dec.ProcessEvent("", frame.payload); pErr != nil {
							loopErr = pErr
							break readLoop
						}
						if dec.SentStop {
							break readLoop
						}
						continue
					}
					if ok && frame.err != nil {
						loopErr = frame.err
						break readLoop
					}
				default:
				}
				loopErr = sess.getCloseErr()
				break readLoop

			case frame, ok := <-laneCh:
				if !ok || frame.err != nil {
					fErr := frame.err
					if fErr == nil {
						fErr = errors.New("ws lane closed before terminal response event")
					}
					loopErr = fErr
					break readLoop
				}
				if pErr := dec.ProcessEvent("", frame.payload); pErr != nil {
					loopErr = pErr
					break readLoop
				}
				if dec.SentStop {
					break readLoop
				}
			}
		}

		sess.unregisterLane(laneKey)

		if loopErr == nil {
			return nil
		}

		var evErr *upstreamEventError
		if errors.As(loopErr, &evErr) {
			upErr := evErr.dialectError()
			switch {
			case upErr.GetCode() == "previous_response_not_found" && canon.GetPreviousResponseId() != "":
				// Surfaced as is: dropping previous_response_id would silently lose the context the client left out.
				upErr = previousResponseNotFoundError(canon.GetPreviousResponseId(), upErr.GetMessage())
			case upErr.GetCode() == "websocket_connection_limit_reached":
				h.wsPool.evictSession(sess)
				// A fresh connection cannot continue a chain (previous_response_id lives on the old connection): only a
				// request that carries its whole input is retried.
				if !dec.Yielded && attempt == 0 && canon.GetPreviousResponseId() == "" {
					retryFresh = true
				}
			case upErr.GetHttpStatus() == 400 && !dec.Yielded && attempt == 0 &&
				llmwire.DefaultLearner.LearnFromHTTP400(routeKey, model, upErr.GetMessage()):
				retryFresh = true
			}
			if retryFresh {
				continue
			}
			upErr.Retryable = !dec.Yielded && upErr.GetRetryable()
			_ = emitErr(upErr)
			if dec.Yielded {
				return connect.NewError(connect.CodeUnavailable, loopErr)
			}
			return nil
		}

		h.wsPool.evictSession(sess)
		if !dec.Yielded && reused && attempt == 0 {
			continue
		}
		_ = emitErr(&mgv1.DialectUpstreamError{
			HttpStatus: 502,
			Code:       "ws_stream_error",
			Message:    loopErr.Error(),
			Retryable:  !dec.Yielded,
		})
		if dec.Yielded {
			return connect.NewError(connect.CodeUnavailable, loopErr)
		}
		return nil
	}

	return emitErr(&mgv1.DialectUpstreamError{
		HttpStatus: 502,
		Code:       "ws_exhausted",
		Message:    "all websocket connection attempts failed",
		Retryable:  false,
	})
}
