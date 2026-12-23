package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// Short-lived, exact measurements only. No prompt text, URLs or keys are stored.
type tokenCounts struct {
	mu      sync.Mutex
	queues  map[[32]byte]*countQueue
	wait    map[[32]byte]time.Time
	results map[[64]byte]tokenMeasurement
}

// Each caller waits for a single handoff. Releasing a probe never wakes all
// waiters, and cancelled callers leave the queue without delaying their peers.
type countQueue struct {
	slot  chan struct{}
	users int
}

func (c *tokenCounts) leave(scope [32]byte, queue *countQueue) {
	c.mu.Lock()
	defer c.mu.Unlock()
	queue.users--
	if queue.users == 0 {
		delete(c.queues, scope)
	}
}

type tokenMeasurement struct {
	tokens  uint64
	expires time.Time
}

func countScope(endpoint string, header http.Header, target *mgv1.DialectUpstreamTarget) ([32]byte, error) {
	identity, err := json.Marshal([]any{endpoint, header, target.GetOutboundProxyUrl(), target.GetRouteId(), target.GetUpstreamModel()})
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(identity), nil
}

// Token probes share the account's request quota. Respect the Retry-After
// observed by generation, even when a successful probe was already in flight.
func (c *tokenCounts) limitProbes(target *mgv1.DialectUpstreamTarget, vendor VendorKind, apiKey string, retryAfterMs uint32) {
	if retryAfterMs == 0 {
		return
	}
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	applyResponsesHeaders(h, target, apiKey, vendor, false)
	scope, err := countScope(resolveResponsesHTTPURL(target.GetBaseUrl(), vendor, "/input_tokens", target), h, target)
	if err != nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.recordWait(scope, retryAfterMs)
}

// Caller holds mu.
func (c *tokenCounts) recordWait(scope [32]byte, ms uint32) {
	now := time.Now()
	for k, until := range c.wait {
		if !now.Before(until) {
			delete(c.wait, k)
		}
	}
	if ms == 0 {
		return
	}
	if c.wait == nil {
		c.wait = make(map[[32]byte]time.Time)
	}
	until := now.Add(time.Duration(ms) * time.Millisecond)
	if until.After(c.wait[scope]) {
		c.wait[scope] = until
	}
}

type finishCount func(tokens *uint64, retryAfterMs uint32)

func (c *tokenCounts) begin(ctx context.Context, req *http.Request, target *mgv1.DialectUpstreamTarget, payload []byte, cacheable bool) (*uint64, finishCount, error) {
	scope, err := countScope(req.URL.String(), req.Header, target)
	if err != nil {
		return nil, nil, err
	}
	body := sha256.Sum256(payload)
	var key [64]byte
	copy(key[:32], scope[:])
	copy(key[32:], body[:])
	c.mu.Lock()
	if c.queues == nil {
		c.queues = make(map[[32]byte]*countQueue)
		c.results = make(map[[64]byte]tokenMeasurement)
	}
	queue := c.queues[scope]
	if queue == nil {
		queue = &countQueue{slot: make(chan struct{}, 1)}
		c.queues[scope] = queue
	}
	queue.users++
	c.mu.Unlock()
	select {
	case queue.slot <- struct{}{}:
	case <-ctx.Done():
		c.leave(scope, queue)
		return nil, nil, ctx.Err()
	}
	release := func() {
		<-queue.slot
		c.leave(scope, queue)
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, nil, err
	}
	c.mu.Lock()
	now := time.Now()
	if hit, ok := c.results[key]; cacheable && ok && now.Before(hit.expires) {
		c.mu.Unlock()
		release()
		return &hit.tokens, nil, nil
	}
	if until := c.wait[scope]; now.Before(until) {
		c.mu.Unlock()
		release()
		return nil, nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf("input_tokens HTTP 429, retry after %s", until.Sub(now).Round(time.Millisecond)))
	}
	c.mu.Unlock()
	return nil, func(tokens *uint64, retryAfterMs uint32) {
		defer release()
		c.mu.Lock()
		defer c.mu.Unlock()
		c.recordWait(scope, retryAfterMs)
		if cacheable && tokens != nil {
			if len(c.results) >= 512 {
				var oldest [64]byte
				var expires time.Time
				for k, v := range c.results {
					if expires.IsZero() || v.expires.Before(expires) {
						oldest, expires = k, v.expires
					}
				}
				delete(c.results, oldest)
			}
			c.results[key] = tokenMeasurement{*tokens, time.Now().Add(5 * time.Minute)}
		}
	}, nil
}
