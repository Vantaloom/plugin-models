package service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

func TestTokenCountQueueAndCache(t *testing.T) {
	var c tokenCounts
	r := httptest.NewRequest(http.MethodPost, "https://one.invalid/v1/responses/input_tokens", nil)
	target := &mgv1.DialectUpstreamTarget{UpstreamModel: "m", RouteId: "a"}
	var loads atomic.Int32
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, finish, err := c.begin(t.Context(), r, target, []byte("sample"), true)
			if err != nil {
				t.Error(err)
				return
			}
			if v != nil {
				if *v != 123 {
					t.Errorf("got count %d", *v)
				}
				return
			}
			loads.Add(1)
			time.Sleep(10 * time.Millisecond)
			n := uint64(123)
			finish(&n, 0)
		}()
	}
	wg.Wait()
	if loads.Load() != 1 {
		t.Fatalf("sent %d probes", loads.Load())
	}
	_, finish, err := c.begin(t.Context(), r, target, []byte("different"), true)
	if err != nil || finish == nil {
		t.Fatal("different request reused a count")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := c.begin(ctx, r, target, []byte("queued"), true); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	finish(nil, 60000)
	if _, _, err := c.begin(t.Context(), r, target, []byte("queued"), true); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatal("lost Retry-After", err)
	}
	for _, change := range []func(){
		func() { r.Header.Set("Authorization", "Bearer other") },
		func() { target.OutboundProxyUrl = "http://localhost:9000" },
		func() { target.RouteId = "b" },
		func() { target.UpstreamModel = "different" },
	} {
		change()
		_, end, err := c.begin(t.Context(), r, target, []byte("sample"), true)
		if err != nil || end == nil {
			t.Fatal("leaked across scopes", err)
		}
		value := uint64(7)
		end(&value, 0)
	}
}

func TestTokenCountStatefulInputsAndWaitingCancellation(t *testing.T) {
	var c tokenCounts
	r := httptest.NewRequest(http.MethodPost, "https://one.invalid/v1/responses/input_tokens", nil)
	target := &mgv1.DialectUpstreamTarget{UpstreamModel: "m"}
	payload := []byte(`{"conversation":"changing"}`)
	for range 2 {
		cached, end, err := c.begin(t.Context(), r, target, payload, false)
		if err != nil || cached != nil || end == nil {
			t.Fatal("reused mutable state", err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		_, _, err = c.begin(ctx, r, target, payload, false)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting cancellation: %v", err)
		}
		value := uint64(8)
		end(&value, 0)
	}
	if len(c.results) != 0 || len(c.queues) != 0 {
		t.Fatal("retained mutable measurements or idle queues")
	}
}
