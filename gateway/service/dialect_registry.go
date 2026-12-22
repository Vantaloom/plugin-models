package service

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strings"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	kernelv1 "vantaloom.dev/proto/gen/vantaloom/kernel/v1"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/config"
	"vantaloom.dev/sdk/go/transport"
)

func (h *Handler) dialectClient(dialectID string) model_gatewayv1connect.LlmDialectServiceClient {
	h.directMu.RLock()
	if dc, ok := h.directDialects[dialectID]; ok {
		h.directMu.RUnlock()
		return dc
	}
	h.directMu.RUnlock()

	if cached, ok := h.dialectClients.Load(dialectID); ok {
		return cached.(model_gatewayv1connect.LlmDialectServiceClient)
	}
	var capClient *http.Client
	if h.env.KernelURL != "" {
		capClient = h.env.CapabilityClient(DialectCapabilityPrefix + dialectID)
	} else {
		capClient = transport.CapabilityHTTPClient(h.internalClient, DialectCapabilityPrefix+dialectID, h.internalToken, "core.model-gateway")
	}
	cl := model_gatewayv1connect.NewLlmDialectServiceClient(capClient, h.kernelURL, transport.DefaultConnectOptions()...)
	actual, _ := h.dialectClients.LoadOrStore(dialectID, cl)
	return actual.(model_gatewayv1connect.LlmDialectServiceClient)
}

func maskSecret(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) <= 8 {
		return "****"
	}
	return s[:4] + "..." + s[len(s)-4:]
}

func (h *Handler) resolveSecret(ctx context.Context, credentialID string) (string, error) {
	cid := strings.TrimSpace(credentialID)
	if cid == "" {
		return "", nil
	}
	if cid == vmhDynamicCredentialID {
		return h.resolveDynamicVMHToken(ctx)
	}
	if strings.HasPrefix(cid, "env:") {
		return os.Getenv(strings.TrimPrefix(cid, "env:")), nil
	}
	st, _ := h.store.Get()
	for _, c := range st.Credentials {
		if c.CredentialID == cid && c.SecretRef != "" {
			plain, vErr := h.vault.ResolveSecret(ctx, config.SecretRef(c.SecretRef))
			if vErr != nil {
				return "", vErr
			}
			return string(plain), nil
		}
	}
	return "", fmt.Errorf("credential %q not found in vault", cid)
}

func cloneDialectSlice(src []*mgv1.DialectDescriptor) []*mgv1.DialectDescriptor {
	if len(src) == 0 {
		return nil
	}
	out := make([]*mgv1.DialectDescriptor, len(src))
	for i, d := range src {
		out[i] = proto.Clone(d).(*mgv1.DialectDescriptor)
	}
	return out
}

func (h *Handler) resolveDialectsCached(ctx context.Context) []*mgv1.DialectDescriptor {
	h.dialectFlightMu.Lock()
	if h.dialectFlightCh != nil {
		waitCh := h.dialectFlightCh
		h.dialectFlightMu.Unlock()
		select {
		case <-waitCh:
			h.dialectFlightMu.Lock()
			snap := cloneDialectSlice(h.dialectFlightRes)
			h.dialectFlightMu.Unlock()
			return snap
		case <-ctx.Done():
			return nil
		}
	}
	doneCh := make(chan struct{})
	h.dialectFlightCh = doneCh
	h.dialectFlightMu.Unlock()

	var dialects []*mgv1.DialectDescriptor
	defer func() {
		h.dialectFlightMu.Lock()
		h.dialectFlightRes = cloneDialectSlice(dialects)
		h.dialectFlightCh = nil
		close(doneCh)
		h.dialectFlightMu.Unlock()
	}()
	seen := make(map[string]bool)

	h.directMu.RLock()
	directCopy := make(map[string]model_gatewayv1connect.LlmDialectServiceClient, len(h.directDialects))
	for k, v := range h.directDialects {
		directCopy[k] = v
	}
	h.directMu.RUnlock()

	for dID, cl := range directCopy {
		if info, err := cl.GetDialectInfo(ctx, connect.NewRequest(&mgv1.GetDialectInfoRequest{})); err == nil {
			for _, desc := range info.Msg.GetDialects() {
				if desc.GetDialectId() == dID && !seen[dID] {
					seen[dID] = true
					cloned := proto.Clone(desc).(*mgv1.DialectDescriptor)
					dialects = append(dialects, cloned)
					h.registerInboundPaths(cloned)
				}
			}
		}
	}

	if listRes, err := h.kernelClient.ListPlugins(ctx, connect.NewRequest(&kernelv1.ListPluginsRequest{})); err == nil {
		plugins := listRes.Msg.GetPlugins()
		liveKeys := make(map[string]struct{}, len(plugins)*2)
		for i := len(plugins) - 1; i >= 0; i-- {
			p := plugins[i]
			if !p.GetEnabled() || p.GetSupersededBy() != "" || p.GetRuntimeState() == kernelv1.PluginRuntimeState_PLUGIN_RUNTIME_STATE_CIRCUIT_OPEN {
				continue
			}
			for _, prov := range p.GetProvides() {
				if !strings.HasPrefix(prov, DialectCapabilityPrefix) {
					continue
				}
				dID := strings.TrimPrefix(prov, DialectCapabilityPrefix)
				if seen[dID] {
					continue
				}
				procKey := fmt.Sprintf("%s|%s|%d|%s", p.GetPluginId(), p.GetVersion(), p.GetRevision(), dID)
				liveKeys[procKey] = struct{}{}

				h.dialectCacheMu.RLock()
				cachedDesc := h.dialectInfoByProc[procKey]
				h.dialectCacheMu.RUnlock()

				if cachedDesc != nil {
					seen[dID] = true
					dialects = append(dialects, proto.Clone(cachedDesc).(*mgv1.DialectDescriptor))
					continue
				}

				info, dErr := h.dialectClient(dID).GetDialectInfo(ctx, connect.NewRequest(&mgv1.GetDialectInfoRequest{}))
				if dErr != nil {
					continue
				}
				for _, desc := range info.Msg.GetDialects() {
					if desc.GetDialectId() == dID && !seen[dID] {
						seen[dID] = true
						stored := proto.Clone(desc).(*mgv1.DialectDescriptor)
						stored.PluginId = p.GetPluginId()
						h.dialectCacheMu.Lock()
						h.dialectInfoByProc[procKey] = stored
						h.dialectCacheMu.Unlock()
						dialects = append(dialects, proto.Clone(stored).(*mgv1.DialectDescriptor))
						h.registerInboundPaths(stored)
					}
				}
			}
		}

		h.dialectCacheMu.Lock()
		for k := range h.dialectInfoByProc {
			if _, ok := liveKeys[k]; !ok {
				delete(h.dialectInfoByProc, k)
			}
		}
		h.dialectCacheMu.Unlock()
	}

	sort.Slice(dialects, func(i, j int) bool {
		return dialects[i].GetDialectId() < dialects[j].GetDialectId()
	})
	h.rebuildInboundPaths(dialects)
	return dialects
}

func (h *Handler) registerInboundPaths(desc *mgv1.DialectDescriptor) {
	if !desc.GetSupportsInboundProxy() || len(desc.GetInboundHttpPaths()) == 0 {
		return
	}
	h.inboundCacheMu.Lock()
	for _, p := range desc.GetInboundHttpPaths() {
		if p != "" {
			h.inboundPathMap[p] = desc.GetDialectId()
		}
	}
	h.inboundCacheMu.Unlock()
}

func (h *Handler) rebuildInboundPaths(dialects []*mgv1.DialectDescriptor) {
	next := make(map[string]string, len(dialects)*2)
	for _, desc := range dialects {
		if !desc.GetSupportsInboundProxy() {
			continue
		}
		for _, p := range desc.GetInboundHttpPaths() {
			if p != "" {
				next[p] = desc.GetDialectId()
			}
		}
	}
	h.inboundCacheMu.Lock()
	h.inboundPathMap = next
	h.inboundCacheMu.Unlock()
}

func (h *Handler) ListDialects(ctx context.Context, _ *connect.Request[mgv1.ListDialectsRequest]) (*connect.Response[mgv1.ListDialectsResponse], error) {
	return connect.NewResponse(&mgv1.ListDialectsResponse{
		Resource: h.resMeta(),
		Dialects: h.resolveDialectsCached(ctx),
	}), nil
}
