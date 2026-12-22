// Package service implements `ModelGatewayService` (`M12`) inside the converging `plugins/model-gateway` hub:
//   - Dynamic discovery & hot-swappable invocation of `llm.dialect.*` protocol plugins via Kernel capability seam
//   - AES-256-GCM Vault credential sealing (`vault://model-gateway/<id>`) with zero plaintext on disk
//   - Fail-closed outbound proxy resolution, strict channel-qualified routing, EWMA TTFT health routing,
//     429 `Retry-After` quarantine, 5xx circuit breaker cooldown enforcement, and TTFT self-healing
//   - Lock-free atomic token/cost billing ledger (`UsageLedger`) + `N×N` cross-protocol HTTP proxy (`/v3/llm-proxy/*`)
package service

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	kernelv1 "vantaloom.dev/proto/gen/vantaloom/kernel/v1"
	"vantaloom.dev/proto/gen/vantaloom/kernel/v1/kernelv1connect"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1/network_proxyv1connect"
	"vantaloom.dev/proto/gen/vantaloom/plugins/web_search/v1/web_searchv1connect"
	"vantaloom.dev/sdk/go/config"
	"vantaloom.dev/sdk/go/llmwire"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/transport"
)

const (
	DialectCapabilityPrefix = "llm.dialect."
	CapabilityHeader        = "X-Vantaloom-Capability"
	CircuitFailureThreshold = 3
	BaseCircuitCooldownMs   = 1_500
	MaxCircuitCooldownMs    = 30_000
)

type persistedCredential struct {
	CredentialID    string `json:"credentialId"`
	Label           string `json:"label"`
	ProviderHint    string `json:"providerHint"`
	MaskedPreview   string `json:"maskedPreview"`
	SecretRef       string `json:"secretRef"`
	UpdatedAtUnixMs int64  `json:"updatedAtUnixMs"`
}

type persistedTarget struct {
	Decision              decisionOptions            `json:"decision,omitempty"`
	TargetID              string                     `json:"targetId"`
	ChannelID             string                     `json:"channelId,omitempty"`
	DialectID             string                     `json:"dialectId"`
	BaseURL               string                     `json:"baseUrl"`
	UpstreamModel         string                     `json:"upstreamModel"`
	CredentialID          string                     `json:"credentialId"`
	AuthHeader            string                     `json:"authHeader,omitempty"`
	AuthPrefix            string                     `json:"authPrefix,omitempty"`
	ExtraHeaders          map[string]string          `json:"extraHeaders,omitempty"`
	Priority              uint32                     `json:"priority"`
	Weight                uint32                     `json:"weight"`
	TtftTimeoutMs         uint32                     `json:"ttftTimeoutMs,omitempty"`
	InputCostMicroPer1K   int64                      `json:"inputCostMicroPer1k,omitempty"`
	OutputCostMicroPer1K  int64                      `json:"outputCostMicroPer1k,omitempty"`
	Enabled               bool                       `json:"enabled"`
	TransportMode         mgv1.UpstreamTransportMode `json:"transportMode,omitempty"`
	VendorHint            string                     `json:"vendorHint,omitempty"`
	CodexMode             bool                       `json:"codexMode,omitempty"`
	BackupCredentialIDs   []string                   `json:"backupCredentialIds,omitempty"`
	ProxyID               string                     `json:"proxyId,omitempty"`
	EnableNativeWebSearch bool                       `json:"enableNativeWebSearch,omitempty"`
	EnableNativeImageGen  bool                       `json:"enableNativeImageGen,omitempty"`
	ExtraBodyJSON         string                     `json:"extraBodyJson,omitempty"`
	DisableStreaming      bool                       `json:"disableStreaming,omitempty"`
	// RejectsNativeTools: the user turned the model's tool calling off (its 「工具调用」 capability) — tools go out
	// as text (XML) from the first request and calls are read back from the text, as when the upstream rejects them.
	RejectsNativeTools bool `json:"rejectsNativeTools,omitempty"`
}

type persistedRoute struct {
	RouteID         string            `json:"routeId"`
	ModelPattern    string            `json:"modelPattern"`
	DisplayName     string            `json:"displayName"`
	Targets         []persistedTarget `json:"targets"`
	Enabled         bool              `json:"enabled"`
	UpdatedAtUnixMs int64             `json:"updatedAtUnixMs"`
}

type persistedModelCapabilityOverride struct {
	ModelPattern       string `json:"modelPattern"`
	MaxContextTokens   uint32 `json:"maxContextTokens,omitempty"`
	MaxOutputTokens    uint32 `json:"maxOutputTokens,omitempty"`
	SupportsThinking   *bool  `json:"supportsThinking,omitempty"`
	SupportsVision     *bool  `json:"supportsVision,omitempty"`
	SupportsTools      *bool  `json:"supportsTools,omitempty"`
	SupportsCompaction *bool  `json:"supportsCompaction,omitempty"`
}

type persistedState struct {
	Credentials              []persistedCredential              `json:"credentials"`
	Routes                   []persistedRoute                   `json:"routes"`
	ModelCapabilityOverrides []persistedModelCapabilityOverride `json:"modelCapabilityOverrides,omitempty"`
	Channels                 []persistedModelChannel            `json:"channels,omitempty"`
	CatalogSettings          persistedCatalogSettings           `json:"catalogSettings,omitempty"`
	// Automatic retry (L79): global policy + channel × model overrides, versioned (retry_settings.go).
	RetrySettings persistedRetrySettings `json:"retrySettings"`
}

// Options configures `Handler`.
type Options struct {
	Env           plugin.RuntimeEnv
	KernelURL     string
	InternalToken string
	HTTPClient    *http.Client
	ProxyClient   network_proxyv1connect.NetworkProxyServiceClient
	// WebSearch runs agents' own web search tools when the upstream cannot (H11, web_search_emulation.go); nil when
	// the web search plugin is off.
	WebSearch web_searchv1connect.WebSearchServiceClient
	// Optional direct in-memory dialect overrides for deterministic unit tests without OS child processes.
	DirectDialects map[string]model_gatewayv1connect.LlmDialectServiceClient
}

// Handler implements `ModelGatewayServiceHandler` and the `/v3/llm-proxy/` cross-protocol HTTP gateway.
type Handler struct {
	model_gatewayv1connect.UnimplementedModelGatewayServiceHandler

	env                plugin.RuntimeEnv
	store              *config.Store[persistedState]
	vault              config.Vault
	ledger             *UsageLedger
	kernelURL          string
	internalToken      string
	httpClient         *http.Client
	internalClient     *http.Client
	internalSupportsH2 bool
	kernelClient       kernelv1connect.KernelTransportServiceClient
	proxyClient        network_proxyv1connect.NetworkProxyServiceClient
	webSearch          web_searchv1connect.WebSearchServiceClient
	searchResults      searchResultCache
	catalog            *modelCatalogEngine
	revSeq             atomic.Uint64

	directMu       sync.RWMutex
	directDialects map[string]model_gatewayv1connect.LlmDialectServiceClient
	dialectClients sync.Map // dialectID -> model_gatewayv1connect.LlmDialectServiceClient

	dialectCacheMu    sync.RWMutex
	dialectInfoByProc map[string]*mgv1.DialectDescriptor // key: pluginID|version|rev|dialectID
	dialectFlightMu   sync.Mutex
	dialectFlightCh   chan struct{}
	dialectFlightRes  []*mgv1.DialectDescriptor

	healthMu   sync.Mutex
	health     map[string]*targetHealthTracker // key: routeID + "::" + targetID
	turnStates sync.Map                        // key: routeID + "::" + targetID -> sticky x-codex-turn-state token

	inboundCacheMu sync.RWMutex
	inboundPathMap map[string]string // pathPrefix -> dialectID

	// The compiled automatic-retry policies of the stored settings' current version (retry_settings.go); what happens
	// after a failed upstream attempt is decided by them (failure_policy.go).
	retryCache retrySettingsCache
}

func NewHandler(dataRoot string, opts Options) (*Handler, error) {
	var localVlt *config.AESVault
	vaultDir := filepath.Join(dataRoot, "vault", "model-gateway")
	if opts.Env.KernelURL == "" {
		var err error
		localVlt, err = config.OpenAESVault(vaultDir)
		if err != nil {
			return nil, err
		}
	} else if _, statErr := os.Stat(vaultDir); statErr == nil {
		localVlt, _ = config.OpenAESVault(vaultDir)
	}
	var vlt config.Vault = localVlt
	if opts.Env.KernelURL != "" {
		vlt = config.NewRemoteVault(opts.Env.VaultClient(), localVlt)
	}
	st, err := config.LoadStore(filepath.Join(dataRoot, "config", "model-gateway.json"), persistedState{})
	if err != nil {
		return nil, err
	}
	_, initRev := st.Get()
	ldg, err := OpenUsageLedger(filepath.Join(dataRoot, "model-gateway"))
	if err != nil {
		return nil, err
	}
	kURL := strings.TrimRight(strings.TrimSpace(opts.KernelURL), "/")
	if kURL == "" {
		kURL = strings.TrimRight(strings.TrimSpace(opts.Env.KernelURL), "/")
	}
	if kURL == "" {
		kURL = strings.TrimRight(strings.TrimSpace(os.Getenv("VTL_KERNEL_URL")), "/")
	}
	hc := opts.HTTPClient
	internalHC := opts.HTTPClient
	internalSupportsH2 := opts.HTTPClient == nil
	if hc == nil {
		hc = llmwire.NewUpstreamHTTPClient()
	}
	if internalHC == nil {
		internalHC = transport.NewH2CLoopbackClient()
	}
	env := opts.Env
	if env.BaseClient == nil {
		env.BaseClient = internalHC
	}
	tok := opts.InternalToken
	if tok == "" {
		tok = env.InternalToken
	}
	var kClient kernelv1connect.KernelTransportServiceClient
	if env.KernelURL != "" {
		kClient = env.KernelTransportClient()
	} else {
		kHC := transport.CapabilityHTTPClient(internalHC, "", tok, "core.model-gateway")
		kClient = kernelv1connect.NewKernelTransportServiceClient(kHC, kURL, transport.DefaultConnectOptions()...)
	}
	pClient := opts.ProxyClient
	if pClient == nil && env.KernelURL != "" {
		pClient = network_proxyv1connect.NewNetworkProxyServiceClient(env.CapabilityClient("network.proxy"), env.KernelURL, transport.DefaultConnectOptions()...)
	}
	wsClient := opts.WebSearch
	if wsClient == nil && env.KernelURL != "" {
		wsClient = web_searchv1connect.NewWebSearchServiceClient(env.CapabilityClient("web.search"), env.KernelURL, transport.DefaultConnectOptions()...)
	}
	catEngine := newModelCatalogEngine(filepath.Join(dataRoot, "model-gateway", "catalog-cache.json"))
	direct := make(map[string]model_gatewayv1connect.LlmDialectServiceClient, len(opts.DirectDialects))
	for k, v := range opts.DirectDialects {
		direct[k] = v
	}

	h := &Handler{
		env:                env,
		store:              st,
		vault:              vlt,
		ledger:             ldg,
		kernelURL:          kURL,
		internalToken:      tok,
		httpClient:         hc,
		internalClient:     internalHC,
		internalSupportsH2: internalSupportsH2,
		kernelClient:       kClient,
		proxyClient:        pClient,
		webSearch:          wsClient,
		catalog:            catEngine,
		directDialects:     direct,
		dialectInfoByProc:  make(map[string]*mgv1.DialectDescriptor),
		health:             make(map[string]*targetHealthTracker),
		inboundPathMap:     make(map[string]string),
	}
	h.revSeq.Store(max(uint64(1), initRev))
	if len(direct) > 0 {
		h.resolveDialectsCached(context.Background())
	}
	return h, nil
}

func (h *Handler) Close() error {
	if h.internalClient != nil {
		h.internalClient.CloseIdleConnections()
	}
	if h.httpClient != nil {
		h.httpClient.CloseIdleConnections()
	}
	return h.ledger.Close()
}

// Ledger exposes the underlying lock-free `UsageLedger` for high-speed rollup verification.
func (h *Handler) Ledger() *UsageLedger {
	return h.ledger
}

// RegisterDirectDialect binds or hot-swaps an in-process dialect client (used in deterministic tests).
func (h *Handler) RegisterDirectDialect(dialectID string, client model_gatewayv1connect.LlmDialectServiceClient) {
	h.directMu.Lock()
	if client == nil {
		delete(h.directDialects, dialectID)
	} else {
		h.directDialects[dialectID] = client
	}
	h.directMu.Unlock()
	h.resolveDialectsCached(context.Background())
}

// StartReactiveWatcher subscribes to `kernel.plugins` so disabling or hot-swapping any `llm.dialect.*`
// plugin immediately reconciles and evicts stale `/v3/llm-proxy/*` routes without leaking stale bindings.
func (h *Handler) StartReactiveWatcher(scope *plugin.Scope) {
	if h.kernelClient == nil {
		return
	}
	scope.Go("model-gateway.watch-dialects", func(ctx context.Context) {
		for ctx.Err() == nil {
			stream, err := h.kernelClient.SubscribeTopics(ctx, connect.NewRequest(&kernelv1.SubscribeTopicsRequest{
				Subscriptions: []*kernelv1.TopicSubscription{
					{Topic: "kernel.plugins", ResumeFromSeq: 0},
				},
				HeartbeatIntervalMs: 15_000,
			}))
			if err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(500 * time.Millisecond):
					continue
				}
			}
			for stream.Receive() {
				msg := stream.Msg()
				if msg.GetTopic() == "kernel.plugins" {
					h.resolveDialectsCached(ctx)
				}
			}
			_ = stream.Close()
			select {
			case <-ctx.Done():
				return
			case <-time.After(300 * time.Millisecond):
			}
		}
	})
}

func (h *Handler) resMeta() *commonv1.ResourceMeta {
	return h.resMetaAt(h.revSeq.Load(), time.Now().UnixMilli())
}

func (h *Handler) resMetaAt(rev uint64, updatedAtUnixMs int64) *commonv1.ResourceMeta {
	return &commonv1.ResourceMeta{
		Revision:        rev,
		UpdatedAtUnixMs: updatedAtUnixMs,
		NodeId:          h.env.EffectiveNodeID(),
	}
}

func (h *Handler) bumpRev(storeRev uint64) {
	for {
		cur := h.revSeq.Load()
		next := max(cur+1, storeRev)
		if h.revSeq.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (h *Handler) canBidiStreamDialect(dialectID string) bool {
	if h.internalSupportsH2 {
		return true
	}
	h.directMu.RLock()
	_, isDirect := h.directDialects[dialectID]
	h.directMu.RUnlock()
	return isDirect
}
