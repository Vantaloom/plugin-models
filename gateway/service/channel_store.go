package service

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	commonv1 "vantaloom.dev/proto/gen/vantaloom/common/v1"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	networkproxyv1 "vantaloom.dev/proto/gen/vantaloom/plugins/network_proxy/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

const (
	channelRoutePfx = "ch:"
	channelCredPfx  = "cred_ch_"
)

type persistedChannelPulledModel struct {
	ModelID     string `json:"modelId"`
	DisplayName string `json:"displayName,omitempty"`
	OwnedBy     string `json:"ownedBy,omitempty"`
}

type persistedChannelUsableModel struct {
	Decision              decisionOptions `json:"decision,omitempty"`
	ModelID               string          `json:"modelId"`
	DisplayName           string          `json:"displayName,omitempty"`
	DialectOverride       string          `json:"dialectOverride,omitempty"`
	ContextWindow         uint32          `json:"contextWindow,omitempty"`
	MaxOutputTokens       uint32          `json:"maxOutputTokens,omitempty"`
	ReasoningMode         string          `json:"reasoningMode,omitempty"`
	ReasoningEffortLevels []string        `json:"reasoningEffortLevels,omitempty"`
	DefaultEffort         string          `json:"defaultReasoningEffort,omitempty"`
	DefaultThinkingBudget uint32          `json:"defaultThinkingBudget,omitempty"`
	SupportsVision        bool            `json:"supportsVision"`
	SupportsTools         bool            `json:"supportsTools"`
	SupportsAudio         bool            `json:"supportsAudio"`
	SupportsPDF           bool            `json:"supportsPdf"`
	SupportsPromptCache   bool            `json:"supportsPromptCache"`
	Vendor                string          `json:"vendor,omitempty"`
	HasCustomOverrides    bool            `json:"hasCustomOverrides,omitempty"`
	ExtraHeadersJSON      string          `json:"extraHeadersJson,omitempty"`
	ExtraBodyJSON         string          `json:"extraBodyJson,omitempty"`
	UseWebSocketTransport bool            `json:"useWebSocketTransport,omitempty"`
	EnableNativeWebSearch bool            `json:"enableNativeWebSearch,omitempty"`
	EnableNativeImageGen  bool            `json:"enableNativeImageGen,omitempty"`
	ComposerVisible       *bool           `json:"composerVisible,omitempty"`
	DisableStreaming      bool            `json:"disableStreaming,omitempty"`
}

type persistedModelChannel struct {
	ChannelID          string                        `json:"channelId"`
	Name               string                        `json:"name"`
	DialectID          string                        `json:"dialectId"`
	RawBaseURL         string                        `json:"rawBaseUrl"`
	ProxyID            string                        `json:"proxyId,omitempty"`
	Enabled            bool                          `json:"enabled"`
	CredentialID       string                        `json:"credentialId,omitempty"`
	MaskedAPIKey       string                        `json:"maskedApiKey,omitempty"`
	PulledModels       []persistedChannelPulledModel `json:"pulledModels,omitempty"`
	UsableModels       []persistedChannelUsableModel `json:"usableModels,omitempty"`
	LastPullError      string                        `json:"lastPullError,omitempty"`
	LastPulledAtUnixMs int64                         `json:"lastPulledAtUnixMs,omitempty"`
	UpdatedAtUnixMs    int64                         `json:"updatedAtUnixMs"`
	SortOrder          int32                         `json:"sortOrder,omitempty"`
}

type outboundProxyError struct {
	err error
}

func (e *outboundProxyError) Error() string { return e.err.Error() }
func (e *outboundProxyError) Unwrap() error { return e.err }

func isOutboundProxyError(err error) bool {
	var target *outboundProxyError
	return errors.As(err, &target)
}

// resolveOutboundProxyURL resolves `rawProxyID` into an explicit outbound proxy URL under a strict Fail-Closed contract:
//   - Returns `("", nil)` ONLY when `rawProxyID` is empty, `"direct"`, `"none"`, or `"default"` when `network-proxy`
//     reports `Direct: true` (or `proxyClient == nil` for `"default"`).
//   - Whenever an explicit `ProxyId` (`!= ""` and `!= "direct"`) — OR `"default"` when `network-proxy` has a non-direct
//     default proxy — fails resolution, times out, returns an empty/malformed URL, or `proxyClient == nil`, returns an
//     explicit error so callers abort immediately without ever leaking direct IP traffic!
func (h *Handler) resolveOutboundProxyURL(ctx context.Context, rawProxyID string) (string, error) {
	pid := strings.TrimSpace(rawProxyID)
	if pid == "" || strings.EqualFold(pid, "direct") || strings.EqualFold(pid, "none") {
		return "", nil
	}

	if strings.Contains(pid, "://") {
		pu, err := llmwire.ValidateOutboundProxyURL(pid)
		if err != nil || pu == nil {
			return "", fmt.Errorf("invalid explicit outbound proxy URL %q", pid)
		}
		return pu.String(), nil
	}

	if h.proxyClient == nil {
		if strings.EqualFold(pid, "default") {
			return "", nil
		}
		return "", fmt.Errorf("cannot resolve outbound proxy %q: network-proxy client is unavailable", pid)
	}

	pCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	res, err := h.proxyClient.ResolveLocalProxyEndpoint(pCtx, connect.NewRequest(&networkproxyv1.ResolveLocalProxyEndpointRequest{
		Target:  &commonv1.NodeTarget{NodeId: h.env.EffectiveNodeID()},
		ProxyId: pid,
	}))
	if err != nil {
		return "", fmt.Errorf("failed to resolve outbound proxy %q: %w", pid, err)
	}
	if res == nil || res.Msg == nil {
		return "", fmt.Errorf("outbound proxy %q returned empty resolution response", pid)
	}
	if res.Msg.GetDirect() {
		if !strings.EqualFold(pid, "default") {
			return "", fmt.Errorf("explicit outbound proxy %q unexpectedly resolved to direct", pid)
		}
		return "", nil
	}
	rawEndpoint := strings.TrimSpace(res.Msg.GetHttpProxyUrl())
	if rawEndpoint == "" {
		return "", fmt.Errorf("outbound proxy %q resolved to empty endpoint URL", pid)
	}
	pu, uErr := llmwire.ValidateOutboundProxyURL(rawEndpoint)
	if uErr != nil || pu == nil {
		return "", fmt.Errorf("outbound proxy %q returned invalid proxy URL %q", pid, rawEndpoint)
	}
	return pu.String(), nil
}

// buildOutboundHTTPClient creates an HTTP client for direct gateway probes (`PullChannelModels`, `SyncModelCatalog`).
// When `proxyURL == ""` (`direct`), `Transport.Proxy` is explicitly `nil` so ambient `HTTP_PROXY` / `HTTPS_PROXY`
// environment variables never leak traffic unexpectedly.
func buildOutboundHTTPClient(proxyURL string) (*http.Client, func(), error) {
	clean := strings.TrimSpace(proxyURL)
	var proxyFn func(*http.Request) (*url.URL, error) // Explicitly nil for direct connections
	if clean != "" && !strings.EqualFold(clean, "direct") {
		pu, err := llmwire.ValidateOutboundProxyURL(clean)
		if err != nil || pu == nil {
			return nil, func() {}, fmt.Errorf("invalid outbound proxy URL %q", clean)
		}
		proxyFn = http.ProxyURL(pu)
	}
	dialer := &net.Dialer{
		Timeout:   8 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	tr := &http.Transport{
		Proxy:                 proxyFn,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   8 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
	}
	return &http.Client{Transport: tr}, tr.CloseIdleConnections, nil
}

func (h *Handler) channelToProto(ch persistedModelChannel) *mgv1.ModelChannel {
	dialect := strings.TrimSpace(ch.DialectID)
	if dialect == "" {
		dialect = "openai-v1"
	}
	normURL, exact := llmwire.NormalizeEndpointURL(ch.RawBaseURL, dialect)

	var warnings []string
	if strings.TrimSpace(ch.Name) == "" {
		warnings = append(warnings, "missing_name")
	}
	if strings.TrimSpace(ch.RawBaseURL) == "" {
		warnings = append(warnings, "missing_base_url")
	}
	hasKey := strings.TrimSpace(ch.CredentialID) != "" && strings.TrimSpace(ch.MaskedAPIKey) != ""
	if !hasKey {
		warnings = append(warnings, "missing_api_key")
	}
	if len(ch.UsableModels) == 0 {
		warnings = append(warnings, "no_usable_models")
	}

	pulled := make([]*mgv1.ChannelPulledModel, 0, len(ch.PulledModels))
	for _, pm := range ch.PulledModels {
		if strings.TrimSpace(pm.ModelID) == "" {
			continue
		}
		cat := h.catalog.match(pm.ModelID)
		disp := strings.TrimSpace(pm.DisplayName)
		if disp == "" && cat != nil && cat.GetDisplayName() != "" {
			disp = cat.GetDisplayName()
		}
		if disp == "" {
			disp = pm.ModelID
		}
		pulled = append(pulled, &mgv1.ChannelPulledModel{
			ModelId:     pm.ModelID,
			DisplayName: disp,
			OwnedBy:     pm.OwnedBy,
			Catalog:     cat,
		})
	}

	usable := make([]*mgv1.ChannelUsableModel, 0, len(ch.UsableModels))
	for _, um := range ch.UsableModels {
		if strings.TrimSpace(um.ModelID) == "" {
			continue
		}
		cat := h.catalog.match(um.ModelID)
		effDialect := dialect
		if strings.TrimSpace(um.DialectOverride) != "" {
			effDialect = strings.TrimSpace(um.DialectOverride)
		}
		modelNormURL, _ := llmwire.NormalizeEndpointURL(ch.RawBaseURL, effDialect)

		ctxWin := um.ContextWindow
		maxOut := um.MaxOutputTokens
		rMode := um.ReasoningMode
		rLevels := slices.Clone(um.ReasoningEffortLevels)
		defEff := um.DefaultEffort
		defBudget := um.DefaultThinkingBudget
		vision := um.SupportsVision
		tools := um.SupportsTools
		audio := um.SupportsAudio
		pdf := um.SupportsPDF
		cache := um.SupportsPromptCache
		vendor := um.Vendor
		disp := strings.TrimSpace(um.DisplayName)

		if !um.HasCustomOverrides {
			if cat != nil {
				// No custom overrides = the model follows the catalog: what was copied in when it was added is only
				// a fallback for what the catalog does not say (a later catalog sync must reach it, e.g. new effort
				// levels).
				if c := cat.GetContextWindow(); c > 0 {
					ctxWin = c
				}
				if m := cat.GetMaxOutputTokens(); m > 0 {
					maxOut = m
				}
				if r := cat.GetReasoningMode(); r != "" {
					rMode = r
					rLevels = slices.Clone(cat.GetReasoningEffortLevels())
					defEff = cat.GetDefaultReasoningEffort()
					defBudget = cat.GetDefaultThinkingBudget()
				}
				vision = cat.GetSupportsVision()
				tools = cat.GetSupportsTools()
				audio = cat.GetSupportsAudio()
				pdf = cat.GetSupportsPdf()
				cache = cat.GetSupportsPromptCache()
				if vendor == "" {
					vendor = cat.GetVendor()
				}
				if disp == "" {
					disp = cat.GetDisplayName()
				}
			} else {
				vision = true
				tools = true
			}
		}
		if disp == "" {
			disp = um.ModelID
		}
		if rMode == "" {
			rMode = "disabled"
		}
		var mWarns []string
		if um.ExtraHeadersJSON != "" {
			var tmp map[string]any
			if json.Unmarshal([]byte(um.ExtraHeadersJSON), &tmp) != nil {
				mWarns = append(mWarns, "invalid_extra_headers_json")
			}
		}
		if um.ExtraBodyJSON != "" {
			var tmp map[string]any
			if json.Unmarshal([]byte(um.ExtraBodyJSON), &tmp) != nil {
				mWarns = append(mWarns, "invalid_extra_body_json")
			}
		}

		matchedID := ""
		matchKind := "unmatched"
		if cat != nil {
			matchedID = cat.GetCatalogId()
			matchKind = cat.GetMatchKind()
		}

		compVis := true
		if um.ComposerVisible != nil {
			compVis = *um.ComposerVisible
		}
		usable = append(usable, &mgv1.ChannelUsableModel{
			ModelId:                um.ModelID,
			DisplayName:            disp,
			DialectOverride:        um.DialectOverride,
			NormalizedEndpointUrl:  modelNormURL,
			ContextWindow:          ctxWin,
			MaxOutputTokens:        maxOut,
			ReasoningMode:          rMode,
			ReasoningEffortLevels:  rLevels,
			DefaultReasoningEffort: defEff,
			DefaultThinkingBudget:  defBudget,
			SupportsVision:         vision,
			SupportsTools:          tools,
			SupportsAudio:          audio,
			SupportsPdf:            pdf,
			SupportsPromptCache:    cache,
			Vendor:                 vendor,
			CatalogMatchedId:       matchedID,
			CatalogMatchKind:       matchKind,
			HasCustomOverrides:     um.HasCustomOverrides,
			ExtraHeadersJson:       um.ExtraHeadersJSON,
			ExtraBodyJson:          um.ExtraBodyJSON,
			ValidationWarnings:     mWarns,
			UseWebsocketTransport:  um.UseWebSocketTransport,
			EnableNativeWebSearch:  um.EnableNativeWebSearch,
			EnableNativeImageGen:   um.EnableNativeImageGen,
			ComposerVisible:        &compVis,
			DisableStreaming:       um.DisableStreaming,
			JevLongContext:         um.Decision.LongContext, JevAllowImages: um.Decision.AllowImages,
			JevPreferMultipart: um.Decision.PreferMultipart, JevCompressZstd: um.Decision.CompressZstd,
		})
	}

	return &mgv1.ModelChannel{
		ChannelId:            ch.ChannelID,
		Name:                 ch.Name,
		DialectId:            dialect,
		RawBaseUrl:           ch.RawBaseURL,
		NormalizedPreviewUrl: normURL,
		ExactEndpoint:        exact,
		HasApiKey:            hasKey,
		MaskedApiKey:         ch.MaskedAPIKey,
		ProxyId:              ch.ProxyID,
		Enabled:              ch.Enabled,
		PulledModels:         pulled,
		UsableModels:         usable,
		ValidationWarnings:   warnings,
		LastPullError:        ch.LastPullError,
		LastPulledAtUnixMs:   ch.LastPulledAtUnixMs,
		UpdatedAtUnixMs:      ch.UpdatedAtUnixMs,
		SortOrder:            ch.SortOrder,
	}
}
