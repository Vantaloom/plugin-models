package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/transport"
)

const (
	vmhChannelID           = "ch_official_vmh"
	vmhJevChannelID        = "ch_official_vmh_jev"
	vmhJevModelID          = "vmh-jev-judge"
	vmhDynamicCredentialID = "vmh://active-hub-token"
	vmhCloudCapability     = "vmh.cloud"
)

type vmhCloudStatus struct {
	Available    bool            `json:"available"`
	HubEndpoint  string          `json:"hubEndpoint"`
	LLMBaseURL   string          `json:"llmBaseUrl"`
	JevAvailable bool            `json:"jevAvailable"`
	JevBaseURL   string          `json:"jevBaseUrl"`
	Token        string          `json:"token"`
	ChannelName  string          `json:"channelName"`
	Models       []vmhCloudModel `json:"models"`
}

type vmhCloudModel struct {
	ID            string `json:"id"`
	DisplayName   string `json:"displayName"`
	Protocol      string `json:"protocol"`
	Vendor        string `json:"vendor"`
	ContextWindow uint32 `json:"contextWindow"`
	SupportsTools bool   `json:"supportsTools"`
}

func vmhProtocolToDialect(protocol string) string {
	switch strings.ToLower(strings.TrimSpace(protocol)) {
	case "anthropic", "anthropic-messages":
		return "anthropic-messages"
	case "responses", "openai-responses":
		return "openai-responses"
	default:
		return "openai-chat"
	}
}

func (h *Handler) fetchDynamicVMHStatus(ctx context.Context) (vmhCloudStatus, bool) {
	if strings.TrimSpace(h.env.KernelURL) == "" && strings.TrimSpace(h.kernelURL) == "" {
		return vmhCloudStatus{}, false
	}
	baseURL := strings.TrimRight(firstNonEmptyStr(h.env.KernelURL, h.kernelURL), "/")
	var hc *http.Client
	if h.env.KernelURL != "" {
		hc = h.env.CapabilityClient(vmhCloudCapability)
	} else {
		hc = transport.CapabilityHTTPClient(h.internalClient, vmhCloudCapability, h.internalToken, "core.model-gateway")
	}
	qCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(qCtx, http.MethodPost, baseURL+"/internal/vmh/v1/status", bytes.NewReader([]byte("{}")))
	if err != nil {
		return vmhCloudStatus{}, false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		return vmhCloudStatus{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return vmhCloudStatus{}, false
	}
	var st vmhCloudStatus
	if json.NewDecoder(resp.Body).Decode(&st) != nil || !st.Available || strings.TrimSpace(st.LLMBaseURL) == "" || strings.TrimSpace(st.Token) == "" {
		return vmhCloudStatus{}, false
	}
	return st, true
}

func (h *Handler) resolveDynamicVMHToken(ctx context.Context) (string, error) {
	st, ok := h.fetchDynamicVMHStatus(ctx)
	if !ok {
		return "", errors.New("VMH 官方渠道当前不可用：请确认已启用 official.vmh 且已登录 Hub 账号")
	}
	return st.Token, nil
}

func (h *Handler) dynamicVMHChannelsProto(ctx context.Context) []*mgv1.ModelChannel {
	st, ok := h.fetchDynamicVMHStatus(ctx)
	if !ok {
		return nil
	}
	name := strings.TrimSpace(st.ChannelName)
	if name == "" {
		name = "VMH 官方聚合"
	}
	var out []*mgv1.ModelChannel
	nowMs := time.Now().UnixMilli()

	pulled := make([]persistedChannelPulledModel, 0, len(st.Models))
	usable := make([]persistedChannelUsableModel, 0, len(st.Models))
	for _, m := range st.Models {
		mid := strings.TrimSpace(m.ID)
		if mid == "" {
			continue
		}
		disp := firstNonEmptyStr(m.DisplayName, mid)
		vendor := firstNonEmptyStr(m.Vendor, "vantaloom")
		ctxWin := m.ContextWindow
		if ctxWin == 0 {
			ctxWin = 128000
		}
		pulled = append(pulled, persistedChannelPulledModel{
			ModelID:     mid,
			DisplayName: disp,
			OwnedBy:     vendor,
		})
		usable = append(usable, persistedChannelUsableModel{
			ModelID:            mid,
			DisplayName:        disp,
			Vendor:             vendor,
			ContextWindow:      ctxWin,
			SupportsTools:      m.SupportsTools,
			SupportsVision:     true,
			HasCustomOverrides: true,
		})
	}
	if len(usable) > 0 {
		out = append(out, h.channelToProto(persistedModelChannel{
			ChannelID:       vmhChannelID,
			Name:            name,
			DialectID:       "openai-v1",
			RawBaseURL:      st.LLMBaseURL,
			Enabled:         true,
			CredentialID:    vmhDynamicCredentialID,
			MaskedAPIKey:    "Hub OAuth",
			PulledModels:    pulled,
			UsableModels:    usable,
			UpdatedAtUnixMs: nowMs,
		}))
	}

	if st.JevAvailable && strings.TrimSpace(st.JevBaseURL) != "" {
		out = append(out, h.channelToProto(persistedModelChannel{
			ChannelID:    vmhJevChannelID,
			Name:         "VMH 官方 JEV 判据",
			DialectID:    "typesafe-systemone",
			RawBaseURL:   st.JevBaseURL,
			Enabled:      true,
			CredentialID: vmhDynamicCredentialID,
			MaskedAPIKey: "Hub OAuth",
			PulledModels: []persistedChannelPulledModel{{
				ModelID:     vmhJevModelID,
				DisplayName: "VMH JEV Cloud Judge",
				OwnedBy:     "vantaloom",
			}},
			UsableModels: []persistedChannelUsableModel{{
				ModelID:            vmhJevModelID,
				DisplayName:        "VMH JEV Cloud Judge",
				Vendor:             "vantaloom",
				ContextWindow:      64000,
				SupportsVision:     true,
				HasCustomOverrides: true,
			}},
			UpdatedAtUnixMs: nowMs,
		}))
	}
	return out
}

// matchDynamicVMHRoute resolves `ch_official_vmh::<model>` and `ch_official_vmh_jev::vmh-jev-judge`
// strictly when `official.vmh` is active & signed into Hub. Never merges into bare failover routes
// and immediately returns false when disabled/uninstalled/signed-out.
func (h *Handler) matchDynamicVMHRoute(ctx context.Context, requestedModel string) (persistedRoute, bool) {
	trimmed := strings.TrimSpace(requestedModel)
	if trimmed == vmhJevChannelID+"::"+vmhJevModelID {
		st, ok := h.fetchDynamicVMHStatus(ctx)
		if !ok || !st.JevAvailable || strings.TrimSpace(st.JevBaseURL) == "" {
			return persistedRoute{}, false
		}
		return persistedRoute{
			RouteID:      channelRoutePfx + trimmed,
			ModelPattern: trimmed,
			DisplayName:  "VMH JEV Cloud Judge · VMH",
			Enabled:      true,
			Targets: []persistedTarget{{
				TargetID:      "tgt_vmh_jev_judge",
				ChannelID:     vmhJevChannelID,
				DialectID:     "typesafe-systemone",
				BaseURL:       st.JevBaseURL,
				UpstreamModel: vmhJevModelID,
				CredentialID:  vmhDynamicCredentialID,
				Priority:      1,
				Weight:        100,
				Enabled:       true,
				VendorHint:    "vantaloom",
			}},
			UpdatedAtUnixMs: time.Now().UnixMilli(),
		}, true
	}

	const pfx = vmhChannelID + "::"
	if !strings.HasPrefix(trimmed, pfx) {
		return persistedRoute{}, false
	}
	wantModel := strings.TrimSpace(strings.TrimPrefix(trimmed, pfx))
	if wantModel == "" {
		return persistedRoute{}, false
	}
	st, ok := h.fetchDynamicVMHStatus(ctx)
	if !ok {
		return persistedRoute{}, false
	}
	var matched *vmhCloudModel
	for i := range st.Models {
		if st.Models[i].ID == wantModel {
			matched = &st.Models[i]
			break
		}
	}
	if matched == nil {
		return persistedRoute{}, false
	}
	dialect := vmhProtocolToDialect(matched.Protocol)
	baseURL := st.LLMBaseURL
	if dialect == "anthropic-messages" {
		baseURL = strings.TrimSuffix(strings.TrimRight(baseURL, "/"), "/v1")
	}
	return persistedRoute{
		RouteID:      channelRoutePfx + trimmed,
		ModelPattern: trimmed,
		DisplayName:  firstNonEmptyStr(matched.DisplayName, wantModel) + " · VMH",
		Enabled:      true,
		Targets: []persistedTarget{{
			TargetID:           "tgt_vmh_" + sanitizeToken(wantModel),
			ChannelID:          vmhChannelID,
			DialectID:          dialect,
			BaseURL:            baseURL,
			UpstreamModel:      wantModel,
			CredentialID:       vmhDynamicCredentialID,
			Priority:           1,
			Weight:             100,
			Enabled:            true,
			VendorHint:         firstNonEmptyStr(matched.Vendor, "vantaloom"),
			RejectsNativeTools: !matched.SupportsTools,
		}},
		UpdatedAtUnixMs: time.Now().UnixMilli(),
	}, true
}
