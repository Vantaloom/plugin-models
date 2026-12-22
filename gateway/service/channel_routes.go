package service

import (
	"encoding/json"
	"strings"
	"time"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// syncChannelsIntoRoutes materializes enabled `ModelChannel` usable models into `persistedRoute`s
// (both `<channelId>::<modelId>` qualified routes and bare `<modelId>` failover routes) while preserving
// any user non-channel routes.
func (h *Handler) syncChannelsIntoRoutes(st *persistedState) {
	nowMs := time.Now().UnixMilli()
	var manualRoutes []persistedRoute
	for _, rt := range st.Routes {
		if !strings.HasPrefix(rt.RouteID, channelRoutePfx) {
			manualRoutes = append(manualRoutes, rt)
		}
	}

	var channelRoutes []persistedRoute
	bareByModel := make(map[string]*persistedRoute)
	var bareOrder []string

	var capOverrides []persistedModelCapabilityOverride
	for _, co := range st.ModelCapabilityOverrides {
		if !strings.HasPrefix(co.ModelPattern, channelRoutePfx) && !strings.Contains(co.ModelPattern, "::") {
			capOverrides = append(capOverrides, co)
		}
	}

	for chIdx, ch := range st.Channels {
		if !ch.Enabled || strings.TrimSpace(ch.RawBaseURL) == "" || len(ch.UsableModels) == 0 {
			continue
		}
		protoCh := h.channelToProto(ch)
		baseDialect := protoCh.GetDialectId()
		for _, um := range protoCh.GetUsableModels() {
			mid := strings.TrimSpace(um.GetModelId())
			if mid == "" {
				continue
			}
			effDialect := baseDialect
			if baseDialect != "typesafe-systemone" && strings.TrimSpace(um.GetDialectOverride()) != "" {
				effDialect = strings.TrimSpace(um.GetDialectOverride())
			}
			var extraHdrs map[string]string
			if rawH := strings.TrimSpace(um.GetExtraHeadersJson()); rawH != "" {
				_ = json.Unmarshal([]byte(rawH), &extraHdrs)
			}
			qualID := ch.ChannelID + "::" + mid
			transportMode := mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_UNSPECIFIED
			if effDialect == "openai-responses" && um.GetUseWebsocketTransport() {
				transportMode = mgv1.UpstreamTransportMode_UPSTREAM_TRANSPORT_MODE_WEBSOCKET
			}
			targetSpec := persistedTarget{
				TargetID:              "tgt_" + ch.ChannelID + "_" + sanitizeToken(mid),
				ChannelID:             ch.ChannelID,
				DialectID:             effDialect,
				BaseURL:               ch.RawBaseURL,
				UpstreamModel:         mid,
				CredentialID:          ch.CredentialID,
				ExtraHeaders:          extraHdrs,
				Priority:              uint32(chIdx + 1),
				Weight:                100,
				Enabled:               true,
				TransportMode:         transportMode,
				VendorHint:            um.GetVendor(),
				ProxyID:               ch.ProxyID,
				EnableNativeWebSearch: um.GetEnableNativeWebSearch(),
				EnableNativeImageGen:  um.GetEnableNativeImageGen(),
				ExtraBodyJSON:         strings.TrimSpace(um.GetExtraBodyJson()),
				DisableStreaming:      um.GetDisableStreaming(),
				Decision:              decisionSettings(um),
				// Every way of adding a usable model writes the capability as true; false is the user's choice.
				RejectsNativeTools: !um.GetSupportsTools(),
			}
			dispLabel := um.GetDisplayName()
			if strings.TrimSpace(ch.Name) != "" {
				dispLabel = dispLabel + " · " + strings.TrimSpace(ch.Name)
			}
			channelRoutes = append(channelRoutes, persistedRoute{
				RouteID:         channelRoutePfx + qualID,
				ModelPattern:    qualID,
				DisplayName:     dispLabel,
				Targets:         []persistedTarget{targetSpec},
				Enabled:         true,
				UpdatedAtUnixMs: nowMs,
			})

			if existingBare, ok := bareByModel[mid]; ok {
				existingBare.Targets = append(existingBare.Targets, targetSpec)
			} else {
				bareCopy := &persistedRoute{
					RouteID:         channelRoutePfx + "bare:" + mid,
					ModelPattern:    mid,
					DisplayName:     um.GetDisplayName(),
					Targets:         []persistedTarget{targetSpec},
					Enabled:         true,
					UpdatedAtUnixMs: nowMs,
				}
				bareByModel[mid] = bareCopy
				bareOrder = append(bareOrder, mid)
			}

			supportsThinking := um.GetReasoningMode() != "" && um.GetReasoningMode() != "disabled"
			vVis := um.GetSupportsVision()
			vTools := um.GetSupportsTools()
			capOverrides = append(capOverrides, persistedModelCapabilityOverride{
				ModelPattern:     qualID,
				MaxContextTokens: um.GetContextWindow(),
				MaxOutputTokens:  um.GetMaxOutputTokens(),
				SupportsThinking: &supportsThinking,
				SupportsVision:   &vVis,
				SupportsTools:    &vTools,
			})
		}
	}

	for _, mid := range bareOrder {
		channelRoutes = append(channelRoutes, *bareByModel[mid])
	}
	st.Routes = append(manualRoutes, channelRoutes...)
	st.ModelCapabilityOverrides = capOverrides
}

func sanitizeToken(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func maskAPIKey(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if len(s) <= 8 {
		return "••••"
	}
	return s[:4] + "••••" + s[len(s)-4:]
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
