package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/config"
)

func (h *Handler) ListModelChannels(
	ctx context.Context,
	_ *connect.Request[mgv1.ListModelChannelsRequest],
) (*connect.Response[mgv1.ListModelChannelsResponse], error) {
	dRes, _ := h.ListDialects(ctx, connect.NewRequest(&mgv1.ListDialectsRequest{}))
	var dialects []*mgv1.DialectDescriptor
	if dRes != nil && dRes.Msg != nil {
		for _, d := range dRes.Msg.GetDialects() {
			if d.GetDialectId() == "openai-chat" || d.GetDialectId() == "anthropic-messages" {
				continue
			}
			dialects = append(dialects, d)
		}
	}

	st, rev := h.store.Get()
	vmhChs := h.dynamicVMHChannelsProto(ctx)
	channels := make([]*mgv1.ModelChannel, 0, len(st.Channels)+len(vmhChs))
	channels = append(channels, vmhChs...)
	for _, ch := range st.Channels {
		channels = append(channels, h.channelToProto(ch))
	}
	return connect.NewResponse(&mgv1.ListModelChannelsResponse{
		Resource:      h.resMetaAt(rev, time.Now().UnixMilli()),
		Channels:      channels,
		Dialects:      dialects,
		CatalogStatus: h.catalogStatusProto(st.CatalogSettings),
		RetrySettings: retrySettingsToProto(st.RetrySettings),
	}), nil
}

func (h *Handler) UpsertModelChannel(
	ctx context.Context,
	req *connect.Request[mgv1.UpsertModelChannelRequest],
) (*connect.Response[mgv1.UpsertModelChannelResponse], error) {
	in := req.Msg.GetChannel()
	if in == nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("channel is required"))
	}
	chID := strings.TrimSpace(in.GetChannelId())
	if chID == "" {
		chID = fmt.Sprintf("ch_%d", time.Now().UnixMilli())
	}
	credID := channelCredPfx + sanitizeToken(chID)
	nowMs := time.Now().UnixMilli()

	newPlainKey := strings.TrimSpace(req.Msg.GetApiKeyPlaintext())
	clearKey := req.Msg.GetClearApiKey()
	secretRef := config.SecretRef("vault://model-gateway/" + credID)
	if clearKey && h.vault != nil {
		_ = h.vault.DeleteSecret(ctx, secretRef)
	} else if newPlainKey != "" && h.vault != nil {
		putRef, err := h.vault.PutSecret(ctx, "model-gateway", credID, []byte(newPlainKey))
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, err)
		}
		secretRef = putRef
	}

	var saved persistedModelChannel
	_, rev, err := h.store.Update(0, func(cur persistedState) (persistedState, error) {
		var prev persistedModelChannel
		prevIdx := -1
		for i, c := range cur.Channels {
			if c.ChannelID == chID {
				prev = c
				prevIdx = i
				break
			}
		}

		nextCredID := prev.CredentialID
		nextMasked := prev.MaskedAPIKey
		if clearKey {
			nextCredID = ""
			nextMasked = ""
		} else if newPlainKey != "" {
			nextCredID = credID
			nextMasked = maskAPIKey(newPlainKey)
			refStr := string(secretRef)
			foundCred := false
			for ci := range cur.Credentials {
				if cur.Credentials[ci].CredentialID == credID {
					cur.Credentials[ci].MaskedPreview = nextMasked
					cur.Credentials[ci].SecretRef = refStr
					cur.Credentials[ci].UpdatedAtUnixMs = nowMs
					foundCred = true
					break
				}
			}
			if !foundCred {
				cur.Credentials = append(cur.Credentials, persistedCredential{
					CredentialID:    credID,
					Label:           "Channel " + chID,
					MaskedPreview:   nextMasked,
					SecretRef:       refStr,
					UpdatedAtUnixMs: nowMs,
				})
			}
		}

		pulled := prev.PulledModels
		if in.PulledModels != nil {
			pulled = make([]persistedChannelPulledModel, 0, len(in.GetPulledModels()))
			seenP := make(map[string]bool)
			for _, pm := range in.GetPulledModels() {
				id := strings.TrimSpace(pm.GetModelId())
				if id == "" || seenP[id] {
					continue
				}
				seenP[id] = true
				pulled = append(pulled, persistedChannelPulledModel{
					ModelID:     id,
					DisplayName: strings.TrimSpace(pm.GetDisplayName()),
					OwnedBy:     strings.TrimSpace(pm.GetOwnedBy()),
				})
			}
		}

		usable := make([]persistedChannelUsableModel, 0, len(in.GetUsableModels()))
		seenU := make(map[string]bool)
		for _, um := range in.GetUsableModels() {
			id := strings.TrimSpace(um.GetModelId())
			if id == "" || seenU[id] {
				continue
			}
			seenU[id] = true
			var compVisPtr *bool
			if um.ComposerVisible != nil {
				v := um.GetComposerVisible()
				compVisPtr = &v
			}
			usable = append(usable, persistedChannelUsableModel{
				ModelID:               id,
				DisplayName:           strings.TrimSpace(um.GetDisplayName()),
				DialectOverride:       strings.TrimSpace(um.GetDialectOverride()),
				ContextWindow:         um.GetContextWindow(),
				MaxOutputTokens:       um.GetMaxOutputTokens(),
				ReasoningMode:         strings.TrimSpace(um.GetReasoningMode()),
				ReasoningEffortLevels: slices.Clone(um.GetReasoningEffortLevels()),
				DefaultEffort:         strings.TrimSpace(um.GetDefaultReasoningEffort()),
				DefaultThinkingBudget: um.GetDefaultThinkingBudget(),
				SupportsVision:        um.GetSupportsVision(),
				SupportsTools:         um.GetSupportsTools(),
				SupportsAudio:         um.GetSupportsAudio(),
				SupportsPDF:           um.GetSupportsPdf(),
				SupportsPromptCache:   um.GetSupportsPromptCache(),
				Vendor:                strings.TrimSpace(um.GetVendor()),
				HasCustomOverrides:    um.GetHasCustomOverrides(),
				ExtraHeadersJSON:      strings.TrimSpace(um.GetExtraHeadersJson()),
				ExtraBodyJSON:         strings.TrimSpace(um.GetExtraBodyJson()),
				UseWebSocketTransport: um.GetUseWebsocketTransport(),
				EnableNativeWebSearch: um.GetEnableNativeWebSearch(),
				EnableNativeImageGen:  um.GetEnableNativeImageGen(),
				ComposerVisible:       compVisPtr,
				DisableStreaming:      um.GetDisableStreaming(),
				Decision:              decisionSettings(um),
			})
		}

		dialect := strings.TrimSpace(in.GetDialectId())
		if dialect == "" {
			dialect = prev.DialectID
		}
		if dialect == "" {
			dialect = "openai-v1"
		}

		saved = persistedModelChannel{
			ChannelID:          chID,
			Name:               strings.TrimSpace(in.GetName()),
			DialectID:          dialect,
			RawBaseURL:         strings.TrimSpace(in.GetRawBaseUrl()),
			ProxyID:            strings.TrimSpace(in.GetProxyId()),
			Enabled:            in.GetEnabled(),
			CredentialID:       nextCredID,
			MaskedAPIKey:       nextMasked,
			PulledModels:       pulled,
			UsableModels:       usable,
			LastPullError:      prev.LastPullError,
			LastPulledAtUnixMs: prev.LastPulledAtUnixMs,
			UpdatedAtUnixMs:    nowMs,
			SortOrder:          in.GetSortOrder(),
		}
		if prevIdx >= 0 {
			cur.Channels[prevIdx] = saved
		} else {
			cur.Channels = append(cur.Channels, saved)
		}
		h.syncChannelsIntoRoutes(&cur)
		pruneRetryOverrides(&cur, nowMs)
		return cur, nil
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	h.resetHealthForChannel(chID)
	h.revSeq.Store(rev)
	return connect.NewResponse(&mgv1.UpsertModelChannelResponse{
		Resource: h.resMetaAt(rev, nowMs),
		Channel:  h.channelToProto(saved),
	}), nil
}

func (h *Handler) resetHealthForChannel(chID string) {
	tok := sanitizeToken(chID)
	if tok == "" {
		return
	}
	h.healthMu.Lock()
	for k := range h.health {
		if strings.Contains(k, tok) {
			delete(h.health, k)
		}
	}
	h.healthMu.Unlock()
}

func (h *Handler) DeleteModelChannel(
	ctx context.Context,
	req *connect.Request[mgv1.DeleteModelChannelRequest],
) (*connect.Response[mgv1.DeleteModelChannelResponse], error) {
	chID := strings.TrimSpace(req.Msg.GetChannelId())
	if chID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("channel_id is required"))
	}
	var credToDel string
	var deleted bool
	_, rev, err := h.store.Update(0, func(cur persistedState) (persistedState, error) {
		next := make([]persistedModelChannel, 0, len(cur.Channels))
		for _, c := range cur.Channels {
			if c.ChannelID == chID {
				deleted = true
				credToDel = c.CredentialID
				continue
			}
			next = append(next, c)
		}
		cur.Channels = next
		if credToDel != "" {
			nextCreds := make([]persistedCredential, 0, len(cur.Credentials))
			for _, cr := range cur.Credentials {
				if cr.CredentialID != credToDel {
					nextCreds = append(nextCreds, cr)
				}
			}
			cur.Credentials = nextCreds
		}
		h.syncChannelsIntoRoutes(&cur)
		pruneRetryOverrides(&cur, time.Now().UnixMilli())
		return cur, nil
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	if credToDel != "" && h.vault != nil {
		_ = h.vault.DeleteSecret(ctx, config.SecretRef("vault://model-gateway/"+credToDel))
	}
	h.revSeq.Store(rev)
	return connect.NewResponse(&mgv1.DeleteModelChannelResponse{
		Resource: h.resMetaAt(rev, time.Now().UnixMilli()),
		Deleted:  deleted,
	}), nil
}

func (h *Handler) GetModelChannelApiKey(
	ctx context.Context,
	req *connect.Request[mgv1.GetModelChannelApiKeyRequest],
) (*connect.Response[mgv1.GetModelChannelApiKeyResponse], error) {
	chID := strings.TrimSpace(req.Msg.GetChannelId())
	if chID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("channel_id is required"))
	}
	st, _ := h.store.Get()
	for _, ch := range st.Channels {
		if ch.ChannelID == chID {
			plain, err := h.resolveSecret(ctx, ch.CredentialID)
			if err != nil {
				return nil, connect.NewError(connect.CodeNotFound, err)
			}
			return connect.NewResponse(&mgv1.GetModelChannelApiKeyResponse{
				ChannelId:       chID,
				ApiKeyPlaintext: plain,
			}), nil
		}
	}
	return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("channel %q not found", chID))
}
