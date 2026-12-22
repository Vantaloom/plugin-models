package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
	"vantaloom.dev/sdk/go/textclip"
)

// PullChannelModels probes the upstream endpoint using the channel's selected protocol dialect & network proxy.
// Fails closed immediately with an explicit ConnectRPC error if the configured outbound proxy cannot be resolved.
func (h *Handler) PullChannelModels(
	ctx context.Context,
	req *connect.Request[mgv1.PullChannelModelsRequest],
) (*connect.Response[mgv1.PullChannelModelsResponse], error) {
	chID := strings.TrimSpace(req.Msg.GetChannelId())
	st, _ := h.store.Get()
	var targetCh persistedModelChannel
	found := false
	for _, c := range st.Channels {
		if c.ChannelID == chID {
			targetCh = c
			found = true
			break
		}
	}
	if !found {
		return nil, connect.NewError(connect.CodeNotFound, fmt.Errorf("channel %q not found", chID))
	}

	proxyURL, pErr := h.resolveOutboundProxyURL(ctx, targetCh.ProxyID)
	if pErr != nil {
		nowMs := time.Now().UnixMilli()
		_, rev, _ := h.store.Update(0, func(cur persistedState) (persistedState, error) {
			for i := range cur.Channels {
				if cur.Channels[i].ChannelID == chID {
					cur.Channels[i].LastPullError = pErr.Error()
					cur.Channels[i].LastPulledAtUnixMs = nowMs
					break
				}
			}
			return cur, nil
		})
		h.revSeq.Store(rev)
		return nil, connect.NewError(connect.CodeFailedPrecondition, pErr)
	}

	if strings.TrimSpace(targetCh.RawBaseURL) == "" {
		return connect.NewResponse(&mgv1.PullChannelModelsResponse{
			Channel:      h.channelToProto(targetCh),
			Ok:           false,
			ErrorMessage: "请先填写该渠道的 Base URL",
		}), nil
	}

	apiKey := ""
	if targetCh.CredentialID != "" {
		var secErr error
		apiKey, secErr = h.resolveSecret(ctx, targetCh.CredentialID)
		if secErr != nil {
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("decrypt channel API key: %w", secErr))
		}
	}

	pCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	var discovered []persistedChannelPulledModel
	var pullErrMsg string

	dCli := h.dialectClient(targetCh.DialectID)
	if dCli != nil {
		res, err := dCli.ListDialectModels(pCtx, connect.NewRequest(&mgv1.ListDialectModelsRequest{
			Target: &mgv1.DialectUpstreamTarget{
				DialectId:        targetCh.DialectID,
				BaseUrl:          targetCh.RawBaseURL,
				ApiKey:           apiKey,
				OutboundProxyUrl: proxyURL,
			},
		}))
		if err == nil && res.Msg != nil && len(res.Msg.GetModels()) > 0 {
			seen := make(map[string]bool)
			for _, m := range res.Msg.GetModels() {
				id := strings.TrimSpace(m.GetId())
				if id == "" || seen[id] {
					continue
				}
				seen[id] = true
				discovered = append(discovered, persistedChannelPulledModel{
					ModelID:     id,
					DisplayName: strings.TrimSpace(m.GetDisplayName()),
					OwnedBy:     strings.TrimSpace(m.GetOwnedBy()),
				})
			}
		} else if err != nil {
			pullErrMsg = err.Error()
		}
	}

	if len(discovered) == 0 {
		modelsURL, _ := llmwire.NormalizeEndpointURL(targetCh.RawBaseURL, "models")
		hc, closeIdle, cErr := buildOutboundHTTPClient(proxyURL)
		if cErr != nil {
			return nil, connect.NewError(connect.CodeFailedPrecondition, cErr)
		}
		defer closeIdle()

		hReq, rErr := http.NewRequestWithContext(pCtx, http.MethodGet, modelsURL, nil)
		if rErr != nil {
			pullErrMsg = rErr.Error()
		} else {
			hReq.Header.Set("Accept", "application/json")
			hReq.Header.Set("anthropic-version", "2023-06-01")
			if apiKey != "" {
				hReq.Header.Set("Authorization", "Bearer "+apiKey)
				hReq.Header.Set("x-api-key", apiKey)
			}
			resp, dErr := hc.Do(hReq)
			if dErr != nil {
				pullErrMsg = "请求上游模型列表失败：" + dErr.Error()
			} else {
				body, _ := llmwire.ReadHTTPBodyBounded(resp, 4<<20)
				_ = resp.Body.Close()
				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					snippet := strings.TrimSpace(string(body))
					snippet = textclip.Clip(snippet, 160)
					pullErrMsg = fmt.Sprintf("上游 %s 返回 HTTP %d %s", modelsURL, resp.StatusCode, snippet)
				} else {
					var parsed struct {
						Data []struct {
							ID          string `json:"id"`
							DisplayName string `json:"display_name"`
							OwnedBy     string `json:"owned_by"`
						} `json:"data"`
						Models []struct {
							ID          string `json:"id"`
							Name        string `json:"name"`
							DisplayName string `json:"displayName"`
						} `json:"models"`
					}
					_ = json.Unmarshal(body, &parsed)
					seen := make(map[string]bool)
					for _, m := range parsed.Data {
						id := strings.TrimSpace(m.ID)
						if id != "" && !seen[id] {
							seen[id] = true
							discovered = append(discovered, persistedChannelPulledModel{
								ModelID:     id,
								DisplayName: strings.TrimSpace(m.DisplayName),
								OwnedBy:     strings.TrimSpace(m.OwnedBy),
							})
						}
					}
					for _, m := range parsed.Models {
						id := strings.TrimPrefix(strings.TrimSpace(firstNonEmptyStr(m.ID, m.Name)), "models/")
						if id != "" && !seen[id] {
							seen[id] = true
							discovered = append(discovered, persistedChannelPulledModel{
								ModelID:     id,
								DisplayName: strings.TrimSpace(m.DisplayName),
							})
						}
					}
					if len(discovered) == 0 {
						pullErrMsg = "上游返回了空模型列表，你仍可在右侧直接手动输入添加模型 ID。"
					} else {
						pullErrMsg = ""
					}
				}
			}
		}
	}

	nowMs := time.Now().UnixMilli()
	var updatedCh persistedModelChannel
	_, rev, _ := h.store.Update(0, func(cur persistedState) (persistedState, error) {
		for i := range cur.Channels {
			if cur.Channels[i].ChannelID == chID {
				if len(discovered) > 0 {
					cur.Channels[i].PulledModels = discovered
					cur.Channels[i].LastPullError = ""
				} else {
					cur.Channels[i].LastPullError = pullErrMsg
				}
				cur.Channels[i].LastPulledAtUnixMs = nowMs
				updatedCh = cur.Channels[i]
				break
			}
		}
		return cur, nil
	})
	h.revSeq.Store(rev)

	return connect.NewResponse(&mgv1.PullChannelModelsResponse{
		Resource:     h.resMetaAt(rev, nowMs),
		Channel:      h.channelToProto(updatedCh),
		Ok:           len(discovered) > 0,
		ErrorMessage: pullErrMsg,
	}), nil
}
