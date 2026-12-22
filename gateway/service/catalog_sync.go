package service

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"connectrpc.com/connect"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/fsutil"
	"vantaloom.dev/sdk/go/llmwire"
)

func (h *Handler) catalogStatusProto(cfg persistedCatalogSettings) *mgv1.ModelCatalogStatus {
	count, ver, usingBundled := h.catalog.stats()
	sha := strings.TrimSpace(cfg.ActiveCommitSHA)
	if sha == "" {
		sha = ver
	}
	return &mgv1.ModelCatalogStatus{
		ModelCount:           count,
		ActiveCommitSha:      sha,
		SourceRepo:           catalogSourceRepo,
		AutoSyncEnabled:      cfg.AutoSyncEnabled,
		SyncProxyId:          cfg.SyncProxyID,
		LastSyncedAtUnixMs:   cfg.LastSyncedUnixMs,
		LastSyncError:        cfg.LastSyncError,
		UsingBundledBaseline: usingBundled,
	}
}

// GetModelCatalogStatus returns the active NarraFork catalog snapshot metadata and sync state.
func (h *Handler) GetModelCatalogStatus() *mgv1.ModelCatalogStatus {
	st, _ := h.store.Get()
	return h.catalogStatusProto(st.CatalogSettings)
}

func (h *Handler) UpdateModelCatalogSettings(
	_ context.Context,
	req *connect.Request[mgv1.UpdateModelCatalogSettingsRequest],
) (*connect.Response[mgv1.UpdateModelCatalogSettingsResponse], error) {
	var cfg persistedCatalogSettings
	_, rev, err := h.store.Update(0, func(cur persistedState) (persistedState, error) {
		cur.CatalogSettings.AutoSyncEnabled = req.Msg.GetAutoSyncEnabled()
		cur.CatalogSettings.SyncProxyID = strings.TrimSpace(req.Msg.GetSyncProxyId())
		cfg = cur.CatalogSettings
		return cur, nil
	})
	if err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	h.revSeq.Store(rev)
	if cfg.AutoSyncEnabled && time.Since(time.UnixMilli(cfg.LastSyncedUnixMs)) > 6*time.Hour {
		go func() {
			_, _, _ = h.syncCatalogFromGitHub(context.Background(), cfg.SyncProxyID)
		}()
	}
	return connect.NewResponse(&mgv1.UpdateModelCatalogSettingsResponse{
		Resource:      h.resMetaAt(rev, time.Now().UnixMilli()),
		CatalogStatus: h.catalogStatusProto(cfg),
	}), nil
}

func (h *Handler) SyncModelCatalog(
	ctx context.Context,
	req *connect.Request[mgv1.SyncModelCatalogRequest],
) (*connect.Response[mgv1.SyncModelCatalogResponse], error) {
	st, _ := h.store.Get()
	proxyID := strings.TrimSpace(req.Msg.GetProxyIdOverride())
	if proxyID == "" {
		proxyID = st.CatalogSettings.SyncProxyID
	}
	updated, errMsg, proxyErr := h.syncCatalogFromGitHub(ctx, proxyID)
	if proxyErr != nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, proxyErr)
	}
	stAfter, rev := h.store.Get()
	return connect.NewResponse(&mgv1.SyncModelCatalogResponse{
		Resource:      h.resMetaAt(rev, time.Now().UnixMilli()),
		CatalogStatus: h.catalogStatusProto(stAfter.CatalogSettings),
		Updated:       updated,
		ErrorMessage:  errMsg,
	}), nil
}

func (h *Handler) syncCatalogFromGitHub(ctx context.Context, proxyID string) (bool, string, error) {
	proxyURL, pErr := h.resolveOutboundProxyURL(ctx, proxyID)
	if pErr != nil {
		h.recordCatalogSyncResult("", pErr.Error())
		return false, pErr.Error(), pErr
	}
	hc, closeIdle, cErr := buildOutboundHTTPClient(proxyURL)
	if cErr != nil {
		h.recordCatalogSyncResult("", cErr.Error())
		return false, cErr.Error(), cErr
	}
	defer closeIdle()

	sCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	branchReq, err := http.NewRequestWithContext(sCtx, http.MethodGet, "https://api.github.com/repos/"+catalogSourceRepo+"/branches/main", nil)
	if err != nil {
		return false, err.Error(), nil
	}
	branchReq.Header.Set("Accept", "application/vnd.github+json")
	branchReq.Header.Set("User-Agent", "Vantaloom-ModelCatalog/3.0")

	bResp, err := hc.Do(branchReq)
	if err != nil {
		errMsg := "连接 GitHub 失败（可在上方选择网络代理后重试）：" + err.Error()
		h.recordCatalogSyncResult("", errMsg)
		return false, errMsg, nil
	}
	bBody, _ := llmwire.ReadHTTPBodyBounded(bResp, 1<<20)
	_ = bResp.Body.Close()
	if bResp.StatusCode != http.StatusOK {
		errMsg := fmt.Sprintf("GitHub API 返回 HTTP %d", bResp.StatusCode)
		h.recordCatalogSyncResult("", errMsg)
		return false, errMsg, nil
	}
	var branchInfo struct {
		Commit struct {
			SHA string `json:"sha"`
		} `json:"commit"`
	}
	if json.Unmarshal(bBody, &branchInfo) != nil || strings.TrimSpace(branchInfo.Commit.SHA) == "" {
		errMsg := "解析 GitHub 分支 SHA 失败"
		h.recordCatalogSyncResult("", errMsg)
		return false, errMsg, nil
	}
	sha := strings.TrimSpace(branchInfo.Commit.SHA)

	st, _ := h.store.Get()
	_, _, usingBundled := h.catalog.stats()
	if !usingBundled && st.CatalogSettings.ActiveCommitSHA == sha {
		h.recordCatalogSyncResult(sha, "")
		return false, "", nil
	}

	tarURL := fmt.Sprintf("https://codeload.github.com/%s/tar.gz/%s", catalogSourceRepo, sha)
	tReq, err := http.NewRequestWithContext(sCtx, http.MethodGet, tarURL, nil)
	if err != nil {
		return false, err.Error(), nil
	}
	tReq.Header.Set("User-Agent", "Vantaloom-ModelCatalog/3.0")
	tResp, err := hc.Do(tReq)
	if err != nil {
		errMsg := "拉取 GitHub Tarball 失败：" + err.Error()
		h.recordCatalogSyncResult("", errMsg)
		return false, errMsg, nil
	}
	defer tResp.Body.Close()
	if tResp.StatusCode != http.StatusOK {
		errMsg := fmt.Sprintf("codeload.github.com 返回 HTTP %d", tResp.StatusCode)
		h.recordCatalogSyncResult("", errMsg)
		return false, errMsg, nil
	}

	gz, err := gzip.NewReader(io.LimitReader(tResp.Body, 32<<20))
	if err != nil {
		errMsg := "解压目录包失败：" + err.Error()
		h.recordCatalogSyncResult("", errMsg)
		return false, errMsg, nil
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	var models []rawCatalogModel
	for {
		hdr, nErr := tr.Next()
		if errors.Is(nErr, io.EOF) {
			break
		}
		if nErr != nil {
			break
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		slashName := filepath.ToSlash(hdr.Name)
		parts := strings.Split(slashName, "/")
		if len(parts) == 3 && parts[1] == "models" && strings.HasSuffix(parts[2], ".json") {
			rawBytes, rErr := io.ReadAll(io.LimitReader(tr, 2<<20))
			if rErr != nil {
				continue
			}
			var m rawCatalogModel
			if json.Unmarshal(rawBytes, &m) == nil && strings.TrimSpace(m.ID) != "" {
				m.Metadata = stripPricingFromMetadata(m.Metadata)
				models = append(models, m)
			}
		}
	}

	if len(models) == 0 {
		errMsg := "目录包中未发现有效模型条目，已保留本地内置基线"
		h.recordCatalogSyncResult("", errMsg)
		return false, errMsg, nil
	}

	snap := rawCatalogSnapshot{
		SchemaVersion: 2,
		SourceVersion: sha,
		PublishedAt:   time.Now().UTC().Format(time.RFC3339),
		Models:        models,
	}
	h.catalog.loadSnapshot(snap, false)
	if h.catalog.cacheFilePath != "" {
		if rawSnap, mErr := json.Marshal(snap); mErr == nil {
			_ = os.MkdirAll(filepath.Dir(h.catalog.cacheFilePath), 0o755)
			_ = fsutil.AtomicWriteFile(h.catalog.cacheFilePath, rawSnap, false)
		}
	}
	h.recordCatalogSyncResult(sha, "")
	return true, "", nil
}

func (h *Handler) recordCatalogSyncResult(sha string, errMsg string) {
	nowMs := time.Now().UnixMilli()
	_, rev, _ := h.store.Update(0, func(cur persistedState) (persistedState, error) {
		if sha != "" {
			cur.CatalogSettings.ActiveCommitSHA = sha
			cur.CatalogSettings.LastSyncedUnixMs = nowMs
		}
		cur.CatalogSettings.LastSyncError = errMsg
		return cur, nil
	})
	h.revSeq.Store(rev)
}

func (h *Handler) MatchCatalogModel(
	_ context.Context,
	req *connect.Request[mgv1.MatchCatalogModelRequest],
) (*connect.Response[mgv1.MatchCatalogModelResponse], error) {
	return connect.NewResponse(&mgv1.MatchCatalogModelResponse{
		Metadata: h.catalog.match(req.Msg.GetModelId()),
	}), nil
}
