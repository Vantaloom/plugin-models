package service

import (
	_ "embed"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"sync"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

//go:embed bundled_catalog.json
var embeddedCatalogJSON []byte

const catalogSourceRepo = "NarraFork/narrafork-model-catalog"

var volatileDateSuffixRe = regexp.MustCompile(`(?i)-(?:20\d{2}-?\d{2}-?\d{2}|\d{4}|latest|preview|exp|beta)$`)

type rawCatalogMatchRules struct {
	IDs              []string `json:"ids,omitempty"`
	Aliases          []string `json:"aliases,omitempty"`
	Prefixes         []string `json:"prefixes,omitempty"`
	VolatileSuffixes bool     `json:"volatileSuffixes,omitempty"`
}

type rawCatalogModel struct {
	ID       string               `json:"id"`
	Name     string               `json:"name,omitempty"`
	Vendor   string               `json:"vendor,omitempty"`
	Family   string               `json:"family,omitempty"`
	Matches  rawCatalogMatchRules `json:"matches,omitempty"`
	Metadata map[string]any       `json:"metadata,omitempty"`
}

type rawCatalogSnapshot struct {
	SchemaVersion int               `json:"schemaVersion"`
	SourceVersion string            `json:"sourceVersion"`
	PublishedAt   string            `json:"publishedAt,omitempty"`
	Models        []rawCatalogModel `json:"models"`
}

type persistedCatalogSettings struct {
	AutoSyncEnabled  bool   `json:"autoSyncEnabled"`
	SyncProxyID      string `json:"syncProxyId,omitempty"`
	ActiveCommitSHA  string `json:"activeCommitSha,omitempty"`
	LastSyncedUnixMs int64  `json:"lastSyncedUnixMs,omitempty"`
	LastSyncError    string `json:"lastSyncError,omitempty"`
}

type modelCatalogEngine struct {
	mu            sync.RWMutex
	cacheFilePath string
	usingBundled  bool
	sourceVersion string
	models        []rawCatalogModel
	byExactID     map[string]int
	byAlias       map[string]int
}

func newModelCatalogEngine(cacheFilePath string) *modelCatalogEngine {
	eng := &modelCatalogEngine{
		cacheFilePath: cacheFilePath,
		usingBundled:  true,
	}
	if cacheFilePath != "" {
		if raw, err := os.ReadFile(cacheFilePath); err == nil && len(raw) > 0 {
			var snap rawCatalogSnapshot
			if json.Unmarshal(raw, &snap) == nil && len(snap.Models) > 0 {
				eng.loadSnapshot(snap, false)
				return eng
			}
		}
	}
	var bundled rawCatalogSnapshot
	if json.Unmarshal(embeddedCatalogJSON, &bundled) == nil {
		eng.loadSnapshot(bundled, true)
	}
	return eng
}

func stripPricingFromMetadata(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "cost") || strings.Contains(lk, "price") || strings.Contains(lk, "pricing") || strings.Contains(lk, "charge") {
			continue
		}
		out[k] = v
	}
	return out
}

func (e *modelCatalogEngine) loadSnapshot(snap rawCatalogSnapshot, isBundled bool) {
	clean := make([]rawCatalogModel, 0, len(snap.Models))
	exact := make(map[string]int, len(snap.Models))
	alias := make(map[string]int, len(snap.Models))
	for _, m := range snap.Models {
		id := strings.TrimSpace(m.ID)
		if id == "" {
			continue
		}
		m.ID = id
		m.Metadata = stripPricingFromMetadata(m.Metadata)
		idx := len(clean)
		clean = append(clean, m)
		exact[strings.ToLower(id)] = idx
		for _, altID := range m.Matches.IDs {
			if t := strings.ToLower(strings.TrimSpace(altID)); t != "" {
				exact[t] = idx
			}
		}
		for _, al := range m.Matches.Aliases {
			if t := strings.ToLower(strings.TrimSpace(al)); t != "" {
				alias[t] = idx
			}
		}
	}

	e.mu.Lock()
	e.models = clean
	e.byExactID = exact
	e.byAlias = alias
	e.sourceVersion = snap.SourceVersion
	e.usingBundled = isBundled
	e.mu.Unlock()
}

func (e *modelCatalogEngine) stats() (count uint32, version string, usingBundled bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return uint32(len(e.models)), e.sourceVersion, e.usingBundled
}

func normalizeLookupModelID(raw string) []string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return nil
	}
	if idx := strings.Index(s, "::"); idx >= 0 {
		s = s[idx+2:]
	}
	out := []string{s}
	if slash := strings.LastIndexByte(s, '/'); slash >= 0 && slash+1 < len(s) {
		out = append(out, s[slash+1:])
	}
	return out
}

func (e *modelCatalogEngine) match(rawModelID string) *mgv1.CatalogModelMetadata {
	candidates := normalizeLookupModelID(rawModelID)
	if len(candidates) == 0 {
		return nil
	}

	e.mu.RLock()
	defer e.mu.RUnlock()

	for _, c := range candidates {
		if idx, ok := e.byExactID[c]; ok {
			return deriveCatalogMetadata(e.models[idx], "exact")
		}
	}
	for _, c := range candidates {
		if idx, ok := e.byAlias[c]; ok {
			return deriveCatalogMetadata(e.models[idx], "alias")
		}
	}
	for _, c := range candidates {
		cur := c
		for range 2 {
			stripped := volatileDateSuffixRe.ReplaceAllString(cur, "")
			if stripped == cur || stripped == "" {
				break
			}
			if idx, ok := e.byExactID[stripped]; ok {
				return deriveCatalogMetadata(e.models[idx], "suffix")
			}
			if idx, ok := e.byAlias[stripped]; ok {
				return deriveCatalogMetadata(e.models[idx], "suffix")
			}
			cur = stripped
		}
	}
	bestIdx := -1
	bestLen := 0
	for _, c := range candidates {
		for idx, m := range e.models {
			prefixes := append([]string{strings.ToLower(m.ID)}, m.Matches.Prefixes...)
			for _, pfx := range prefixes {
				p := strings.ToLower(strings.TrimSpace(pfx))
				if len(p) >= 4 && strings.HasPrefix(c, p) && (len(c) == len(p) || c[len(p)] == '-' || c[len(p)] == '.' || c[len(p)] == ':') {
					if len(p) > bestLen {
						bestLen = len(p)
						bestIdx = idx
					}
				}
			}
		}
	}
	if bestIdx >= 0 {
		return deriveCatalogMetadata(e.models[bestIdx], "prefix")
	}
	return heuristicFallbackMetadata(candidates[len(candidates)-1])
}
