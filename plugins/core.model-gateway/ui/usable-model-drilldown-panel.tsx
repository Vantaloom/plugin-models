import * as React from "react"
import {
  GripVerticalIcon,
  PlayIcon,
  PlusIcon,
  RotateCcwIcon,
  XIcon,
} from "lucide-react"
import type {
  CatalogModelMetadata,
  ChannelUsableModel,
  DialectDescriptor,
} from "@vantaloom/contracts"

import { Button } from "@vantaloom/ui/components/button"
import { CodeEditor } from "@vantaloom/ui/components/code-editor"
import { Input } from "@vantaloom/ui/components/input"
import { OptionSelect } from "@vantaloom/ui/components/option-select"
import { toast } from "@vantaloom/ui/components/sonner"
import { cn } from "@vantaloom/ui/lib/utils"

import { Hint } from "@vantaloom/plugin-sdk/shared/hint"
import { useT } from "@vantaloom/plugin-sdk/shared/i18n"
import { MenuCheckBox } from "@vantaloom/plugin-sdk/shared/menu"
import { RecognizedModelIcon } from "./modules/model-gateway/model-icon"

import { useModelGateway, useModelGatewayValue } from "./modules/model-gateway/api"
import { NS } from "./i18n"
import { ModelTestDialog } from "./model-test-dialog"
import { RetryPolicyRows } from "./retry-policy-rows"

const selectRetry = (s: ReturnType<typeof useModelGateway>) => s.retrySettings()

function DrilldownRow({
  children,
  className,
}: {
  children: React.ReactNode
  className?: string
}) {
  return (
    <div
      className={cn(
        "flex min-h-12 items-center justify-between gap-4 border-b border-border px-4 py-2 last:border-b-0",
        className
      )}
    >
      {children}
    </div>
  )
}

export function UsableModelDrillDownPanel({
  channelId,
  rawBaseUrl,
  proxyId,
  model,
  catalogDefaults,
  channelDialectId,
  dialects,
  onDebouncedChange,
  onImmediateChange,
  onClose,
}: {
  channelId: string
  rawBaseUrl: string
  proxyId: string
  model: ChannelUsableModel
  catalogDefaults?: CatalogModelMetadata
  channelDialectId: string
  dialects: readonly DialectDescriptor[]
  onDebouncedChange: (patch: Partial<ChannelUsableModel>) => void
  onImmediateChange: (patch: Partial<ChannelUsableModel>) => void
  onClose: () => void
}) {
  const _t = useT(NS)
  const svc = useModelGateway()
  const [testDialogOpen, setTestDialogOpen] = React.useState(false)
  // 拉取来的模型自带目录匹配；手动加的没有，现查一次（弃用、速率上限、原生联网搜索开关都看它）。
  const [matched, setMatched] = React.useState<CatalogModelMetadata | undefined>(undefined)
  React.useEffect(() => {
    if (catalogDefaults) return
    let live = true
    setMatched(undefined)
    svc
      .matchCatalogModel(model.modelId)
      .then((cat) => {
        if (live) setMatched(cat)
      })
      .catch(() => {})
    return () => {
      live = false
    }
  }, [catalogDefaults, model.modelId, svc])
  const catalog = catalogDefaults ?? matched
  const retry = useModelGatewayValue(selectRetry)
  const retryOverride = retry?.overrides.find(
    (o) => o.channelId === channelId && o.modelId === model.modelId
  )
  const handleRetryModeChange = async (mode: string) => {
    if (!retry || (mode === "custom") === Boolean(retryOverride)) return
    try {
      // 单独设置从全局的当前值起一份；跟随全局 = 删掉覆盖。
      await svc.setRetryOverride(channelId, model.modelId, mode === "custom" ? retry.global : null)
    } catch (err) {
      toast.error(_t("toast.error", { error: err instanceof Error ? err.message : String(err) }))
    }
  }
  const hasAnyOverrides = Boolean(
    model.hasCustomOverrides ||
      model.dialectOverride ||
      model.extraHeadersJson ||
      model.extraBodyJson
  )

  const handleResetToCatalog = async () => {
    const cat =
      catalogDefaults ??
      (await svc.matchCatalogModel(model.modelId).catch(() => undefined))
    onImmediateChange({
      hasCustomOverrides: false,
      displayName: cat?.displayName ?? "",
      vendor: cat?.vendor ?? model.vendor ?? "",
      dialectOverride: "",
      contextWindow: cat?.contextWindow ?? 0,
      maxOutputTokens: cat?.maxOutputTokens ?? 0,
      reasoningMode: cat?.reasoningMode ?? "",
      reasoningEffortLevels: cat?.reasoningEffortLevels ? [...cat.reasoningEffortLevels] : [],
      defaultReasoningEffort: cat?.defaultReasoningEffort ?? "",
      defaultThinkingBudget: cat?.defaultThinkingBudget ?? 0,
      supportsVision: cat?.supportsVision ?? false,
      supportsTools: cat?.supportsTools ?? true,
      supportsAudio: cat?.supportsAudio ?? false,
      supportsPdf: cat?.supportsPdf ?? false,
      supportsPromptCache: cat?.supportsPromptCache ?? false,
      extraHeadersJson: "",
      extraBodyJson: "",
      useWebsocketTransport: false,
      enableNativeWebSearch: false,
      enableNativeImageGen: false,
      disableStreaming: false,
    })
  }
  const channelDialectName =
    dialects.find((d) => d.dialectId === channelDialectId)?.displayName || channelDialectId
  const effectiveDialectId = model.dialectOverride || channelDialectId
  const isDeepSeek =
    model.modelId.toLowerCase().includes("deepseek") ||
    (model.vendor || "").toLowerCase().includes("deepseek")

  const [newTierInput, setNewTierInput] = React.useState("")
  const [dragTierIndex, setDragTierIndex] = React.useState<number | null>(null)
  const [dragOverTierIndex, setDragOverTierIndex] = React.useState<number | null>(null)

  const commitEffortLevels = (nextLevels: string[]) => {
    const fallbackDefault = nextLevels.includes(model.defaultReasoningEffort)
      ? model.defaultReasoningEffort
      : nextLevels.includes("high")
        ? "high"
        : nextLevels.includes("medium")
          ? "medium"
          : (nextLevels[Math.floor(nextLevels.length / 2)] ?? "")
    onImmediateChange({
      hasCustomOverrides: true,
      reasoningMode: "levels",
      reasoningEffortLevels: nextLevels,
      defaultReasoningEffort: fallbackDefault,
    })
  }

  const handleAddEffortTiers = () => {
    const tokens = newTierInput
      .split(/[\n,;\s]+/)
      .map((s) => s.trim())
      .filter(Boolean)
    if (tokens.length === 0) return
    const next = [...model.reasoningEffortLevels]
    const seen = new Set(next.map((t) => t.toLowerCase()))
    for (const tok of tokens) {
      if (seen.has(tok.toLowerCase())) continue
      seen.add(tok.toLowerCase())
      next.push(tok)
    }
    setNewTierInput("")
    commitEffortLevels(next)
  }

  const handleRemoveEffortTier = (tier: string) => {
    commitEffortLevels(model.reasoningEffortLevels.filter((t) => t !== tier))
  }

  const handleDropEffortTier = (toIndex: number) => {
    const fromIndex = dragTierIndex
    setDragTierIndex(null)
    setDragOverTierIndex(null)
    if (fromIndex === null || fromIndex === toIndex) return
    const next = [...model.reasoningEffortLevels]
    const [moved] = next.splice(fromIndex, 1)
    if (!moved) return
    next.splice(toIndex, 0, moved)
    commitEffortLevels(next)
  }

  const nativeCapabilityItems = React.useMemo(() => {
    const webSearchLabel = isDeepSeek
      ? _t("detail.capDeepseekWebSearch")
      : _t("detail.capNativeWebSearch")
    // 目录明说这个模型没有原生联网搜索：不出这个开关（没写 = 不知道，照旧给）。
    const webSearch = catalog?.supportsWebSearch === false && !model.enableNativeWebSearch
      ? []
      : ([["enableNativeWebSearch", webSearchLabel, model.enableNativeWebSearch]] as const)
    if (effectiveDialectId === "openai-responses") {
      return [
        ["useWebsocketTransport", _t("detail.capWebsocket"), model.useWebsocketTransport],
        ...webSearch,
        ["enableNativeImageGen", _t("detail.capNativeImageGen"), model.enableNativeImageGen],
        ["disableStreaming", _t("detail.capDisableStreaming"), model.disableStreaming],
      ] as const
    }
    if (effectiveDialectId === "openai-v1" || effectiveDialectId === "anthropic-v1") {
      return [...webSearch, ["disableStreaming", _t("detail.capDisableStreaming"), model.disableStreaming]] as const
    }
    return [] as const
  }, [
    _t,
    catalog?.supportsWebSearch,
    effectiveDialectId,
    isDeepSeek,
    model.disableStreaming,
    model.enableNativeImageGen,
    model.enableNativeWebSearch,
    model.useWebsocketTransport,
  ])

  return (
    <div className="flex flex-col border-t border-border bg-foreground/[0.025]">
      <div className="flex h-10 items-center justify-between gap-2 border-b border-border px-4">
        <div className="flex min-w-0 items-center gap-2">
          <RecognizedModelIcon
            modelId={model.modelId}
            vendor={model.vendor || catalogDefaults?.vendor}
            className="size-4"
          />
          <span className="truncate text-body font-medium text-foreground">
            {_t("detail.title", { id: model.modelId })}
          </span>
          {hasAnyOverrides ? (
            <span className="shrink-0 rounded-sm bg-foreground/[0.06] px-1.5 font-mono text-micro leading-4 text-info-ink">
              {_t("detail.customBadge")}
            </span>
          ) : null}
        </div>
        <div className="flex shrink-0 items-center gap-1">
          <Button
            type="button"
            variant="outline"
            size="xs"
            onClick={() => setTestDialogOpen(true)}
          >
            <PlayIcon />
            {_t("detail.testModelBtn")}
          </Button>
          {hasAnyOverrides ? (
            <Button
              type="button"
              variant="ghost"
              size="xs"
              onClick={() => void handleResetToCatalog()}
            >
              <RotateCcwIcon />
              {_t("detail.resetCatalogBtn")}
            </Button>
          ) : null}
          <Button type="button" variant="ghost" size="xs" onClick={onClose}>
            {_t("models.detailCloseBtn")}
          </Button>
        </div>
      </div>

      <ModelTestDialog
        open={testDialogOpen}
        onOpenChange={setTestDialogOpen}
        channelId={channelId}
        rawBaseUrl={rawBaseUrl}
        proxyId={proxyId}
        model={model}
      />

      <DrilldownRow>
        <span className="text-body text-foreground">{_t("detail.displayNameLabel")}</span>
        <Input
          value={model.displayName}
          onChange={(e) =>
            onDebouncedChange({ hasCustomOverrides: true, displayName: e.target.value })
          }
          className="h-8 w-64"
        />
      </DrilldownRow>

      <DrilldownRow>
        <div className="flex min-w-0 items-baseline gap-2.5">
          <span className="shrink-0 text-body text-foreground">
            {_t("detail.protocolOverrideLabel")}
          </span>
          {model.normalizedEndpointUrl ? (
            <span className="min-w-0 truncate font-mono text-caption text-muted-foreground">
              {model.normalizedEndpointUrl}
            </span>
          ) : null}
        </div>
        <OptionSelect
          size="sm"
          className="w-72"
          aria-label={_t("detail.protocolOverrideLabel")}
          value={model.dialectOverride || "__follow__"}
          onValueChange={(val) =>
            onImmediateChange({
              hasCustomOverrides: true,
              dialectOverride: val === "__follow__" ? "" : val,
            })
          }
          options={[
            {
              value: "__follow__",
              label: _t("detail.followChannelProtocol", { dialect: channelDialectName }),
            },
            ...dialects.map((d) => ({ value: d.dialectId, label: d.displayName })),
          ]}
        />
      </DrilldownRow>

      {nativeCapabilityItems.length > 0 ? (
        <DrilldownRow>
          <span className="text-body text-foreground">{_t("detail.nativeCapabilitiesLabel")}</span>
          <div className="flex flex-wrap items-center justify-end gap-2">
            {nativeCapabilityItems.map(([field, label, active]) => (
              <button
                key={field}
                type="button"
                onClick={() => onImmediateChange({ hasCustomOverrides: true, [field]: !active })}
                className="flex h-7 items-center gap-2 rounded-lg border border-border bg-background px-2.5 text-label text-foreground transition-colors hover:bg-muted/50"
              >
                <span>{label}</span>
                <MenuCheckBox checked={Boolean(active)} />
              </button>
            ))}
          </div>
        </DrilldownRow>
      ) : null}

      <DrilldownRow>
        <span className="text-body text-foreground">{_t("detail.contextWindowLabel")}</span>
        <div className="flex items-center gap-3">
          <Input
            type="number"
            min={0}
            value={model.contextWindow ? String(model.contextWindow) : ""}
            onChange={(e) =>
              onDebouncedChange({
                hasCustomOverrides: true,
                contextWindow: Math.max(0, Number(e.target.value) || 0),
              })
            }
            className="h-8 w-36 font-mono text-label"
          />
          <span className="text-label text-muted-foreground">{_t("detail.maxOutputLabel")}</span>
          <Input
            type="number"
            min={0}
            value={model.maxOutputTokens ? String(model.maxOutputTokens) : ""}
            onChange={(e) =>
              onDebouncedChange({
                hasCustomOverrides: true,
                maxOutputTokens: Math.max(0, Number(e.target.value) || 0),
              })
            }
            className="h-8 w-32 font-mono text-label"
          />
        </div>
      </DrilldownRow>

      <DrilldownRow>
        <span className="text-body text-foreground">{_t("detail.reasoningModeLabel")}</span>
        <OptionSelect
          size="sm"
          className="w-60"
          aria-label={_t("detail.reasoningModeLabel")}
          value={model.reasoningMode || "disabled"}
          onValueChange={(val) =>
            onImmediateChange({
              hasCustomOverrides: true,
              reasoningMode: val,
              reasoningEffortLevels:
                val === "levels" && model.reasoningEffortLevels.length === 0
                  ? ["low", "medium", "high"]
                  : model.reasoningEffortLevels,
            })
          }
          options={[
            { value: "levels", label: _t("detail.reasoningLevels") },
            { value: "budget", label: _t("detail.reasoningBudget") },
            { value: "fixed", label: _t("detail.reasoningFixed") },
            { value: "disabled", label: _t("detail.reasoningDisabled") },
          ]}
        />
      </DrilldownRow>

      {model.reasoningMode === "levels" ? (
        <DrilldownRow>
          <span className="shrink-0 text-body text-foreground">
            {_t("detail.effortTiersLabel")}
          </span>
          <div className="flex flex-wrap items-center justify-end gap-1.5">
            {model.reasoningEffortLevels.map((tier, idx) => (
              <div
                key={tier}
                draggable
                onDragStart={(e) => {
                  setDragTierIndex(idx)
                  e.dataTransfer.setData("application/x-vantaloom-effort-tier", String(idx))
                  e.dataTransfer.effectAllowed = "move"
                }}
                onDragOver={(e) => {
                  if (
                    dragTierIndex !== null ||
                    e.dataTransfer.types.includes("application/x-vantaloom-effort-tier")
                  ) {
                    e.preventDefault()
                    setDragOverTierIndex(idx)
                  }
                }}
                onDragLeave={() => {
                  if (dragOverTierIndex === idx) setDragOverTierIndex(null)
                }}
                onDrop={(e) => {
                  e.preventDefault()
                  handleDropEffortTier(idx)
                }}
                onDragEnd={() => {
                  setDragTierIndex(null)
                  setDragOverTierIndex(null)
                }}
                className={cn(
                  "flex h-7 cursor-grab items-center gap-1 rounded-lg border bg-background pr-1 pl-1.5 font-mono text-label text-foreground transition-colors active:cursor-grabbing",
                  dragOverTierIndex === idx && dragTierIndex !== idx
                    ? "border-info bg-info/10"
                    : "border-border hover:bg-muted/50"
                )}
              >
                <GripVerticalIcon className="size-3 shrink-0 text-muted-foreground/60" />
                <span>{tier}</span>
                <Hint label={_t("detail.removeEffortHint")} side="top">
                  <button
                    type="button"
                    aria-label={`${_t("detail.removeEffortHint")} ${tier}`}
                    onClick={() => handleRemoveEffortTier(tier)}
                    className="grid size-4 shrink-0 place-items-center rounded-sm text-muted-foreground transition-colors hover:bg-destructive/10 hover:text-destructive"
                  >
                    <XIcon className="size-3" />
                  </button>
                </Hint>
              </div>
            ))}

            <div className="flex items-center gap-1">
              <Input
                value={newTierInput}
                onChange={(e) => setNewTierInput(e.target.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault()
                    handleAddEffortTiers()
                  }
                }}
                placeholder={_t("detail.addEffortPlaceholder")}
                className="h-7 w-40 font-mono text-label"
              />
              <Button
                type="button"
                variant="outline"
                size="xs"
                disabled={!newTierInput.trim()}
                onClick={handleAddEffortTiers}
              >
                <PlusIcon />
                {_t("detail.addEffortBtn")}
              </Button>
            </div>
          </div>
        </DrilldownRow>
      ) : model.reasoningMode === "budget" ? (
        <DrilldownRow>
          <span className="text-body text-foreground">{_t("detail.defaultBudgetLabel")}</span>
          <Input
            type="number"
            min={0}
            step={1024}
            placeholder="8192"
            value={model.defaultThinkingBudget ? String(model.defaultThinkingBudget) : ""}
            onChange={(e) => {
              const raw = e.target.value.trim()
              const parsed = raw === "" ? 0 : Math.max(0, Number(raw) || 0)
              onDebouncedChange({
                hasCustomOverrides: true,
                defaultThinkingBudget: parsed,
              })
            }}
            className="h-8 w-36 font-mono text-label"
          />
        </DrilldownRow>
      ) : null}

      <DrilldownRow>
        <span className="text-body text-foreground">{_t("detail.capabilitiesLabel")}</span>
        <div className="flex flex-wrap items-center gap-2">
          {(
            [
              ["supportsVision", _t("detail.capVision"), model.supportsVision],
              ["supportsTools", _t("detail.capTools"), model.supportsTools],
              ["supportsPdf", _t("detail.capPdf"), model.supportsPdf],
              ["supportsAudio", _t("detail.capAudio"), model.supportsAudio],
              ["supportsPromptCache", _t("detail.capCache"), model.supportsPromptCache],
            ] as const
          ).map(([field, label, active]) => (
            <button
              key={field}
              type="button"
              onClick={() => onImmediateChange({ hasCustomOverrides: true, [field]: !active })}
              className="flex h-7 items-center gap-2 rounded-lg border border-border bg-background px-2.5 text-label text-foreground transition-colors hover:bg-muted/50"
            >
              <span>{label}</span>
              <MenuCheckBox checked={active} />
            </button>
          ))}
        </div>
      </DrilldownRow>

      {catalog?.deprecationDate ? (
        <DrilldownRow>
          <span className="text-body text-foreground">{_t("detail.deprecationLabel")}</span>
          <span
            className={cn(
              "text-label",
              catalog.deprecationDate <= new Date().toISOString().slice(0, 10) ? "text-warning-ink" : "text-muted-foreground"
            )}
          >
            {catalog.successorModel
              ? _t("detail.deprecationWithSuccessor", { date: catalog.deprecationDate, successor: catalog.successorModel })
              : catalog.deprecationDate}
          </span>
        </DrilldownRow>
      ) : null}

      {catalog && (catalog.rpm > 0 || catalog.tpm > 0n) ? (
        <DrilldownRow>
          <span className="text-body text-foreground">{_t("detail.rateLimitLabel")}</span>
          <span className="font-mono text-label text-muted-foreground">
            {[
              catalog.rpm > 0 ? _t("detail.rpm", { n: catalog.rpm.toLocaleString() }) : "",
              catalog.tpm > 0n ? _t("detail.tpm", { n: Number(catalog.tpm).toLocaleString() }) : "",
            ]
              .filter(Boolean)
              .join(" · ")}
          </span>
        </DrilldownRow>
      ) : null}

      {retry ? (
        <>
          <DrilldownRow>
            <span className="text-body text-foreground">{_t("retry.overrideLabel")}</span>
            <OptionSelect
              size="sm"
              className="w-40"
              aria-label={_t("retry.overrideLabel")}
              value={retryOverride ? "custom" : "global"}
              onValueChange={(v) => void handleRetryModeChange(v)}
              options={[
                { value: "global", label: _t("retry.followGlobal") },
                { value: "custom", label: _t("retry.custom") },
              ]}
            />
          </DrilldownRow>
          {retryOverride ? (
            <RetryPolicyRows
              key={`${channelId}::${model.modelId}`}
              policy={retryOverride.policy}
              onSave={(p) => svc.setRetryOverride(channelId, model.modelId, p)}
            />
          ) : null}
        </>
      ) : null}

      <DrilldownRow className="flex-col items-stretch gap-2 py-3">
        <span className="text-body text-foreground">{_t("detail.extraHeadersLabel")}</span>
        <CodeEditor
          value={model.extraHeadersJson}
          onChange={(text) => onDebouncedChange({ hasCustomOverrides: true, extraHeadersJson: text })}
          language="json"
          minRows={3}
          maxRows={10}
          placeholder='{"X-Custom": "1"}'
          aria-label={_t("detail.extraHeadersLabel")}
        />
      </DrilldownRow>

      <DrilldownRow className="flex-col items-stretch gap-2 py-3">
        <span className="text-body text-foreground">{_t("detail.extraBodyLabel")}</span>
        <CodeEditor
          value={model.extraBodyJson}
          onChange={(text) => onDebouncedChange({ hasCustomOverrides: true, extraBodyJson: text })}
          language="json"
          minRows={3}
          maxRows={10}
          placeholder='{"service_tier": "auto"}'
          aria-label={_t("detail.extraBodyLabel")}
        />
      </DrilldownRow>
    </div>
  )
}
