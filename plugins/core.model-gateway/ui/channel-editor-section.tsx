import * as React from "react"
import {
  AlertTriangleIcon,
  ArrowRightIcon,
  CheckIcon,
  ChevronRightIcon,
  CopyIcon,
  GripVerticalIcon,
  MoreHorizontalIcon,
  RefreshCwIcon,
  SlidersHorizontalIcon,
  Trash2Icon,
  XIcon,
} from "lucide-react"
import type {
  ChannelUsableModel,
  DialectDescriptor,
  ModelChannel,
} from "@vantaloom/contracts"

import { Button } from "@vantaloom/ui/components/button"
import {
  ContextMenu,
  ContextMenuContent,
  ContextMenuItem,
  ContextMenuTrigger,
} from "@vantaloom/ui/components/context-menu"
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@vantaloom/ui/components/dropdown-menu"
import { Input } from "@vantaloom/ui/components/input"
import { OptionSelect } from "@vantaloom/ui/components/option-select"
import { toast } from "@vantaloom/ui/components/sonner"
import { Switch } from "@vantaloom/ui/components/switch"
import { copyTextToClipboard } from "@vantaloom/ui/lib/clipboard"
import { cn } from "@vantaloom/ui/lib/utils"

import { NetworkProxySelect } from "@vantaloom/plugin-sdk/plugins/network-proxy/api"
import { SearchField } from "@vantaloom/plugin-sdk/shared/gallery"
import { Hint } from "@vantaloom/plugin-sdk/shared/hint"
import { useT } from "@vantaloom/plugin-sdk/shared/i18n"
import { MENU_CONTENT_CLASS } from "@vantaloom/plugin-sdk/shared/menu"
import { RecognizedModelIcon } from "./modules/model-gateway/model-icon"

import { useModelGateway, useModelGatewayValue } from "./modules/model-gateway/api"
import { NS } from "./i18n"
import { decisionEngineDialectIds } from "./chat-channels"
import { DecisionModelPanel } from "./decision-model-panel"
import { UsableModelDrillDownPanel } from "./usable-model-drilldown-panel"
import { useDebouncedChannelAutosave } from "./use-debounced-channel-autosave"

function ChannelRow({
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

export function ChannelEditorSection({
  channel,
  dialects,
  proxyEnabled,
}: {
  channel: ModelChannel
  dialects: readonly DialectDescriptor[]
  proxyEnabled: boolean
}) {
  const _t = useT(NS)
  const svc = useModelGateway()
  const isPulling = useModelGatewayValue(
    React.useCallback((s) => s.isPullingChannel(channel.channelId), [channel.channelId])
  )

  const reportError = React.useCallback(
    (err: unknown) => {
      toast.error(_t("toast.error", { error: err instanceof Error ? err.message : String(err) }))
    },
    [_t]
  )

  const [apiKeyInput, setApiKeyInput] = React.useState("")
  const apiKeyInputRef = React.useRef("")
  const isSavingApiKeyRef = React.useRef(false)
  const apiKeySavePromiseRef = React.useRef<Promise<boolean> | null>(null)

  const { draft, schedulePatch, commitImmediate, flushPending } = useDebouncedChannelAutosave({
    channel,
    svc,
    onError: reportError,
    pendingApiKeyRef: apiKeyInputRef,
    isSavingApiKeyRef,
  })
  const [copiedApiKey, setCopiedApiKey] = React.useState(false)
  const [pulledFilter, setPulledFilter] = React.useState("")
  const [manualIds, setManualIds] = React.useState("")
  const [dragOverUsable, setDragOverUsable] = React.useState(false)
  const [dragOverPulled, setDragOverPulled] = React.useState(false)
  const [inspectingModelId, setInspectingModelId] = React.useState<string | null>(null)
  const [expanded, setExpanded] = React.useState(() => !channel.rawBaseUrl)

  const decisionDialects = decisionEngineDialectIds(dialects)
  const isDecision = draft.dialectId === "typesafe-systemone" || decisionDialects.has(draft.dialectId)
  const usableIdSet = React.useMemo(
    () => new Set(draft.usableModels.map((m) => m.modelId)),
    [draft.usableModels]
  )

  const filteredPulled = React.useMemo(() => {
    const q = pulledFilter.trim().toLowerCase()
    return channel.pulledModels.filter((m) => {
      if (usableIdSet.has(m.modelId)) return false
      if (!q) return true
      return (
        m.modelId.toLowerCase().includes(q) ||
        (m.displayName || "").toLowerCase().includes(q)
      )
    })
  }, [channel.pulledModels, pulledFilter, usableIdSet])

  const addModelIdsToUsable = (ids: readonly string[]) => {
    const clean = ids.map((s) => s.trim()).filter(Boolean)
    if (clean.length === 0) return
    const pulledById = new Map(channel.pulledModels.map((p) => [p.modelId, p]))
    void commitImmediate((prev) => {
      const next = [...prev.usableModels]
      const seen = new Set(next.map((m) => m.modelId))
      for (const id of clean) {
        if (seen.has(id)) continue
        seen.add(id)
        const pulled = pulledById.get(id)
        next.push({
          modelId: id,
          displayName: pulled?.displayName || "",
          supportsTools: !isDecision,
        } as ChannelUsableModel)
      }
      return { ...prev, usableModels: next }
    })
  }

  const removeModelFromUsable = (modelId: string) => {
    if (inspectingModelId === modelId) setInspectingModelId(null)
    void commitImmediate((prev) => ({
      ...prev,
      usableModels: prev.usableModels.filter((m) => m.modelId !== modelId),
    }))
  }

  const scheduleSingleUsableModel = (modelId: string, patch: Partial<ChannelUsableModel>) => {
    schedulePatch((prev) => ({
      ...prev,
      usableModels: prev.usableModels.map((m) =>
        m.modelId === modelId ? ({ ...m, ...patch, modelId } as ChannelUsableModel) : m
      ),
    }))
  }

  const commitSingleUsableModel = (modelId: string, patch: Partial<ChannelUsableModel>) => {
    void commitImmediate((prev) => ({
      ...prev,
      usableModels: prev.usableModels.map((m) =>
        m.modelId === modelId ? ({ ...m, ...patch, modelId } as ChannelUsableModel) : m
      ),
    }))
  }

  const commitApiKeyInput = React.useCallback(async (): Promise<boolean> => {
    if (apiKeySavePromiseRef.current) {
      return apiKeySavePromiseRef.current
    }
    const plain = apiKeyInputRef.current.trim()
    if (!plain) return true
    isSavingApiKeyRef.current = true
    const p: Promise<boolean> = commitImmediate({}, { apiKeyPlaintext: plain })
      .then((ok) => {
        if (ok) {
          setApiKeyInput((cur) => {
            if (cur.trim() === plain) {
              apiKeyInputRef.current = ""
              return ""
            }
            return cur
          })
        }
        return ok
      })
      .finally(() => {
        isSavingApiKeyRef.current = false
        if (apiKeySavePromiseRef.current === p) {
          apiKeySavePromiseRef.current = null
        }
      })
    apiKeySavePromiseRef.current = p
    return p
  }, [commitImmediate])

  const handlePull = async () => {
    try {
      if (apiKeyInputRef.current.trim() || apiKeySavePromiseRef.current) {
        const saved = await commitApiKeyInput()
        if (!saved) return
      }
      await flushPending()
      const res = await svc.pullChannelModels(channel.channelId)
      if (!res.ok) {
        toast.error(
          _t("toast.error", {
            error: res.errorMessage || res.channel?.lastPullError || _t("models.pullFailed"),
          })
        )
      }
    } catch (err) {
      reportError(err)
    }
  }

  const handleDelete = async () => {
    try {
      await svc.deleteChannel(channel.channelId)
      toast.success(_t("channel.deletedToast"))
    } catch (err) {
      reportError(err)
    }
  }

  const handleCopyApiKey = async () => {
    try {
      const plain =
        apiKeyInput.trim() ||
        (channel.hasApiKey ? await svc.getChannelApiKey(channel.channelId) : "")
      if (!plain) return
      const ok = await copyTextToClipboard(plain)
      if (ok) {
        setCopiedApiKey(true)
        setTimeout(() => setCopiedApiKey(false), 1500)
      }
    } catch (err) {
      reportError(err)
    }
  }

  const translateWarning = (code: string): string => {
    switch (code) {
      case "missing_name":
        return _t("warn.missing_name")
      case "missing_base_url":
        return _t("warn.missing_base_url")
      case "missing_api_key":
        return _t("warn.missing_api_key")
      case "no_usable_models":
        return _t("warn.no_usable_models")
      case "invalid_extra_headers_json":
        return _t("warn.invalid_extra_headers_json")
      case "invalid_extra_body_json":
        return _t("warn.invalid_extra_body_json")
      default:
        return code
    }
  }

  const warningSummary =
    channel.validationWarnings.length > 0
      ? channel.validationWarnings.map(translateWarning).join(" · ")
      : ""

  const inspectingModel = React.useMemo(() => {
    const draftModel = draft.usableModels.find((m) => m.modelId === inspectingModelId)
    if (!draftModel) return undefined
    const serverModel = channel.usableModels.find((m) => m.modelId === inspectingModelId)
    return serverModel?.normalizedEndpointUrl && !draftModel.normalizedEndpointUrl
      ? ({ ...draftModel, normalizedEndpointUrl: serverModel.normalizedEndpointUrl } as ChannelUsableModel)
      : draftModel
  }, [channel.usableModels, draft.usableModels, inspectingModelId])

  const toggleExpanded = () => {
    if (expanded && apiKeyInputRef.current.trim()) {
      void commitApiKeyInput()
    }
    setExpanded((v) => !v)
  }

  return (
    <div
      data-slot="model-channel-card"
      data-channel-id={channel.channelId}
      className="flex flex-col border-b border-border last:border-b-0"
    >
      <ContextMenu>
        <ContextMenuTrigger asChild>
          <div className="flex min-h-12 items-center gap-3 px-4 py-2">
            <button
              type="button"
              aria-label={_t("channel.expand")}
              aria-expanded={expanded}
              onClick={toggleExpanded}
              className="grid size-6 shrink-0 place-items-center rounded-md text-muted-foreground transition-colors hover:bg-foreground/[0.06] hover:text-foreground"
            >
              <ChevronRightIcon className="vtl-disclosure size-4" data-open={expanded} />
            </button>

            <button
              type="button"
              onClick={toggleExpanded}
              className={cn(
                "flex min-w-0 flex-1 items-baseline gap-2.5 text-left",
                !draft.enabled && "opacity-55"
              )}
            >
              <span className="shrink-0 text-body font-medium text-foreground">
                {draft.name.trim() || _t("channel.unnamed")}
              </span>
              <span className="shrink-0 rounded-md bg-foreground/[0.06] px-1.5 font-mono text-micro leading-5 text-muted-foreground">
                {draft.dialectId}
              </span>
              {channel.normalizedPreviewUrl ? (
                <span className="min-w-0 truncate font-mono text-label text-muted-foreground">
                  {channel.normalizedPreviewUrl}
                </span>
              ) : null}
            </button>

            {warningSummary ? (
              <Hint label={warningSummary} side="top">
                <span className="flex shrink-0 items-center text-warning-ink">
                  <AlertTriangleIcon className="size-3.5" />
                </span>
              </Hint>
            ) : null}

            <span className="shrink-0 text-label text-muted-foreground tabular-nums">
              {_t("channel.modelsCount", { count: String(draft.usableModels.length) })}
            </span>

            <Switch
              checked={draft.enabled}
              onCheckedChange={(checked) => void commitImmediate({ enabled: checked })}
            />

            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <button
                  type="button"
                  aria-label={_t("channel.more")}
                  className="grid size-7 shrink-0 place-items-center rounded-md text-muted-foreground outline-none transition-colors hover:bg-foreground/[0.07] hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring data-[state=open]:bg-foreground/[0.07]"
                >
                  <MoreHorizontalIcon className="size-4" />
                </button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end" className={MENU_CONTENT_CLASS}>
                <DropdownMenuItem variant="destructive" onSelect={() => void handleDelete()}>
                  <Trash2Icon />
                  {_t("channel.delete")}
                </DropdownMenuItem>
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        </ContextMenuTrigger>
        <ContextMenuContent menuTarget={{ kind: "models.channel", id: channel.channelId }} className={MENU_CONTENT_CLASS}>
          <ContextMenuItem variant="destructive" onSelect={() => void handleDelete()}>
            <Trash2Icon />
            {_t("channel.delete")}
          </ContextMenuItem>
        </ContextMenuContent>
      </ContextMenu>

      {expanded ? (
        <div className="flex flex-col border-t border-border bg-foreground/[0.015]">
          <ChannelRow>
            <span className="text-body text-foreground">{_t("channel.nameLabel")}</span>
            <Input
              value={draft.name}
              onChange={(e) => schedulePatch({ name: e.target.value })}
              placeholder={_t("channel.namePlaceholder")}
              className="h-8 w-72"
            />
          </ChannelRow>

          <ChannelRow>
            <span className="text-body text-foreground">{_t("channel.protocolLabel")}</span>
            <OptionSelect
              size="sm"
              className="w-72"
              aria-label={_t("channel.protocolLabel")}
              value={draft.dialectId}
              onValueChange={(val) => void commitImmediate({ dialectId: val })}
              options={dialects.map((d) => ({
                value: d.dialectId,
                label: d.displayName,
              }))}
            />
          </ChannelRow>

          {proxyEnabled ? (
            <ChannelRow>
              <span className="text-body text-foreground">{_t("channel.proxyLabel")}</span>
              <NetworkProxySelect
                value={draft.proxyId || "default"}
                ariaLabel={_t("channel.proxyLabel")}
                onChange={(nextProxyId) => void commitImmediate({ proxyId: nextProxyId })}
                className="w-72"
              />
            </ChannelRow>
          ) : null}

          <ChannelRow>
            <div className="flex min-w-0 items-baseline gap-2.5">
              <span className="shrink-0 text-body text-foreground">{_t("channel.baseUrlLabel")}</span>
              {channel.normalizedPreviewUrl ? (
                <span className="min-w-0 truncate font-mono text-caption text-muted-foreground">
                  {channel.normalizedPreviewUrl}
                </span>
              ) : null}
              {channel.exactEndpoint ? (
                <span className="shrink-0 rounded-sm bg-foreground/[0.06] px-1.5 font-mono text-micro leading-4 text-muted-foreground">
                  {_t("channel.exactBadge")}
                </span>
              ) : null}
            </div>
            <Input
              value={draft.rawBaseUrl}
              onChange={(e) => schedulePatch({ rawBaseUrl: e.target.value })}
              placeholder={isDecision ? _t("decision.url") : _t("channel.baseUrlPlaceholder")}
              className="h-8 w-80 shrink-0 font-mono text-label"
            />
          </ChannelRow>

          <ChannelRow>
            <span className="text-body text-foreground">{_t("channel.apiKeyLabel")}</span>
            <div className="flex items-center gap-1.5">
              <Input
                type="password"
                value={apiKeyInput}
                onChange={(e) => {
                  apiKeyInputRef.current = e.target.value
                  setApiKeyInput(e.target.value)
                }}
                onBlur={() => {
                  if (apiKeyInputRef.current.trim()) {
                    void commitApiKeyInput()
                  }
                }}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault()
                    void commitApiKeyInput()
                  }
                }}
                placeholder={
                  channel.hasApiKey
                    ? _t("channel.apiKeySavedPlaceholder", {
                        masked: channel.maskedApiKey || "••••",
                      })
                    : _t("channel.apiKeyPlaceholder")
                }
                className="h-8 w-80 font-mono text-label"
              />
              <Hint
                label={copiedApiKey ? _t("channel.copiedApiKey") : _t("channel.copyApiKey")}
                side="top"
              >
                <button
                  type="button"
                  aria-label={_t("channel.copyApiKey")}
                  disabled={!channel.hasApiKey && !apiKeyInput.trim()}
                  onClick={() => void handleCopyApiKey()}
                  className="vtl-press grid size-8 shrink-0 place-items-center rounded-lg border border-border bg-background text-muted-foreground transition-colors hover:bg-muted hover:text-foreground disabled:pointer-events-none disabled:opacity-40"
                >
                  {copiedApiKey ? (
                    <CheckIcon className="size-4 text-success-ink" />
                  ) : (
                    <CopyIcon className="size-4" />
                  )}
                </button>
              </Hint>
            </div>
          </ChannelRow>

          {channel.lastPullError ? (
            <ChannelRow className="justify-start gap-2 text-label text-warning-ink">
              <AlertTriangleIcon className="size-4 shrink-0" />
              <div className="min-w-0 flex-1" role="alert">
                <p className="font-medium">{_t("channels.pullFailed")}</p>
                <p className="text-muted-foreground">{_t("channels.pullHint")}</p>
              </div>
            </ChannelRow>
          ) : null}

          <div className="grid grid-cols-2 divide-x divide-border border-t border-border bg-background">
            <div
              onDragOver={(e) => {
                if (e.dataTransfer.types.includes("application/x-vantaloom-usable-model")) {
                  e.preventDefault()
                  setDragOverPulled(true)
                }
              }}
              onDragLeave={() => setDragOverPulled(false)}
              onDrop={(e) => {
                setDragOverPulled(false)
                const mid = e.dataTransfer.getData("application/x-vantaloom-usable-model")
                if (mid) {
                  e.preventDefault()
                  removeModelFromUsable(mid)
                }
              }}
              className={cn(
                "flex min-w-0 flex-col transition-colors",
                dragOverPulled && "bg-info/10"
              )}
            >
              <div className="flex h-10 items-center justify-between gap-2 border-b border-border px-3">
                <div className="flex items-baseline gap-1.5">
                  <span className="text-label font-medium text-foreground">
                    {_t("models.pulledHeader")}
                  </span>
                  <span className="text-caption text-muted-foreground tabular-nums">
                    {filteredPulled.length}
                  </span>
                </div>
                <div className="flex items-center gap-1">
                  {filteredPulled.length > 0 ? (
                    <Button
                      type="button"
                      size="xs"
                      variant="ghost"
                      onClick={() =>
                        addModelIdsToUsable(filteredPulled.map((m) => m.modelId))
                      }
                    >
                      {_t("models.moveAllRight")}
                    </Button>
                  ) : null}
                  <Button
                    type="button"
                    size="xs"
                    variant="outline"
                    disabled={isPulling || !draft.rawBaseUrl.trim()}
                    onClick={() => void handlePull()}
                  >
                    <RefreshCwIcon className={cn(isPulling && "animate-spin")} />
                    {isPulling ? _t("models.pullingBtn") : _t("models.pullBtn")}
                  </Button>
                </div>
              </div>

              {channel.pulledModels.length > 5 ? (
                <div className="border-b border-border px-2.5 py-1.5">
                  <SearchField
                    value={pulledFilter}
                    onChange={setPulledFilter}
                    placeholder={_t("models.searchPulledPlaceholder")}
                    className="w-full"
                  />
                </div>
              ) : null}

              <div className="flex max-h-60 min-h-28 flex-col overflow-y-auto p-1.5">
                {filteredPulled.length === 0 ? (
                  <div className="flex flex-1 items-center justify-center py-6 text-label text-muted-foreground">
                    {_t("models.emptyPulled")}
                  </div>
                ) : (
                  filteredPulled.map((pm) => (
                    <div
                      key={pm.modelId}
                      draggable
                      onDragStart={(e) => {
                        e.dataTransfer.setData(
                          "application/x-vantaloom-pulled-model",
                          pm.modelId
                        )
                        e.dataTransfer.effectAllowed = "move"
                      }}
                      className="group flex h-8 cursor-grab items-center justify-between gap-2 rounded-lg px-2 text-body transition-colors hover:bg-muted/60 active:cursor-grabbing"
                    >
                      <div className="flex min-w-0 items-center gap-2">
                        <GripVerticalIcon className="size-3.5 shrink-0 text-muted-foreground/60" />
                        <RecognizedModelIcon
                          modelId={pm.modelId}
                          vendor={pm.catalog?.vendor}
                          className="size-3.5"
                        />
                        <span className="truncate font-mono text-label text-foreground">
                          {pm.modelId}
                        </span>
                        {pm.catalog && pm.catalog.contextWindow > 0 ? (
                          <span className="shrink-0 rounded-sm bg-foreground/[0.06] px-1 font-mono text-micro leading-4 text-muted-foreground">
                            {Math.round(pm.catalog.contextWindow / 1000)}K
                          </span>
                        ) : null}
                      </div>
                      <Hint label={_t("models.addOneHint")} side="top">
                        <button
                          type="button"
                          aria-label={_t("models.addOneHint")}
                          onClick={() => addModelIdsToUsable([pm.modelId])}
                          className="grid size-6 shrink-0 place-items-center rounded-md text-muted-foreground transition-colors hover:bg-foreground/[0.08] hover:text-foreground"
                        >
                          <ArrowRightIcon className="size-3.5" />
                        </button>
                      </Hint>
                    </div>
                  ))
                )}
              </div>
            </div>

            <div
              onDragOver={(e) => {
                if (e.dataTransfer.types.includes("application/x-vantaloom-pulled-model")) {
                  e.preventDefault()
                  setDragOverUsable(true)
                }
              }}
              onDragLeave={() => setDragOverUsable(false)}
              onDrop={(e) => {
                setDragOverUsable(false)
                const mid = e.dataTransfer.getData("application/x-vantaloom-pulled-model")
                if (mid) {
                  e.preventDefault()
                  addModelIdsToUsable([mid])
                }
              }}
              className={cn(
                "flex min-w-0 flex-col transition-colors",
                dragOverUsable && "bg-info/10"
              )}
            >
              <div className="flex h-10 items-center justify-between gap-2 border-b border-border px-3">
                <div className="flex items-baseline gap-1.5">
                  <span className="text-label font-medium text-foreground">
                    {_t("models.usableHeader")}
                  </span>
                  <span className="text-caption text-muted-foreground tabular-nums">
                    {draft.usableModels.length}
                  </span>
                </div>
                {draft.usableModels.length > 0 ? (
                  <Button
                    type="button"
                    size="xs"
                    variant="ghost"
                    onClick={() => {
                      setInspectingModelId(null)
                      void commitImmediate({ usableModels: [] })
                    }}
                  >
                    {_t("models.clearUsable")}
                  </Button>
                ) : null}
              </div>

              <div className="flex items-center gap-1.5 border-b border-border px-2.5 py-1.5">
                <Input
                  value={manualIds}
                  onChange={(e) => setManualIds(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") {
                      e.preventDefault()
                      const ids = manualIds.split(/[\n,;\s]+/)
                      setManualIds("")
                      addModelIdsToUsable(ids)
                    }
                  }}
                  placeholder={_t("models.manualInputPlaceholder")}
                  className="h-8 flex-1 font-mono text-label"
                />
                <Button
                  type="button"
                  variant="outline"
                  size="sm"
                  disabled={!manualIds.trim()}
                  onClick={() => {
                    const ids = manualIds.split(/[\n,;\s]+/)
                    setManualIds("")
                    addModelIdsToUsable(ids)
                  }}
                >
                  {_t("models.manualAddBtn")}
                </Button>
              </div>

              <div className="flex max-h-60 min-h-28 flex-col overflow-y-auto p-1.5">
                {draft.usableModels.length === 0 ? (
                  <div className="flex flex-1 items-center justify-center py-6 text-label text-muted-foreground">
                    {_t("models.emptyUsable")}
                  </div>
                ) : (
                  draft.usableModels.map((um) => {
                    const isInspecting = inspectingModelId === um.modelId
                    return (
                      <div
                        key={um.modelId}
                        draggable
                        onDragStart={(e) => {
                          e.dataTransfer.setData(
                            "application/x-vantaloom-usable-model",
                            um.modelId
                          )
                          e.dataTransfer.effectAllowed = "move"
                        }}
                        className={cn(
                          "group flex h-8 cursor-grab items-center justify-between gap-2 rounded-lg px-2 text-body transition-colors active:cursor-grabbing",
                          isInspecting ? "bg-muted text-foreground" : "hover:bg-muted/60"
                        )}
                      >
                        <div className="flex min-w-0 flex-1 items-center gap-2">
                          <GripVerticalIcon className="size-3.5 shrink-0 text-muted-foreground/60" />
                          <RecognizedModelIcon
                            modelId={um.modelId}
                            vendor={um.vendor}
                            className="size-3.5"
                          />
                          <span className="truncate text-label font-medium text-foreground">
                            {um.displayName || um.modelId}
                          </span>
                          {!isDecision && um.contextWindow > 0 ? (
                            <span className="shrink-0 rounded-sm bg-foreground/[0.06] px-1 font-mono text-micro leading-4 text-muted-foreground">
                              {Math.round(um.contextWindow / 1000)}K
                            </span>
                          ) : null}
                          {um.dialectOverride ? (
                            <span className="shrink-0 rounded-sm bg-foreground/[0.06] px-1 font-mono text-micro leading-4 text-info-ink">
                              {um.dialectOverride}
                            </span>
                          ) : null}
                        </div>

                        <div className="flex shrink-0 items-center gap-0.5">
                          <Hint label={_t("models.detailHint")} side="top">
                            <button
                              type="button"
                              aria-label={_t("models.detailHint")}
                              aria-pressed={isInspecting}
                              onClick={() =>
                                setInspectingModelId(isInspecting ? null : um.modelId)
                              }
                              className={cn(
                                "grid size-6 place-items-center rounded-md transition-colors hover:bg-foreground/[0.08] hover:text-foreground",
                                isInspecting ? "text-foreground" : "text-muted-foreground"
                              )}
                            >
                              <SlidersHorizontalIcon className="size-3.5" />
                            </button>
                          </Hint>
                          <Hint label={_t("models.removeOneHint")} side="top">
                            <button
                              type="button"
                              aria-label={_t("models.removeOneHint")}
                              onClick={() => removeModelFromUsable(um.modelId)}
                              className="grid size-6 place-items-center rounded-md text-muted-foreground transition-colors hover:bg-destructive/10 hover:text-destructive"
                            >
                              <XIcon className="size-3.5" />
                            </button>
                          </Hint>
                        </div>
                      </div>
                    )
                  })
                )}
              </div>
            </div>
          </div>

          {inspectingModel && (isDecision || decisionDialects.has(inspectingModel.dialectOverride)) ? (
            <DecisionModelPanel
              key={inspectingModel.modelId}
              model={inspectingModel}
              channelId={channel.channelId}
              onChange={(patch) => commitSingleUsableModel(inspectingModel.modelId, patch)}
              onRename={(displayName) => scheduleSingleUsableModel(inspectingModel.modelId, { displayName })}
              onClose={() => setInspectingModelId(null)}
              onFlush={flushPending}
            />
          ) : inspectingModel ? (
            <UsableModelDrillDownPanel
              channelId={channel.channelId}
              rawBaseUrl={draft.rawBaseUrl}
              proxyId={draft.proxyId}
              model={inspectingModel}
              catalogDefaults={
                channel.pulledModels.find((p) => p.modelId === inspectingModel.modelId)?.catalog
              }
              channelDialectId={draft.dialectId}
              dialects={dialects}
              onDebouncedChange={(patch) =>
                scheduleSingleUsableModel(inspectingModel.modelId, patch)
              }
              onImmediateChange={(patch) =>
                commitSingleUsableModel(inspectingModel.modelId, patch)
              }
              onClose={() => setInspectingModelId(null)}
            />
          ) : null}
        </div>
      ) : null}
    </div>
  )
}
