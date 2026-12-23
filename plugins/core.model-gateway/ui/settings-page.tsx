import * as React from "react"
import { PlusIcon } from "lucide-react"
import { PluginCrashCard } from "@vantaloom/plugin-sdk/shared/plugin-crash-card"

import { Button } from "@vantaloom/ui/components/button"
import { toast } from "@vantaloom/ui/components/sonner"

import { useNetworkProxySnapshot } from "@vantaloom/plugin-sdk/plugins/network-proxy/api"
import { useT } from "@vantaloom/plugin-sdk/shared/i18n"

import { useModelGateway, useModelGatewayValue } from "./modules/model-gateway/api"
import { CatalogSyncCard } from "./catalog-sync-card"
import { ChannelEditorSection } from "./channel-editor-section"
import { NS } from "./i18n"
import { RetrySettingsCard } from "./retry-settings-card"

const selectDialects = (s: ReturnType<typeof useModelGateway>) => s.dialects()
const selectChannels = (s: ReturnType<typeof useModelGateway>) => s.channels()
const selectLoadError = (s: ReturnType<typeof useModelGateway>) => s.lastLoadError?.() ?? null
const selectLoading = (s: ReturnType<typeof useModelGateway>) => s.isInitialLoading()

export function ModelChannelsSettingsPage() {
  const _t = useT(NS)
  const svc = useModelGateway()
  const dialects = useModelGatewayValue(selectDialects)
  const channels = useModelGatewayValue(selectChannels)
  const loadError = useModelGatewayValue(selectLoadError)
  const loading = useModelGatewayValue(selectLoading)
  const unavailable = !!loadError || !dialects.length
  const proxySnap = useNetworkProxySnapshot()

  const handleCreateChannel = async () => {
    const defaultDialect = dialects[0]?.dialectId
    if (!defaultDialect || unavailable) return
    const name = _t("channel.defaultNewName", { n: String(channels.length + 1) })
    try {
      await svc.upsertChannel({
        name,
        dialectId: defaultDialect,
        rawBaseUrl: "",
        proxyId: "default",
        enabled: true,
        usableModels: [],
        sortOrder: channels.length + 1,
      })
    } catch (err) {
      toast.error(
        _t("toast.error", { error: err instanceof Error ? err.message : String(err) })
      )
    }
  }

  return (
    <div className="flex flex-col gap-6">
      <section className="overflow-hidden rounded-xl border border-border">
        <div className="flex h-11 items-center justify-between gap-3 border-b border-border px-4">
          <div className="flex min-w-0 items-baseline gap-2.5">
            <h3 className="text-body font-semibold text-foreground">
              {_t("channels.sectionTitle")}
            </h3>
            {channels.length > 0 ? (
              <span className="truncate font-mono text-label text-muted-foreground">
                {channels.length}
              </span>
            ) : null}
          </div>
          <div className="flex shrink-0 items-center gap-1.5">
            <Button
              type="button"
              size="xs"
              variant="ghost"
              disabled={unavailable || loading}
              onClick={() => void handleCreateChannel()}
            >
              <PlusIcon />
              {_t("channels.addBtn")}
            </Button>
          </div>
        </div>

        <div className="flex flex-col">
          {loading ? <p role="status" className="p-4 text-body text-muted-foreground">{_t("channels.loading")}</p> : unavailable ? (
            <PluginCrashCard className="max-w-none p-3"
              title={_t(loadError ? "channels.unavailable" : "channels.missing")}
              detail={_t(loadError ? "channels.retryHint" : "channels.hint")}
              retryLabel={_t("channels.retryLoad")} onRetry={() => void svc.refresh()} />
          ) : channels.length === 0 ? (
            <div className="flex min-h-12 items-center justify-center border-b border-border px-4 py-2 text-body text-muted-foreground last:border-b-0">
              {_t("channels.empty")}
            </div>
          ) : (
            channels.map((ch) => (
              <ChannelEditorSection
                key={ch.channelId}
                channel={ch}
                dialects={dialects}
                proxyEnabled={proxySnap.enabled}
              />
            ))
          )}
        </div>
      </section>

      <CatalogSyncCard proxyEnabled={proxySnap.enabled} />

      <RetrySettingsCard />
    </div>
  )
}
