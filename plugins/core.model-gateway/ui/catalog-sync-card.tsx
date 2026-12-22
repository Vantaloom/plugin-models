import * as React from "react"
import { AlertTriangleIcon, RefreshCwIcon } from "lucide-react"

import { Button } from "@vantaloom/ui/components/button"
import { toast } from "@vantaloom/ui/components/sonner"
import { Switch } from "@vantaloom/ui/components/switch"
import { cn } from "@vantaloom/ui/lib/utils"

import { NetworkProxySelect } from "@vantaloom/plugin-sdk/plugins/network-proxy/api"
import { useT } from "@vantaloom/plugin-sdk/shared/i18n"

import { useModelGateway, useModelGatewayValue } from "./modules/model-gateway/api"
import { NS } from "./i18n"

const selectCatalog = (s: ReturnType<typeof useModelGateway>) => s.catalogStatus()
const selectSyncingCat = (s: ReturnType<typeof useModelGateway>) => s.isSyncingCatalog()

export function CatalogSyncCard({ proxyEnabled }: { proxyEnabled: boolean }) {
  const _t = useT(NS)
  const svc = useModelGateway()
  const catStatus = useModelGatewayValue(selectCatalog)
  const syncingCat = useModelGatewayValue(selectSyncingCat)

  const reportError = (err: unknown) => {
    toast.error(_t("toast.error", { error: err instanceof Error ? err.message : String(err) }))
  }

  const handleSyncCatalog = async () => {
    try {
      const res = await svc.syncCatalogNow(catStatus?.syncProxyId)
      if (res.errorMessage) {
        toast.error(_t("toast.error", { error: res.errorMessage }))
      } else if (res.updated) {
        toast.success(_t("catalog.syncUpdatedToast"))
      } else {
        toast.info(_t("catalog.syncUpToDateToast"))
      }
    } catch (err) {
      reportError(err)
    }
  }

  const handleUpdateSettings = async (autoSyncEnabled: boolean, syncProxyId: string) => {
    try {
      await svc.updateCatalogSettings(autoSyncEnabled, syncProxyId)
    } catch (err) {
      reportError(err)
    }
  }

  const catalogMeta = catStatus
    ? catStatus.usingBundledBaseline
      ? _t("catalog.metaBundled", { count: String(catStatus.modelCount) })
      : _t("catalog.metaSynced", {
          count: String(catStatus.modelCount),
          sha: (catStatus.activeCommitSha || "").slice(0, 7),
        })
    : undefined

  return (
    <section className="overflow-hidden rounded-xl border border-border">
      <div className="flex h-11 items-center justify-between gap-3 border-b border-border px-4">
        <div className="flex min-w-0 items-baseline gap-2.5">
          <h3 className="text-body font-semibold text-foreground">{_t("catalog.title")}</h3>
          {catalogMeta ? (
            <span className="truncate font-mono text-label text-muted-foreground">
              {catalogMeta}
            </span>
          ) : null}
        </div>
        <div className="flex shrink-0 items-center gap-1.5">
          <Button
            type="button"
            variant="ghost"
            size="xs"
            disabled={syncingCat}
            onClick={() => void handleSyncCatalog()}
          >
            <RefreshCwIcon className={cn(syncingCat && "animate-spin")} />
            {syncingCat ? _t("catalog.syncing") : _t("catalog.syncNow")}
          </Button>
        </div>
      </div>

      <div className="flex flex-col">
        <div className="flex min-h-12 items-center justify-between gap-4 border-b border-border px-4 py-2 last:border-b-0">
          <span className="text-body text-foreground">{_t("catalog.autoSync")}</span>
          <Switch
            checked={catStatus?.autoSyncEnabled ?? false}
            onCheckedChange={(checked) =>
              void handleUpdateSettings(checked, catStatus?.syncProxyId ?? "default")
            }
          />
        </div>

        {proxyEnabled ? (
          <div className="flex min-h-12 items-center justify-between gap-4 border-b border-border px-4 py-2 last:border-b-0">
            <span className="text-body text-foreground">{_t("catalog.proxyLabel")}</span>
            <NetworkProxySelect
              value={catStatus?.syncProxyId || "default"}
              ariaLabel={_t("catalog.proxyLabel")}
              onChange={(nextProxyId) => {
                void handleUpdateSettings(catStatus?.autoSyncEnabled ?? false, nextProxyId)
              }}
              className="w-60"
            />
          </div>
        ) : null}

        {catStatus?.lastSyncError ? (
          <div className="flex min-h-12 items-center justify-start gap-2 border-b border-border px-4 py-2 text-label text-warning-ink last:border-b-0">
            <AlertTriangleIcon className="size-4 shrink-0" />
            <span className="min-w-0 flex-1 truncate">{catStatus.lastSyncError}</span>
          </div>
        ) : null}
      </div>
    </section>
  )
}
