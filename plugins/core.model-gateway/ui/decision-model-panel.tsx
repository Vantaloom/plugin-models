import * as React from "react"
import type { ChannelUsableModel, TestChannelModelResponse } from "@vantaloom/contracts"
import { Input } from "@vantaloom/ui/components/input"
import { Button } from "@vantaloom/ui/components/button"
import { Switch } from "@vantaloom/ui/components/switch"
import { useT } from "@vantaloom/plugin-sdk/shared/i18n"
import { useModelGateway } from "./modules/model-gateway/api"
import { NS } from "./i18n"

const choices = [
  ["jevLongContext", "decision.context"],
  ["jevAllowImages", "decision.images"],
  ["jevPreferMultipart", "decision.multipart"],
  ["jevCompressZstd", "decision.zstd"],
] as const

export function DecisionModelPanel({ model, channelId, onChange, onClose, onRename, onFlush }: {
  model: ChannelUsableModel
  channelId: string
  onChange: (patch: Partial<ChannelUsableModel>) => void
  onRename: (value: string) => void
  onClose: () => void
  onFlush: () => Promise<void>
}) {
  const _t = useT(NS)
  const svc = useModelGateway()
  const [question, setQuestion] = React.useState(() => _t("decision.sample"))
  const [result, setResult] = React.useState<TestChannelModelResponse>()
  const [error, setError] = React.useState("")
  const [busy, setBusy] = React.useState(false)
  const run = async () => {
    setBusy(true)
    setResult(undefined)
    setError("")
    try {
      await onFlush()
      const res = await svc.testChannelModel({
        channelId, modelId: model.modelId, prompt: question.trim(), stream: false, dialectOverride: "typesafe-systemone",
      })
      setResult(res)
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    } finally {
      setBusy(false)
    }
  }
  return (
    <section className="flex flex-col gap-3 border-t border-border p-4">
      <div className="flex items-center justify-between gap-3">
        <h3 className="text-body font-semibold">{_t("decision.title")} · {model.modelId}</h3>
        <Button variant="ghost" size="sm" onClick={onClose}>{_t("decision.close")}</Button>
      </div>
      <label className="flex items-center justify-between gap-2 text-body">
        {_t("detail.displayNameLabel")}
        <Input className="max-w-xs" value={model.displayName} onChange={(e) => onRename(e.target.value)} />
      </label>
      {model.dialectOverride && (
        <Button variant="outline" size="sm" onClick={() => onChange({ dialectOverride: "" })}>
          {_t("decision.restore")}
        </Button>
      )}
      {choices.map(([key, title]) => (
        <label key={key} className="flex items-center justify-between gap-2 text-body">
          {_t(title)}
          <Switch checked={!!model[key]} aria-label={_t(title)} onCheckedChange={(v) => onChange({ [key]: v })} />
        </label>
      ))}
      <div className="flex items-center gap-2">
        <Input value={question} onChange={(e) => setQuestion(e.target.value)} aria-label={_t("decision.probe")} />
        <Button size="sm" disabled={!question.trim() || busy} onClick={() => void run()}>
          {busy ? "…" : _t("decision.probe")}
        </Button>
      </div>
      {(error || (result && !result.ok)) && <div role="alert" className="space-y-1 rounded-lg border border-warning/40 bg-warning/5 p-3 text-label">
        <p className="font-medium">{_t("decision.failed")}</p>
        <p className="text-muted-foreground">{_t("decision.hint")}</p>
      </div>}
      {result?.ok && <div aria-live="polite">
        <div className="text-label text-muted-foreground">{_t("decision.result", { ms: String(result.totalMs) })}</div>
        <pre className="max-h-48 overflow-auto whitespace-pre-wrap text-label">
          {result.outputText}
        </pre>
      </div>}
    </section>
  )
}
