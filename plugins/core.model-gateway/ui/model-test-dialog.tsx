import * as React from "react"
import {
  AlertTriangleIcon,
  CheckCircle2Icon,
  CheckIcon,
  ChevronRightIcon,
  CopyIcon,
  Loader2Icon,
  PlayIcon,
} from "lucide-react"
import type { ChannelUsableModel, TestChannelModelResponse } from "@vantaloom/contracts"

import { Button } from "@vantaloom/ui/components/button"
import { CodeEditor } from "@vantaloom/ui/components/code-editor"
import {
  Dialog,
  DialogBody,
  DialogContent,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@vantaloom/ui/components/dialog"
import { OptionSelect } from "@vantaloom/ui/components/option-select"
import { copyTextToClipboard } from "@vantaloom/ui/lib/clipboard"
import { cn } from "@vantaloom/ui/lib/utils"

import { Hint } from "@vantaloom/plugin-sdk/shared/hint"
import { useT } from "@vantaloom/plugin-sdk/shared/i18n"

import { useModelGateway } from "./modules/model-gateway/api"
import { NS } from "./i18n"

export function ModelTestDialog({
  open,
  onOpenChange,
  channelId,
  rawBaseUrl,
  proxyId,
  model,
}: {
  open: boolean
  onOpenChange: (next: boolean) => void
  channelId: string
  rawBaseUrl: string
  proxyId: string
  model: ChannelUsableModel
}) {
  const _t = useT(NS)
  const svc = useModelGateway()

  const [mode, setMode] = React.useState<"stream" | "non_stream">(
    model.disableStreaming ? "non_stream" : "stream"
  )
  const [prompt, setPrompt] = React.useState(() => _t("test.promptDefault"))
  const [running, setRunning] = React.useState(false)
  const [result, setResult] = React.useState<TestChannelModelResponse | null>(null)
  const [showRequestPreview, setShowRequestPreview] = React.useState(false)
  const [copiedDiag, setCopiedDiag] = React.useState(false)

  React.useEffect(() => {
    if (open) {
      setMode(model.disableStreaming ? "non_stream" : "stream")
      setResult(null)
      setShowRequestPreview(false)
      setCopiedDiag(false)
    }
  }, [open, model.modelId, model.disableStreaming])

  const handleRunTest = React.useCallback(async () => {
    if (running) return
    setRunning(true)
    setCopiedDiag(false)
    try {
      const res = await svc.testChannelModel({
        channelId,
        modelId: model.modelId,
        prompt: prompt.trim() || _t("test.promptDefault"),
        stream: mode === "stream",
        dialectOverride: model.dialectOverride || "",
        rawBaseUrlOverride: rawBaseUrl,
        proxyIdOverride: proxyId,
      })
      setResult(res)
      if (!res.ok) {
        setShowRequestPreview(true)
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err)
      setResult({
        $typeName: "vantaloom.plugins.model_gateway.v1.TestChannelModelResponse",
        ok: false,
        streamUsed: mode === "stream",
        resolvedDialectId: model.dialectOverride || "",
        resolvedEndpointUrl: model.normalizedEndpointUrl || rawBaseUrl,
        upstreamModel: model.modelId,
        httpStatus: 0,
        ttftMs: 0,
        totalMs: 0,
        chunkCount: 0,
        outputText: "",
        thinkingText: "",
        stopReason: "",
        errorCode: "client_rpc_error",
        errorSummary: msg,
        errorDetail: msg,
        rawUpstreamBody: "",
        requestPreviewJson: "",
      })
    } finally {
      setRunning(false)
    }
  }, [_t, channelId, mode, model, prompt, proxyId, rawBaseUrl, running, svc])

  const handleCopyDiagnostics = async () => {
    if (!result) return
    const parts: string[] = [
      `status: ${result.ok ? "OK" : "FAILED"}`,
      `model: ${result.upstreamModel || model.modelId}`,
      `dialect: ${result.resolvedDialectId}`,
      `endpoint: ${result.resolvedEndpointUrl}`,
      `stream: ${result.streamUsed}`,
    ]
    if (result.httpStatus > 0) parts.push(`http_status: ${result.httpStatus}`)
    if (result.errorCode) parts.push(`error_code: ${result.errorCode}`)
    if (result.ttftMs > 0) parts.push(`ttft_ms: ${result.ttftMs}`)
    if (result.totalMs > 0) parts.push(`total_ms: ${result.totalMs}`)
    if (result.errorSummary) parts.push(`\nsummary:\n${result.errorSummary}`)
    if (result.errorDetail) parts.push(`\ndetail:\n${result.errorDetail}`)
    if (result.outputText) parts.push(`\noutput:\n${result.outputText}`)
    if (result.requestPreviewJson) parts.push(`\nrequest_preview:\n${result.requestPreviewJson}`)
    if (await copyTextToClipboard(parts.join("\n"))) {
      setCopiedDiag(true)
      window.setTimeout(() => setCopiedDiag(false), 1600)
    }
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent aria-describedby={undefined} className="max-w-xl">
        <DialogHeader>
          <DialogTitle>{_t("test.dialogTitle", { id: model.modelId })}</DialogTitle>
        </DialogHeader>

        <DialogBody className="gap-0 p-0">
          <div className="flex min-h-12 items-center justify-between gap-4 border-b border-border px-5 py-2.5">
            <span className="shrink-0 text-body text-foreground">{_t("test.modeLabel")}</span>
            <OptionSelect
              size="sm"
              className="w-60"
              aria-label={_t("test.modeLabel")}
              value={mode}
              onValueChange={(val) => setMode(val as "stream" | "non_stream")}
              options={[
                { value: "stream", label: _t("test.modeStream") },
                { value: "non_stream", label: _t("test.modeNonStream") },
              ]}
            />
          </div>

          <div className="flex flex-col gap-2 border-b border-border px-5 py-3">
            <div className="flex items-center justify-between gap-2">
              <span className="text-body text-foreground">{_t("test.promptLabel")}</span>
              {model.normalizedEndpointUrl ? (
                <span className="min-w-0 truncate font-mono text-caption text-muted-foreground">
                  {model.normalizedEndpointUrl}
                </span>
              ) : null}
            </div>
            <CodeEditor
              value={prompt}
              onChange={setPrompt}
              onSubmit={() => void handleRunTest()}
              language="text"
              minRows={2}
              maxRows={8}
              disabled={running}
              placeholder={_t("test.promptPlaceholder")}
              aria-label={_t("test.promptLabel")}
            />
          </div>

          {result ? (
            <div className="flex flex-col divide-y divide-border bg-foreground/[0.015]">
              {/* 状态与核心指标栏 */}
              <div className="flex flex-wrap items-center justify-between gap-2 px-5 py-2.5">
                <div className="flex min-w-0 items-center gap-2">
                  {result.ok ? (
                    <CheckCircle2Icon className="size-4 shrink-0 text-success-ink" />
                  ) : (
                    <AlertTriangleIcon className="size-4 shrink-0 text-destructive" />
                  )}
                  <span
                    className={cn(
                      "text-label font-medium",
                      result.ok ? "text-success-ink" : "text-destructive"
                    )}
                  >
                    {result.ok ? _t("test.statusOk") : _t("test.statusFailed")}
                  </span>
                  {result.httpStatus > 0 ? (
                    <span className="rounded-sm bg-foreground/[0.06] px-1.5 font-mono text-micro leading-4 text-foreground">
                      HTTP {result.httpStatus}
                    </span>
                  ) : null}
                  {!result.ok && result.errorCode ? (
                    <span className="rounded-sm bg-destructive/10 px-1.5 font-mono text-micro leading-4 text-destructive">
                      {result.errorCode}
                    </span>
                  ) : null}
                </div>

                <div className="flex items-center gap-1.5">
                  {result.ttftMs > 0 ? (
                    <span className="rounded-sm bg-foreground/[0.05] px-1.5 font-mono text-micro leading-4 text-muted-foreground tabular-nums">
                      {_t("test.metricTtft", { ms: result.ttftMs })}
                    </span>
                  ) : null}
                  {result.totalMs > 0 ? (
                    <span className="rounded-sm bg-foreground/[0.05] px-1.5 font-mono text-micro leading-4 text-muted-foreground tabular-nums">
                      {_t("test.metricTotal", { ms: result.totalMs })}
                    </span>
                  ) : null}
                  {result.streamUsed && result.chunkCount > 0 ? (
                    <span className="rounded-sm bg-foreground/[0.05] px-1.5 font-mono text-micro leading-4 text-muted-foreground tabular-nums">
                      {_t("test.metricChunks", { count: result.chunkCount })}
                    </span>
                  ) : null}
                  {result.usage &&
                  (Number(result.usage.inputTokens) > 0 ||
                    Number(result.usage.outputTokens) > 0) ? (
                    <span className="rounded-sm bg-foreground/[0.05] px-1.5 font-mono text-micro leading-4 text-muted-foreground tabular-nums">
                      {_t("test.metricTokens", {
                        input: Number(result.usage.inputTokens),
                        output: Number(result.usage.outputTokens),
                      })}
                    </span>
                  ) : null}
                  <Hint
                    label={
                      copiedDiag ? _t("test.copiedDiagnostics") : _t("test.copyDiagnostics")
                    }
                    side="top"
                  >
                    <button
                      type="button"
                      aria-label={_t("test.copyDiagnostics")}
                      onClick={() => void handleCopyDiagnostics()}
                      className="vtl-press grid size-6 shrink-0 place-items-center rounded-md border border-border bg-background text-muted-foreground transition-colors hover:bg-muted hover:text-foreground"
                    >
                      {copiedDiag ? (
                        <CheckIcon className="size-3.5 text-success-ink" />
                      ) : (
                        <CopyIcon className="size-3.5" />
                      )}
                    </button>
                  </Hint>
                </div>
              </div>

              {/* 错误摘要与排障详情 */}
              {!result.ok ? (
                <div className="flex flex-col gap-2 bg-destructive/[0.03] px-5 py-3">
                  {result.errorSummary ? (
                    <div className="text-label font-medium break-words text-destructive">
                      {result.errorSummary}
                    </div>
                  ) : null}
                  {result.errorDetail ? (
                    <pre className="max-h-48 overflow-auto rounded-lg border border-border bg-background p-3 font-mono text-caption leading-relaxed whitespace-pre-wrap break-all text-foreground">
                      {result.errorDetail}
                    </pre>
                  ) : null}
                </div>
              ) : null}

              {/* 思考输出（若存在） */}
              {result.thinkingText ? (
                <div className="flex flex-col gap-1.5 px-5 py-3">
                  <span className="text-caption font-medium text-muted-foreground">
                    {_t("test.thinkingHeader")}
                  </span>
                  <div className="max-h-36 overflow-y-auto rounded-lg border border-border bg-background px-3 py-2 text-label leading-relaxed whitespace-pre-wrap break-words text-muted-foreground">
                    {result.thinkingText}
                  </div>
                </div>
              ) : null}

              {/* 模型回复文本（即使断流也保留已收到部分） */}
              {result.ok || result.outputText ? (
                <div className="flex flex-col gap-1.5 px-5 py-3">
                  <span className="text-caption font-medium text-muted-foreground">
                    {_t("test.outputHeader")}
                  </span>
                  <div className="max-h-48 overflow-y-auto rounded-lg border border-border bg-background px-3 py-2 text-body leading-relaxed whitespace-pre-wrap break-words text-foreground">
                    {result.outputText || _t("test.outputEmpty")}
                  </div>
                </div>
              ) : null}

              {/* 脱敏请求预览折叠栏 */}
              {result.requestPreviewJson ? (
                <div className="flex flex-col">
                  <button
                    type="button"
                    onClick={() => setShowRequestPreview((v) => !v)}
                    className="flex h-9 items-center gap-1.5 px-5 text-left text-caption font-medium text-muted-foreground transition-colors hover:bg-muted/40 hover:text-foreground"
                  >
                    <ChevronRightIcon
                      className={cn(
                        "size-3.5 shrink-0 transition-transform duration-150",
                        showRequestPreview && "rotate-90"
                      )}
                    />
                    <span>{_t("test.requestPreviewHeader")}</span>
                  </button>
                  {showRequestPreview ? (
                    <div className="px-5 pb-3">
                      <pre className="max-h-40 overflow-auto rounded-lg border border-border bg-background p-3 font-mono text-caption leading-relaxed whitespace-pre-wrap break-all text-muted-foreground">
                        {result.requestPreviewJson}
                      </pre>
                    </div>
                  ) : null}
                </div>
              ) : null}
            </div>
          ) : null}
        </DialogBody>

        <DialogFooter>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            disabled={running}
            onClick={() => onOpenChange(false)}
          >
            {_t("test.closeBtn")}
          </Button>
          <Button
            type="button"
            size="sm"
            disabled={running}
            onClick={() => void handleRunTest()}
          >
            {running ? (
              <Loader2Icon className="animate-spin" />
            ) : (
              <PlayIcon />
            )}
            {running
              ? _t("test.runningBtn")
              : result
                ? _t("test.rerunBtn")
                : _t("test.runBtn")}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  )
}
