// 自动重试策略的那一组行（L79）：设置页的「自动重试」卡和模型下钻的「单独设置」共用。
// 改一项就整份保存；后端校验不过（越界、正则无效）toast 后端的原话，数字框回到原值、规则输入框里的字不清。

import * as React from "react"
import { PlusIcon, XIcon } from "lucide-react"
import { RetryBackoffMode, RetryRuleKind } from "@vantaloom/contracts"

import { Button } from "@vantaloom/ui/components/button"
import { Input } from "@vantaloom/ui/components/input"
import { OptionSelect } from "@vantaloom/ui/components/option-select"
import { SettingsRow, SettingsRowLabel } from "@vantaloom/ui/components/settings-card"
import { toast } from "@vantaloom/ui/components/sonner"
import { Switch } from "@vantaloom/ui/components/switch"
import { cn } from "@vantaloom/ui/lib/utils"

import { Hint } from "@vantaloom/plugin-sdk/shared/hint"
import { useT } from "@vantaloom/plugin-sdk/shared/i18n"

import type { RetryPolicyDraft, RetryRuleDraft } from "./modules/model-gateway/api"
import { NS } from "./i18n"

const RULE_KINDS = [
  RetryRuleKind.HTTP_STATUS,
  RetryRuleKind.ERROR_CODE,
  RetryRuleKind.MESSAGE_CONTAINS,
  RetryRuleKind.MESSAGE_REGEX,
] as const

const RULE_KIND_LABEL_KEY: Record<(typeof RULE_KINDS)[number], string> = {
  [RetryRuleKind.HTTP_STATUS]: "retry.kindStatus",
  [RetryRuleKind.ERROR_CODE]: "retry.kindCode",
  [RetryRuleKind.MESSAGE_CONTAINS]: "retry.kindContains",
  [RetryRuleKind.MESSAGE_REGEX]: "retry.kindRegex",
}

/** 各类别的示例值（字面量，不翻译）。 */
const RULE_PLACEHOLDER: Record<(typeof RULE_KINDS)[number], string> = {
  [RetryRuleKind.HTTP_STATUS]: "400",
  [RetryRuleKind.ERROR_CODE]: "rate_limit_exceeded",
  [RetryRuleKind.MESSAGE_CONTAINS]: "upstream request failed",
  [RetryRuleKind.MESSAGE_REGEX]: "(?i)overloaded",
}

function ruleKindLabelKey(kind: RetryRuleKind): string {
  return RULE_KIND_LABEL_KEY[kind as (typeof RULE_KINDS)[number]] ?? "retry.kindStatus"
}

function errorText(err: unknown): string {
  return err instanceof Error ? err.message : String(err)
}

export function RetryPolicyRows({
  policy,
  onSave,
}: {
  policy: RetryPolicyDraft
  onSave: (next: RetryPolicyDraft) => Promise<void>
}) {
  const _t = useT(NS)

  // 每次保存的是整份策略：改动按顺序一个个发，每一份都叠在上一份之上（不然连着改两项，后一份会带着旧值把前一份盖掉）。
  // 没有在途的保存时，跟着后端回来的值走。
  const policyRef = React.useRef(policy)
  policyRef.current = policy
  const pending = React.useRef(policy)
  const inflight = React.useRef(0)
  const queue = React.useRef<Promise<unknown>>(Promise.resolve())
  React.useEffect(() => {
    if (inflight.current === 0) pending.current = policy
  }, [policy])

  const save = async (patch: Partial<RetryPolicyDraft>): Promise<boolean> => {
    const next = { ...pending.current, ...patch }
    pending.current = next
    inflight.current += 1
    const run = queue.current.then(() => onSave(next)).then(
      () => true,
      (err: unknown) => {
        toast.error(_t("toast.error", { error: errorText(err) }))
        return false
      }
    )
    queue.current = run
    const ok = await run
    inflight.current -= 1
    if (!ok && inflight.current === 0) pending.current = policyRef.current
    return ok
  }

  const exponential = policy.backoffMode !== RetryBackoffMode.FIXED

  return (
    <>
      <SettingsRow>
        <SettingsRowLabel>{_t("retry.maxRetries")}</SettingsRowLabel>
        <div className="flex shrink-0 items-center gap-2">
          <NumberDraftInput
            value={policy.maxRetries}
            integer
            ariaLabel={_t("retry.maxRetries")}
            onCommit={(n) => save({ maxRetries: n })}
          />
          <span className="text-label text-muted-foreground">{_t("retry.timesUnit")}</span>
          {policy.maxRetries === 0 ? (
            <span className="rounded-md bg-muted px-1.5 text-caption leading-5 text-muted-foreground">
              {_t("retry.off")}
            </span>
          ) : null}
        </div>
      </SettingsRow>

      <SettingsRow>
        <SettingsRowLabel>{_t("retry.backoffMode")}</SettingsRowLabel>
        <OptionSelect
          size="sm"
          className="w-40"
          aria-label={_t("retry.backoffMode")}
          value={String(exponential ? RetryBackoffMode.EXPONENTIAL : RetryBackoffMode.FIXED)}
          onValueChange={(v) =>
            void save({
              backoffMode: Number(v) as RetryBackoffMode,
              backoffMultiplier: policy.backoffMultiplier >= 1 ? policy.backoffMultiplier : 2,
            })
          }
          options={[
            { value: String(RetryBackoffMode.EXPONENTIAL), label: _t("retry.backoffExponential") },
            { value: String(RetryBackoffMode.FIXED), label: _t("retry.backoffFixed") },
          ]}
        />
      </SettingsRow>

      <SettingsRow>
        <SettingsRowLabel>{_t("retry.interval")}</SettingsRowLabel>
        <div className="flex shrink-0 items-center gap-2">
          <span className="text-label text-muted-foreground">
            {exponential ? _t("retry.initialInterval") : _t("retry.fixedInterval")}
          </span>
          <NumberDraftInput
            value={policy.initialIntervalMs}
            integer
            ariaLabel={exponential ? _t("retry.initialInterval") : _t("retry.fixedInterval")}
            onCommit={(n) => save({ initialIntervalMs: n })}
          />
          <span className="text-label text-muted-foreground">{_t("retry.msUnit")}</span>
          {exponential ? (
            <>
              <span className="text-label text-muted-foreground">{_t("retry.multiplier")}</span>
              <NumberDraftInput
                value={policy.backoffMultiplier}
                step={0.5}
                className="w-16"
                ariaLabel={_t("retry.multiplier")}
                onCommit={(n) => save({ backoffMultiplier: n })}
              />
            </>
          ) : null}
          <span className="text-label text-muted-foreground">{_t("retry.maxInterval")}</span>
          <NumberDraftInput
            value={policy.maxIntervalMs}
            integer
            ariaLabel={_t("retry.maxInterval")}
            onCommit={(n) => save({ maxIntervalMs: n })}
          />
          <span className="text-label text-muted-foreground">{_t("retry.msUnit")}</span>
        </div>
      </SettingsRow>

      <SettingsRow>
        <SettingsRowLabel>{_t("retry.afterStreamStarted")}</SettingsRowLabel>
        <Switch
          checked={policy.retryAfterStreamStarted}
          aria-label={_t("retry.afterStreamStarted")}
          onCheckedChange={(checked) => void save({ retryAfterStreamStarted: checked })}
        />
      </SettingsRow>

      <RetryRuleList
        step={1}
        label={_t("retry.alwaysRetry")}
        rules={policy.alwaysRetry}
        onSave={(alwaysRetry) => save({ alwaysRetry })}
      />
      <RetryRuleList
        step={2}
        label={_t("retry.neverRetry")}
        rules={policy.neverRetry}
        onSave={(neverRetry) => save({ neverRetry })}
      />
    </>
  )
}

/** 数字框：失焦或回车才保存；保存不了（不是数、被后端拒）回到原值。 */
function NumberDraftInput({
  value,
  integer,
  step,
  className,
  ariaLabel,
  onCommit,
}: {
  value: number
  integer?: boolean
  step?: number
  className?: string
  ariaLabel: string
  onCommit: (next: number) => Promise<boolean>
}) {
  const [draft, setDraft] = React.useState(String(value))
  React.useEffect(() => setDraft(String(value)), [value])
  const commit = async () => {
    const trimmed = draft.trim()
    if (trimmed === String(value)) return
    const n = Number(trimmed)
    if (trimmed === "" || !Number.isFinite(n) || n < 0 || (integer && (!Number.isInteger(n) || n > 0xffff_ffff))) {
      setDraft(String(value))
      return
    }
    if (!(await onCommit(n))) setDraft(String(value))
  }
  return (
    <Input
      type="number"
      min={0}
      step={step ?? 1}
      value={draft}
      onChange={(e) => setDraft(e.target.value)}
      onBlur={() => void commit()}
      onKeyDown={(e) => {
        if (e.key === "Enter") void commit()
      }}
      aria-label={ariaLabel}
      className={cn("h-8 w-24 text-right font-mono text-label tabular-nums", className)}
    />
  )
}

/** 一节规则：一串小块（类别 + 值，可删），末尾「类别 + 值 + 添加」；序号就是判定顺序。 */
function RetryRuleList({
  step,
  label,
  rules,
  onSave,
}: {
  step: number
  label: string
  rules: readonly RetryRuleDraft[]
  onSave: (next: RetryRuleDraft[]) => Promise<boolean>
}) {
  const _t = useT(NS)
  const [kind, setKind] = React.useState<RetryRuleKind>(RetryRuleKind.HTTP_STATUS)
  const [value, setValue] = React.useState("")

  const add = async () => {
    const literal = kind === RetryRuleKind.MESSAGE_CONTAINS || kind === RetryRuleKind.MESSAGE_REGEX
    const next = literal ? value : value.trim()
    if (!next.trim()) return
    if (rules.some((r) => r.kind === kind && r.value === next)) {
      setValue("")
      return
    }
    if (await onSave([...rules, { kind, value: next }])) setValue("")
  }

  return (
    <SettingsRow className="flex-col items-stretch gap-2 py-3">
      <div className="flex min-w-0 items-center gap-2">
        <Hint label={_t("retry.orderHint")}>
          <span className="grid size-4 shrink-0 place-items-center rounded-sm bg-muted font-mono text-micro text-muted-foreground">
            {step}
          </span>
        </Hint>
        <span className="min-w-0 truncate text-body text-foreground">{label}</span>
      </div>
      <div className="flex flex-wrap items-center gap-1.5">
        {rules.map((rule, idx) => (
          <div
            key={`${rule.kind}:${rule.value}:${idx}`}
            className="flex h-7 max-w-full min-w-0 items-center gap-1.5 rounded-lg border border-border bg-background pr-1 pl-2 text-label text-foreground"
          >
            <span className="shrink-0 text-muted-foreground">{_t(ruleKindLabelKey(rule.kind))}</span>
            <Hint label={rule.value}>
              <span className="min-w-0 truncate font-mono">{rule.value}</span>
            </Hint>
            <Hint label={_t("retry.removeRule")}>
              <button
                type="button"
                aria-label={`${_t("retry.removeRule")} ${rule.value}`}
                onClick={() => void onSave(rules.filter((_, j) => j !== idx))}
                className="grid size-4 shrink-0 place-items-center rounded-sm text-muted-foreground transition-colors hover:bg-destructive/10 hover:text-destructive"
              >
                <XIcon className="size-3" />
              </button>
            </Hint>
          </div>
        ))}
        <div className="flex items-center gap-1">
          <OptionSelect
            size="sm"
            className="w-36"
            aria-label={_t("retry.ruleKindLabel")}
            value={String(kind)}
            onValueChange={(v) => setKind(Number(v) as RetryRuleKind)}
            options={RULE_KINDS.map((k) => ({ value: String(k), label: _t(RULE_KIND_LABEL_KEY[k]) }))}
          />
          <Input
            value={value}
            onChange={(e) => setValue(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault()
                void add()
              }
            }}
            placeholder={RULE_PLACEHOLDER[kind as (typeof RULE_KINDS)[number]]}
            aria-label={_t("retry.ruleValueLabel")}
            className="h-7 w-48 font-mono text-label"
          />
          <Button type="button" variant="outline" size="xs" disabled={!value.trim()} onClick={() => void add()}>
            <PlusIcon />
            {_t("retry.addRule")}
          </Button>
        </div>
      </div>
    </SettingsRow>
  )
}
