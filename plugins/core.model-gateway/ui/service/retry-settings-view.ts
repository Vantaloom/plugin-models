// 自动重试设置（L79）在线上的形状（proto）与界面用的形状（RetryPolicyDraft）之间互转。

import { create } from "@bufbuild/protobuf"
import {
  type ModelChannel,
  type RetryPolicy,
  RetryPolicySchema,
  RetryRuleSchema,
  type RetrySettings,
} from "@vantaloom/contracts"

import type { GatewayRetrySettings, RetryPolicyDraft, RetryPolicyOverrideView } from "../modules/model-gateway/api"

export function retryPolicyToDraft(p: RetryPolicy | undefined): RetryPolicyDraft | undefined {
  if (!p) return undefined
  return {
    maxRetries: p.maxRetries,
    backoffMode: p.backoffMode,
    initialIntervalMs: p.initialIntervalMs,
    backoffMultiplier: p.backoffMultiplier,
    maxIntervalMs: p.maxIntervalMs,
    alwaysRetry: p.alwaysRetry.map((r) => ({ kind: r.kind, value: r.value })),
    neverRetry: p.neverRetry.map((r) => ({ kind: r.kind, value: r.value })),
    retryAfterStreamStarted: p.retryAfterStreamStarted,
  }
}

export function retrySettingsToView(s: RetrySettings | undefined): GatewayRetrySettings | undefined {
  const global = retryPolicyToDraft(s?.global)
  if (!s || !global) return undefined
  const overrides: RetryPolicyOverrideView[] = []
  for (const o of s.overrides) {
    const policy = retryPolicyToDraft(o.policy)
    if (policy) overrides.push({ channelId: o.channelId, modelId: o.modelId, policy })
  }
  return { version: s.version, global, overrides }
}

export function retryPolicyFromDraft(d: RetryPolicyDraft): RetryPolicy {
  return create(RetryPolicySchema, {
    maxRetries: d.maxRetries,
    backoffMode: d.backoffMode,
    initialIntervalMs: d.initialIntervalMs,
    backoffMultiplier: d.backoffMultiplier,
    maxIntervalMs: d.maxIntervalMs,
    alwaysRetry: d.alwaysRetry.map((r) => create(RetryRuleSchema, { kind: r.kind, value: r.value })),
    neverRetry: d.neverRetry.map((r) => create(RetryRuleSchema, { kind: r.kind, value: r.value })),
    retryAfterStreamStarted: d.retryAfterStreamStarted,
  })
}

/**
 * 后端在模型移出可用模型时一起删掉它的重试覆盖；本地照做，免得重新加回来时显示一份已经不存在的覆盖。
 * 没有要删的就原样返回同一个对象。
 */
export function withoutOverridesOfRemovedModels(
  settings: GatewayRetrySettings,
  channel: Pick<ModelChannel, "channelId" | "usableModels">
): GatewayRetrySettings {
  const live = new Set(channel.usableModels.map((m) => m.modelId))
  const kept = settings.overrides.filter((o) => o.channelId !== channel.channelId || live.has(o.modelId))
  return kept.length === settings.overrides.length ? settings : { ...settings, overrides: kept }
}
