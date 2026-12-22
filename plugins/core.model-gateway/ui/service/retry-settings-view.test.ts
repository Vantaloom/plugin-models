import assert from "node:assert/strict"
import { describe, it } from "node:test"

import { create } from "@bufbuild/protobuf"
import {
  type ModelChannel,
  RetryBackoffMode,
  RetryPolicySchema,
  RetryRuleKind,
  RetryRuleSchema,
  RetrySettingsSchema,
} from "@vantaloom/contracts"

import {
  retryPolicyFromDraft,
  retrySettingsToView,
  withoutOverridesOfRemovedModels,
} from "./retry-settings-view"

const policy = (maxRetries: number) =>
  create(RetryPolicySchema, {
    maxRetries,
    backoffMode: RetryBackoffMode.EXPONENTIAL,
    initialIntervalMs: 1000,
    backoffMultiplier: 2,
    maxIntervalMs: 30000,
    neverRetry: [create(RetryRuleSchema, { kind: RetryRuleKind.MESSAGE_REGEX, value: "^Internal" })],
    alwaysRetry: [create(RetryRuleSchema, { kind: RetryRuleKind.HTTP_STATUS, value: "529" })],
    retryAfterStreamStarted: true,
  })

// L79：设置页拿到的全局策略与覆盖，原样回到保存的请求里。
describe("retry settings view", () => {
  const wire = create(RetrySettingsSchema, {
    version: 7n,
    global: policy(2),
    overrides: [{ channelId: "ch_a", modelId: "m1", policy: policy(5) }],
  })

  it("turns the wire settings into the page's shape and back", () => {
    const view = retrySettingsToView(wire)
    assert.ok(view)
    assert.equal(view.version, 7n)
    assert.equal(view.global.maxRetries, 2)
    assert.deepEqual(view.global.neverRetry, [{ kind: RetryRuleKind.MESSAGE_REGEX, value: "^Internal" }])
    assert.equal(view.overrides[0]?.policy.maxRetries, 5)
    const back = retryPolicyFromDraft(view.global)
    assert.equal(back.maxRetries, 2)
    assert.equal(back.retryAfterStreamStarted, true)
    assert.equal(back.alwaysRetry[0]?.value, "529")
  })

  it("is undefined until the gateway sent settings", () => {
    assert.equal(retrySettingsToView(undefined), undefined)
  })

  it("drops the override of a model taken out of its channel", () => {
    const view = retrySettingsToView(wire)
    assert.ok(view)
    const kept = { channelId: "ch_a", usableModels: [{ modelId: "m1" }] } as unknown as ModelChannel
    assert.equal(withoutOverridesOfRemovedModels(view, kept), view)
    const removed = { channelId: "ch_a", usableModels: [{ modelId: "m2" }] } as unknown as ModelChannel
    assert.equal(withoutOverridesOfRemovedModels(view, removed).overrides.length, 0)
    const other = { channelId: "ch_b", usableModels: [] } as unknown as ModelChannel
    assert.equal(withoutOverridesOfRemovedModels(view, other), view)
  })
})
