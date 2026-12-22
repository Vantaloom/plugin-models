import assert from "node:assert/strict"
import { describe, it } from "node:test"

import type { DialectDescriptor, ModelChannel } from "@vantaloom/contracts"

import { chatChannelsOf } from "./chat-channels"

const channel = (channelId: string, dialectId: string) => ({ channelId, dialectId }) as unknown as ModelChannel
const dialect = (dialectId: string, isDecisionEngine = false) => ({ dialectId, isDecisionEngine }) as unknown as DialectDescriptor

// L75：JEV（判据引擎方言 typesafe-systemone）的渠道不是聊天模型，聊天模型的选择里不出现。
describe("chatChannelsOf", () => {
  const channels = [channel("ch_chat", "openai-v1"), channel("ch_jev", "typesafe-systemone"), channel("ch_claude", "anthropic-v1")]
  it("leaves out channels of decision-engine dialects", () => {
    const got = chatChannelsOf(channels, [dialect("openai-v1"), dialect("anthropic-v1"), dialect("typesafe-systemone", true)])
    assert.deepEqual(got.map((c) => c.channelId), ["ch_chat", "ch_claude"])
  })
  it("keeps every channel when no dialect is a decision engine", () => {
    assert.equal(chatChannelsOf(channels, [dialect("openai-v1")]).length, 3)
  })
})
