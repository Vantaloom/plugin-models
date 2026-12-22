// 能聊天的渠道（L75）：判据引擎方言（llm-systemone 声明 is_decision_engine 的 typesafe-systemone，即 JEV）的渠道不是聊天模型，
// 输入框模型菜单、「配置可用模型」、审批模型下拉都不列；JEV 页按方言自己列。纯函数，node 单测直接加载。

import type { DialectDescriptor, ModelChannel } from "@vantaloom/contracts"

export function decisionEngineDialectIds(dialects: readonly DialectDescriptor[]): ReadonlySet<string> {
  return new Set(dialects.filter((d) => d.isDecisionEngine).map((d) => d.dialectId))
}

export function chatChannelsOf(
  channels: readonly ModelChannel[],
  dialects: readonly DialectDescriptor[]
): readonly ModelChannel[] {
  const engines = decisionEngineDialectIds(dialects)
  if (engines.size === 0) return channels
  return Object.freeze(channels.filter((ch) => !engines.has(ch.dialectId)))
}
