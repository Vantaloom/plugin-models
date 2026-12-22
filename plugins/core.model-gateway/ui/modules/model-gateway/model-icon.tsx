import * as React from "react"
import { cn } from "@vantaloom/ui/lib/utils"

import { MODEL_ICONS, VENDOR_ICONS } from "../../model-icons.gen"

/** 一个模型图标。带 `.Color` 的优先画彩色版。 */
export type ModelIconComponent = React.ComponentType<{
  size?: number | string
  className?: string
  style?: React.CSSProperties
}> & {
  Color?: React.ComponentType<{
    size?: number | string
    className?: string
    style?: React.CSSProperties
  }>
}

function stripChannelAndProviderPrefix(raw: string): string[] {
  let clean = raw.trim()
  if (!clean) return []
  const idx = clean.indexOf("::")
  if (idx >= 0) {
    clean = clean.slice(idx + 2).trim()
  }
  if (clean.toLowerCase().startsWith("models/")) {
    clean = clean.slice("models/".length).trim()
  }
  const candidates = [clean]
  const slashIdx = clean.lastIndexOf("/")
  if (slashIdx > 0 && slashIdx + 1 < clean.length) {
    candidates.push(clean.slice(slashIdx + 1).trim())
    candidates.push(clean.slice(0, slashIdx).trim())
  }
  return candidates.filter(Boolean)
}

/**
 * `defaultModelIcon`：名为 `default` 的模型画什么——由调用方按会话的智能体给（智能体经自己的插件登记），
 * 这里不认识任何具体智能体。
 */
function resolveDirectAliasIcon(
  candidates: readonly string[],
  vendor?: string,
  defaultModelIcon?: ModelIconComponent
): ModelIconComponent | null {
  const first = (candidates[0] ?? "").toLowerCase()

  if (first === "opus" || first === "sonnet" || first === "haiku" || first === "fable") {
    return VENDOR_ICONS.Claude
  }
  if (first.startsWith("codex")) {
    return VENDOR_ICONS.Codex
  }
  if (first === "default" && defaultModelIcon) {
    return defaultModelIcon
  }

  for (const cand of candidates) {
    const lower = cand.toLowerCase()
    const hit = MODEL_ICONS.find(({ pattern }) => pattern.test(lower))
    if (hit) return hit.Icon
  }

  const v = (vendor ?? "").trim().toLowerCase()
  if (v) {
    if (v.includes("anthropic") || v.includes("claude")) return VENDOR_ICONS.Claude
    if (v.includes("codex")) return VENDOR_ICONS.Codex
    if (v.includes("openai") || v.includes("gpt")) return VENDOR_ICONS.OpenAI
    if (v.includes("deepseek")) return VENDOR_ICONS.DeepSeek
    if (v.includes("google") || v.includes("gemini")) return VENDOR_ICONS.Gemini
    if (v.includes("qwen") || v.includes("alibaba") || v.includes("tongyi")) {
      return VENDOR_ICONS.Qwen
    }
    if (v.includes("kimi") || v.includes("moonshot")) return VENDOR_ICONS.Kimi
    if (v.includes("zhipu") || v.includes("glm") || v.includes("zai")) {
      return VENDOR_ICONS.Zhipu
    }
    if (v.includes("minimax")) return VENDOR_ICONS.Minimax
    if (v.includes("xai") || v.includes("grok")) return VENDOR_ICONS.Grok
    if (v.includes("mistral")) return VENDOR_ICONS.Mistral
    if (v.includes("meta") || v.includes("llama")) return VENDOR_ICONS.Meta
    if (v.includes("doubao") || v.includes("bytedance") || v.includes("volc")) {
      return VENDOR_ICONS.Doubao
    }
    if (v.includes("ollama")) return VENDOR_ICONS.Ollama
  }

  return null
}

export function isModelIconRecognized(
  modelId: string | undefined,
  options?: { vendor?: string; defaultModelIcon?: ModelIconComponent }
): boolean {
  if (!modelId) return false
  const candidates = stripChannelAndProviderPrefix(modelId)
  if (candidates.length === 0) return false
  return resolveDirectAliasIcon(candidates, options?.vendor, options?.defaultModelIcon) !== null
}

/**
 * Renders a crisp `@lobehub/icons` colored/brand glyph for recognized LLM models,
 * and returns `null` when unrecognized so arbitrary custom IDs stay clean without placeholder clutter.
 */
export const RecognizedModelIcon = React.memo(function RecognizedModelIcon({
  modelId,
  vendor,
  defaultModelIcon,
  className,
}: {
  modelId: string | undefined
  vendor?: string
  /** 名为 `default` 的模型用的图标（会话的智能体给的；没有就不画）。 */
  defaultModelIcon?: ModelIconComponent
  className?: string
}) {
  const IconComp = React.useMemo(() => {
    if (!modelId) return null
    const candidates = stripChannelAndProviderPrefix(modelId)
    if (candidates.length === 0) return null
    return resolveDirectAliasIcon(candidates, vendor, defaultModelIcon)
  }, [defaultModelIcon, modelId, vendor])

  if (!IconComp) return null
  const Target = IconComp.Color ?? IconComp
  return (
    <span
      aria-hidden="true"
      className={cn(
        "inline-flex size-4 shrink-0 items-center justify-center [&>svg]:size-full",
        className
      )}
    >
      <Target size="1em" />
    </span>
  )
})
