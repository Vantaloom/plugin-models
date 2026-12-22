// 从图标库的映射表生成 model-icons.gen.ts：哪种模型名画哪个图标。
// 只引每个图标的图形文件（有彩色的用彩色），从包的入口引会把整套 @lobehub/ui 带进来，多 10 MB。

import fs from "node:fs"
import path from "node:path"

const root = path.join(import.meta.dirname, "..")
const library = path.join(root, "node_modules", "@lobehub", "icons", "es")
const out = path.join(root, "plugins", "core.model-gateway", "ui", "model-icons.gen.ts")

const source = fs.readFileSync(path.join(library, "features", "modelConfig.mjs"), "utf8")
const vendorOf = new Map([...source.matchAll(/^import (\S+) from "\.\.\/([^/]+)\/index\.mjs";$/gm)].map(([, name, vendor]) => [name, vendor]))
const table = source.slice(source.indexOf("const modelMappings = [") + "const modelMappings = ".length, source.indexOf("//#endregion"))
const mappings = new Function(...[...vendorOf.keys()].map((name) => name.replace("$", "_")), `return ${table.replace(/;\s*$/, "").replace(/Icons\$(\d+)/g, "Icons_$1")}`)(...vendorOf.values())

// 按厂商名找图标时用到的（model-icon.tsx）。
const VENDORS = ["Claude", "Codex", "DeepSeek", "Doubao", "Gemini", "Grok", "Kimi", "Meta", "Minimax", "Mistral", "Ollama", "OpenAI", "Qwen", "Zhipu"]
const used = [...new Set([...mappings.map(({ Icon }) => Icon), ...VENDORS])].sort()
const shape = (vendor) => ["Color", "Mono"].find((name) => fs.existsSync(path.join(library, vendor, "components", `${name}.mjs`)))
const missing = used.filter((vendor) => !shape(vendor))
if (missing.length > 0) throw new Error(`图标库里没有图形：${missing.join("、")}`)

fs.writeFileSync(
  out,
  `// 由 scripts/model-icons.mjs 生成，不要手改。

${used.map((vendor) => `import ${vendor} from "@lobehub/icons/es/${vendor}/components/${shape(vendor)}"`).join("\n")}

export const VENDOR_ICONS = { ${VENDORS.join(", ")} }

/** 按顺序，第一条对得上的。 */
export const MODEL_ICONS = [
${mappings.map(({ Icon, keywords }) => `  { pattern: ${new RegExp(keywords.join("|"), "i")}, Icon: ${Icon} },`).join("\n")}
]
`
)
console.log(`${mappings.length} 条，${used.length} 个图标`)
