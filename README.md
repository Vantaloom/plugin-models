# Models

Model channels and the gateway agents reach them through. One package, three plugins.

| Directory | |
| --- | --- |
| `gateway/` | `core.model-gateway`: channels, routing, retries, the model catalog. |
| `openai/` | `builtin.llm-openai`: the Chat Completions and Responses protocols. |
| `anthropic/` | `builtin.llm-anthropic`: the Messages protocol. |
| `main.go` | Puts the three into one program, each still runs in a process of its own. |
| `plugins/<plugin id>/` | Manifest and interface of each plugin. |
| `plugins/core.model-gateway/ui/modules/` | What other plugins may import. Exports are only ever added. |
| `scripts/model-icons.mjs` | Writes `model-icons.gen.ts` from the icon library. Run `npm run icons` after updating it. |

- Local development expects the main repository checked out at `../../Vantaloom-ui`: the Go SDK, the generated protocol code and the interface SDK come from there.
- `npm ci` once, for the icons the interface bundles.
- Built and released across 6 platforms (`linux/darwin/windows × amd64/arm64`) by the shared release workflow (`release-plugin.yml` on the `plugin-sdk` branch of `Vantaloom/Vantaloom-plugins`).
- A protocol of your own is a plugin that provides `llm.dialect.<name>`: the gateway finds it by itself.
