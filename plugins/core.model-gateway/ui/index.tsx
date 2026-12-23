// 模型渠道与多协议路由网关（core.model-gateway）：
//   · 提供 `modelGateway` 服务与全量渠道/模型/目录状态；
//   · 在「定制与扩展 → 模型渠道」与「设置 → 模型渠道」中提供即时自动保存的模型渠道管理、防呆 URL 规范化、
//     双栏拖拽可用模型整理、NarraFork 模型目录同步及单模型钻取详情。

import { WaypointsIcon } from "lucide-react"
import type { Context } from "@vantaloom/workbench-kernel"

import {
  SETTINGS_DIALOG_IDS,
  SETTINGS_PAGE_GROUPS,
  settingsPagesList,
  type SettingsPageEntry,
} from "@vantaloom/plugin-sdk/plugins/settings/extension-points"
import { registerMessages, t } from "@vantaloom/plugin-sdk/shared/i18n"

import { MODEL_GATEWAY_SERVICE } from "./modules/model-gateway/api"
import { MESSAGES, NS, PROTOCOL_NAMES } from "./i18n"
import { LiveModelGatewayService } from "./service/model-gateway-service"
import { ModelChannelsSettingsPage } from "./settings-page"

export const inject = ["backend", "ui"]
export const provides = [MODEL_GATEWAY_SERVICE]

export function apply(ctx: Context): void {
  ctx.effect(() => registerMessages(NS, MESSAGES, "core.model-gateway"))
  for (const [id, messages] of Object.entries(PROTOCOL_NAMES)) ctx.effect(() => registerMessages(`names:${id}`, messages, id))
  new LiveModelGatewayService(ctx)

  const pageSpec: SettingsPageEntry = {
    id: "model-gateway",
    group: "extensions",
    order: 12,
    label: () => t(NS, "plugin.name"),
    icon: WaypointsIcon,
    description: () => t(NS, "settings.description"),
    mode: "scroll",
    render: () => <ModelChannelsSettingsPage />,
  }
  ctx.ui.contribute<SettingsPageEntry>(settingsPagesList(SETTINGS_DIALOG_IDS.extensions), pageSpec)
  ctx.ui.contribute<SettingsPageEntry>(settingsPagesList(SETTINGS_DIALOG_IDS.settings), {
    ...pageSpec,
    group: SETTINGS_PAGE_GROUPS.agent,
    requiresPin: true,
    pinnedByDefault: true,
  })
}
