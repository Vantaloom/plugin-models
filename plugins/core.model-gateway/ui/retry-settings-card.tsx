// 设置 → 模型渠道最下面的「自动重试」卡（L79）：全局策略。各渠道各模型的覆盖在模型下钻里。

import * as React from "react"

import { SettingsCard } from "@vantaloom/ui/components/settings-card"

import { useT } from "@vantaloom/plugin-sdk/shared/i18n"

import { useModelGateway, useModelGatewayValue } from "./modules/model-gateway/api"
import { NS } from "./i18n"
import { RetryPolicyRows } from "./retry-policy-rows"

const selectRetry = (s: ReturnType<typeof useModelGateway>) => s.retrySettings()

export function RetrySettingsCard() {
  const _t = useT(NS)
  const svc = useModelGateway()
  const settings = useModelGatewayValue(selectRetry)
  if (!settings) return null
  return (
    <SettingsCard title={_t("retry.title")}>
      <RetryPolicyRows policy={settings.global} onSave={(p) => svc.updateGlobalRetryPolicy(p)} />
    </SettingsCard>
  )
}
