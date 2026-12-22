import { create } from "@bufbuild/protobuf"
import {
  type CatalogModelMetadata,
  ChannelModelRefSchema,
  ChannelPulledModelSchema,
  ChannelUsableModelSchema,
  CommandMetaSchema,
  type CredentialSummary,
  DeleteModelChannelRequestSchema,
  type DialectDescriptor,
  GetModelChannelApiKeyRequestSchema,
  ListCredentialsRequestSchema,
  ListDialectsRequestSchema,
  ListModelChannelsRequestSchema,
  ListRoutesRequestSchema,
  MatchCatalogModelRequestSchema,
  type ModelCatalogStatus,
  type ModelChannel,
  ModelChannelSchema,
  ModelGatewayService as ModelGatewayRpcService,
  type ModelRoute,
  NodeTargetSchema,
  PullChannelModelsRequestSchema,
  QosTier,
  QueryUsageRequestSchema,
  RetryPolicyOverrideSchema,
  SyncModelCatalogRequestSchema,
  TestChannelModelRequestSchema,
  type TestChannelModelResponse,
  UpdateModelCatalogSettingsRequestSchema,
  UpdateRetrySettingsRequestSchema,
  UpsertModelChannelRequestSchema,
  type UsageBucket,
} from "@vantaloom/contracts"
import type { BackendService, Context } from "@vantaloom/workbench-kernel"

import { t } from "@vantaloom/plugin-sdk/shared/i18n"

import type {
  FlatGatewayUsableModel,
  GatewayRetrySettings,
  RetryPolicyDraft,
  TestChannelModelInput,
  UpsertChannelPatch,
} from "../modules/model-gateway/api"
import { NS } from "../i18n"
import { retryPolicyFromDraft, retrySettingsToView } from "./retry-settings-view"

const LEGACY_DIALECT_IDS = new Set(["openai-chat", "anthropic-messages"])

export function filterSupportedDialects(
  dialects: readonly DialectDescriptor[]
): readonly DialectDescriptor[] {
  return Object.freeze(dialects.filter((d) => !LEGACY_DIALECT_IDS.has(d.dialectId)))
}

export function buildFlatUsableModels(
  channels: readonly ModelChannel[]
): readonly FlatGatewayUsableModel[] {
  const out: FlatGatewayUsableModel[] = []
  for (const ch of channels) {
    if (!ch.enabled || !ch.rawBaseUrl.trim()) continue
    for (const um of ch.usableModels) {
      if (!um.modelId.trim()) continue
      out.push({
        qualifiedId: `${ch.channelId}::${um.modelId}`,
        channelId: ch.channelId,
        channelName: ch.name || ch.channelId,
        modelId: um.modelId,
        displayName: um.displayName || um.modelId,
        vendor: um.vendor || "",
        contextWindow: um.contextWindow,
        maxOutputTokens: um.maxOutputTokens,
        reasoningMode: um.reasoningMode || "disabled",
        reasoningEffortLevels: [...um.reasoningEffortLevels],
        defaultReasoningEffort: um.defaultReasoningEffort || "",
        supportsVision: um.supportsVision,
        supportsTools: um.supportsTools,
        composerVisible: um.composerVisible ?? true,
        useWebsocketTransport: um.useWebsocketTransport ?? false,
        enableNativeWebSearch: um.enableNativeWebSearch ?? false,
        enableNativeImageGen: um.enableNativeImageGen ?? false,
        disableStreaming: um.disableStreaming ?? false,
      })
    }
  }
  return Object.freeze(out)
}

export interface GatewayFullSnapshot {
  dialects: readonly DialectDescriptor[]
  channels: readonly ModelChannel[]
  catalogStatus: ModelCatalogStatus | undefined
  retrySettings: GatewayRetrySettings | undefined
  routes: readonly ModelRoute[]
  credentials: readonly CredentialSummary[]
  totals: UsageBucket | undefined
}

export class ChannelCatalogClient {
  private readonly getBackend: () => BackendService | undefined
  private readonly targetNodeId: string

  constructor(ctxOrBackend: Context | (() => BackendService | undefined), targetNodeId = "local") {
    this.getBackend =
      typeof ctxOrBackend === "function" ? ctxOrBackend : () => ctxOrBackend.backend
    this.targetNodeId = targetNodeId.trim() || "local"
  }

  isConnectV1(): boolean {
    const snap = this.getBackend()?.getConnectionSnapshot()
    return Boolean(snap?.connected && snap.wireMode === "connect-v1")
  }

  requireConnectV1(): void {
    if (!this.isConnectV1()) {
      throw new Error(t(NS, "error.disconnected"))
    }
  }

  private rpc() {
    const backend = this.getBackend()
    if (!backend) {
      throw new Error(t(NS, "error.disconnected"))
    }
    return backend.forNode(this.targetNodeId).transport.client(ModelGatewayRpcService)
  }

  private makeMeta() {
    return create(CommandMetaSchema, {
      commandId: `mg-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`,
      targetNodeId: this.targetNodeId,
      qos: QosTier.P0_INTERACTIVE,
    })
  }

  private localTarget() {
    return create(NodeTargetSchema, { nodeId: this.targetNodeId })
  }

  async fetchDialects(): Promise<readonly DialectDescriptor[]> {
    this.requireConnectV1()
    const res = await this.rpc().listDialects(
      create(ListDialectsRequestSchema, { target: this.localTarget() })
    )
    return filterSupportedDialects(res.dialects)
  }

  async fetchRoutes(): Promise<readonly ModelRoute[]> {
    this.requireConnectV1()
    const res = await this.rpc().listRoutes(
      create(ListRoutesRequestSchema, { target: this.localTarget() })
    )
    return Object.freeze([...res.routes])
  }

  async fetchFullSnapshot(): Promise<GatewayFullSnapshot> {
    this.requireConnectV1()
    const target = this.localTarget()
    const [chRes, rRes, cRes, uRes] = await Promise.all([
      this.rpc().listModelChannels(create(ListModelChannelsRequestSchema, { target })),
      this.rpc().listRoutes(create(ListRoutesRequestSchema, { target })),
      this.rpc().listCredentials(create(ListCredentialsRequestSchema, { target })),
      this.rpc().queryUsage(create(QueryUsageRequestSchema, { target })),
    ])
    return {
      dialects: filterSupportedDialects(chRes.dialects),
      channels: Object.freeze([...chRes.channels]),
      catalogStatus: chRes.catalogStatus,
      retrySettings: retrySettingsToView(chRes.retrySettings),
      routes: Object.freeze([...rRes.routes]),
      credentials: Object.freeze([...cRes.credentials]),
      totals: uRes.totals,
    }
  }

  async upsertChannel(
    patch: UpsertChannelPatch,
    existing?: ModelChannel
  ): Promise<ModelChannel | undefined> {
    this.requireConnectV1()
    const pulledProto = (patch.pulledModels ?? existing?.pulledModels ?? []).map((pm) =>
      create(ChannelPulledModelSchema, {
        modelId: pm.modelId,
        displayName: pm.displayName,
        ownedBy: pm.ownedBy,
      })
    )
    const usableProto = patch.usableModels.map((um) =>
      create(ChannelUsableModelSchema, {
        modelId: um.modelId,
        displayName: um.displayName ?? "",
        dialectOverride: um.dialectOverride ?? "",
        contextWindow: um.contextWindow ?? 0,
        maxOutputTokens: um.maxOutputTokens ?? 0,
        reasoningMode: um.reasoningMode ?? "",
        reasoningEffortLevels: um.reasoningEffortLevels ? [...um.reasoningEffortLevels] : [],
        defaultReasoningEffort: um.defaultReasoningEffort ?? "",
        defaultThinkingBudget: um.defaultThinkingBudget ?? 0,
        supportsVision: um.supportsVision ?? false,
        supportsTools: um.supportsTools ?? true,
        supportsAudio: um.supportsAudio ?? false,
        supportsPdf: um.supportsPdf ?? false,
        supportsPromptCache: um.supportsPromptCache ?? false,
        vendor: um.vendor ?? "",
        hasCustomOverrides: um.hasCustomOverrides ?? false,
        extraHeadersJson: um.extraHeadersJson ?? "",
        extraBodyJson: um.extraBodyJson ?? "",
        useWebsocketTransport: um.useWebsocketTransport ?? false,
        enableNativeWebSearch: um.enableNativeWebSearch ?? false,
        enableNativeImageGen: um.enableNativeImageGen ?? false,
        jevLongContext: um.jevLongContext ?? false,
        jevAllowImages: um.jevAllowImages ?? false,
        jevPreferMultipart: um.jevPreferMultipart ?? false,
        jevCompressZstd: um.jevCompressZstd ?? false,
        composerVisible: um.composerVisible ?? true,
        disableStreaming: um.disableStreaming ?? false,
      })
    )
    const res = await this.rpc().upsertModelChannel(
      create(UpsertModelChannelRequestSchema, {
        meta: this.makeMeta(),
        channel: create(ModelChannelSchema, {
          channelId: patch.channelId ?? "",
          name: patch.name,
          dialectId: patch.dialectId,
          rawBaseUrl: patch.rawBaseUrl,
          proxyId: patch.proxyId ?? "",
          enabled: patch.enabled,
          pulledModels: pulledProto,
          usableModels: usableProto,
          sortOrder: patch.sortOrder ?? existing?.sortOrder ?? 0,
        }),
        apiKeyPlaintext: patch.apiKeyPlaintext ?? "",
        clearApiKey: patch.clearApiKey ?? false,
      })
    )
    return res.channel
  }

  async deleteChannel(channelId: string): Promise<void> {
    this.requireConnectV1()
    await this.rpc().deleteModelChannel(
      create(DeleteModelChannelRequestSchema, {
        meta: this.makeMeta(),
        channelId,
      })
    )
  }

  async pullChannelModels(
    channelId: string
  ): Promise<{ ok: boolean; errorMessage?: string; channel?: ModelChannel }> {
    this.requireConnectV1()
    const res = await this.rpc().pullChannelModels(
      create(PullChannelModelsRequestSchema, {
        meta: this.makeMeta(),
        channelId,
      })
    )
    return {
      ok: res.ok,
      errorMessage: res.errorMessage || undefined,
      channel: res.channel,
    }
  }

  async updateCatalogSettings(
    autoSyncEnabled: boolean,
    syncProxyId: string
  ): Promise<ModelCatalogStatus | undefined> {
    this.requireConnectV1()
    const res = await this.rpc().updateModelCatalogSettings(
      create(UpdateModelCatalogSettingsRequestSchema, {
        meta: this.makeMeta(),
        autoSyncEnabled,
        syncProxyId,
      })
    )
    return res.catalogStatus
  }

  /** 自动重试（L79）：保存全局策略。 */
  async updateGlobalRetryPolicy(policy: RetryPolicyDraft): Promise<GatewayRetrySettings | undefined> {
    this.requireConnectV1()
    const res = await this.rpc().updateRetrySettings(
      create(UpdateRetrySettingsRequestSchema, {
        meta: this.makeMeta(),
        change: { case: "global", value: retryPolicyFromDraft(policy) },
      })
    )
    return retrySettingsToView(res.settings)
  }

  /** 自动重试（L79）：设某个渠道×模型的覆盖；policy 为 null = 删掉覆盖。 */
  async setRetryOverride(
    channelId: string,
    modelId: string,
    policy: RetryPolicyDraft | null
  ): Promise<GatewayRetrySettings | undefined> {
    this.requireConnectV1()
    const res = await this.rpc().updateRetrySettings(
      create(UpdateRetrySettingsRequestSchema, {
        meta: this.makeMeta(),
        change: policy
          ? {
              case: "setOverride",
              value: create(RetryPolicyOverrideSchema, {
                channelId,
                modelId,
                policy: retryPolicyFromDraft(policy),
              }),
            }
          : { case: "clearOverride", value: create(ChannelModelRefSchema, { channelId, modelId }) },
      })
    )
    return retrySettingsToView(res.settings)
  }

  async syncCatalogNow(proxyIdOverride?: string): Promise<{
    updated: boolean
    errorMessage?: string
    catalogStatus?: ModelCatalogStatus
  }> {
    this.requireConnectV1()
    const res = await this.rpc().syncModelCatalog(
      create(SyncModelCatalogRequestSchema, {
        meta: this.makeMeta(),
        proxyIdOverride: proxyIdOverride ?? "",
      })
    )
    return {
      updated: res.updated,
      errorMessage: res.errorMessage || undefined,
      catalogStatus: res.catalogStatus,
    }
  }

  async matchCatalogModel(modelId: string): Promise<CatalogModelMetadata | undefined> {
    this.requireConnectV1()
    const res = await this.rpc().matchCatalogModel(
      create(MatchCatalogModelRequestSchema, {
        target: this.localTarget(),
        modelId,
      })
    )
    return res.metadata
  }

  async getChannelApiKey(channelId: string): Promise<string> {
    this.requireConnectV1()
    if (!channelId.trim()) return ""
    const res = await this.rpc().getModelChannelApiKey(
      create(GetModelChannelApiKeyRequestSchema, {
        target: this.localTarget(),
        channelId: channelId.trim(),
      })
    )
    return res.apiKeyPlaintext || ""
  }

  async testChannelModel(input: TestChannelModelInput): Promise<TestChannelModelResponse> {
    this.requireConnectV1()
    return await this.rpc().testChannelModel(
      create(TestChannelModelRequestSchema, {
        meta: this.makeMeta(),
        channelId: input.channelId,
        modelId: input.modelId,
        prompt: input.prompt,
        stream: input.stream,
        dialectOverride: input.dialectOverride ?? "",
        rawBaseUrlOverride: input.rawBaseUrlOverride ?? "",
        apiKeyOverride: input.apiKeyOverride ?? "",
        proxyIdOverride: input.proxyIdOverride ?? "",
      })
    )
  }
}
