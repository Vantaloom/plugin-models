import * as React from "react"
import { useManagedPlugins, useWorkbench } from "@vantaloom/workbench-kernel"
import type {
  CatalogModelMetadata,
  ChannelUsableModel,
  CredentialSummary,
  DialectDescriptor,
  ModelCatalogStatus,
  ModelChannel,
  ModelRoute,
  RetryBackoffMode,
  RetryRuleKind,
  TestChannelModelResponse,
  UsageBucket,
} from "@vantaloom/contracts"

export const MODEL_GATEWAY_SERVICE = "modelGateway"

/** 自动重试的一条规则（L79）：状态码 / 错误类型·码 / 信息包含 / 信息正则。 */
export interface RetryRuleDraft {
  kind: RetryRuleKind
  value: string
}

/** 一份自动重试策略（全局或某个渠道×模型的覆盖），整份保存。 */
export interface RetryPolicyDraft {
  maxRetries: number
  backoffMode: RetryBackoffMode
  initialIntervalMs: number
  backoffMultiplier: number
  maxIntervalMs: number
  alwaysRetry: readonly RetryRuleDraft[]
  neverRetry: readonly RetryRuleDraft[]
  retryAfterStreamStarted: boolean
}

export interface RetryPolicyOverrideView {
  channelId: string
  modelId: string
  policy: RetryPolicyDraft
}

/** 网关的自动重试设置：全局 + 按渠道×模型的覆盖，version 每改一次 +1。 */
export interface GatewayRetrySettings {
  version: bigint
  global: RetryPolicyDraft
  overrides: readonly RetryPolicyOverrideView[]
}

export interface FlatGatewayUsableModel {
  /** 唯一限定键 `<channelId>::<modelId>`，消除多渠道同名模型冲突。 */
  qualifiedId: string
  channelId: string
  channelName: string
  modelId: string
  displayName: string
  vendor: string
  contextWindow: number
  maxOutputTokens: number
  reasoningMode: string
  reasoningEffortLevels: readonly string[]
  defaultReasoningEffort: string
  supportsVision: boolean
  supportsTools: boolean
  composerVisible: boolean
  useWebsocketTransport: boolean
  enableNativeWebSearch: boolean
  enableNativeImageGen: boolean
  disableStreaming: boolean
}

export interface TestChannelModelInput {
  channelId: string
  modelId: string
  prompt: string
  stream: boolean
  dialectOverride?: string
  rawBaseUrlOverride?: string
  apiKeyOverride?: string
  proxyIdOverride?: string
}

export interface UpsertChannelPatch {
  channelId?: string
  name: string
  dialectId: string
  rawBaseUrl: string
  proxyId?: string
  enabled: boolean
  pulledModels?: ModelChannel["pulledModels"]
  usableModels: Array<Partial<ChannelUsableModel> & { modelId: string }>
  apiKeyPlaintext?: string
  clearApiKey?: boolean
  sortOrder?: number
}

export interface ModelGatewayFrontendService {
  readonly nodeId?: string
  forNode(nodeId: string): ModelGatewayFrontendService
  subscribe(listener: () => void): () => void
  dialects(): readonly DialectDescriptor[]
  routes(): readonly ModelRoute[]
  channels(): readonly ModelChannel[]
  /** 能聊天的渠道（去掉 JEV 这类判据引擎方言的渠道，L75）。全部渠道用 channels()。 */
  chatChannels(): readonly ModelChannel[]
  /** 聊天渠道里的可用模型（同样不含判据引擎方言）。 */
  usableChannelModels(): readonly FlatGatewayUsableModel[]
  /** 全局网关池中允许在输入框菜单显示的限定模型 ID 集合（为空/未初始化时默认全部已启用渠道的可用模型）。 */
  composerVisibleGatewayIds(): ReadonlySet<string> | null
  setComposerVisibleGatewayIds(ids: readonly string[] | null): void
  catalogStatus(): ModelCatalogStatus | undefined
  /** 自动重试设置（L79）；还没加载到时为 undefined。 */
  retrySettings(): GatewayRetrySettings | undefined
  /** 保存全局策略；后端校验不过（如正则无效）直接抛出后端的原话。 */
  updateGlobalRetryPolicy(policy: RetryPolicyDraft): Promise<void>
  /** 设置某个渠道×模型的覆盖；policy 为 null = 删掉覆盖、跟随全局。 */
  setRetryOverride(channelId: string, modelId: string, policy: RetryPolicyDraft | null): Promise<void>
  credentials(): readonly CredentialSummary[]
  usageTotals(): UsageBucket | undefined
  isInitialLoading(): boolean
  lastLoadError?(): string | null
  isPullingChannel(channelId: string): boolean
  isSyncingCatalog(): boolean
  refresh(): Promise<void>
  upsertChannel(patch: UpsertChannelPatch): Promise<ModelChannel | undefined>
  deleteChannel(channelId: string): Promise<void>
  pullChannelModels(channelId: string): Promise<{ ok: boolean; errorMessage?: string; channel?: ModelChannel }>
  updateCatalogSettings(autoSyncEnabled: boolean, syncProxyId: string): Promise<void>
  syncCatalogNow(proxyIdOverride?: string): Promise<{ updated: boolean; errorMessage?: string }>
  matchCatalogModel(modelId: string): Promise<CatalogModelMetadata | undefined>
  getChannelApiKey(channelId: string): Promise<string>
  setChannelModelsComposerVisible(
    channelId: string,
    visibleByModelId: Readonly<Record<string, boolean>>
  ): Promise<void>
  testChannelModel(input: TestChannelModelInput): Promise<TestChannelModelResponse>
}

declare module "cordis" {
  interface Context {
    modelGateway: ModelGatewayFrontendService
  }
}

export function useModelGateway(nodeId?: string): ModelGatewayFrontendService {
  const ctx = useWorkbench()
  const plugins = useManagedPlugins()
  return React.useMemo(
    () => (nodeId ? ctx.modelGateway.forNode(nodeId) : ctx.modelGateway),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [ctx, plugins, nodeId]
  )
}

export function useModelGatewayValue<T>(
  select: (service: ModelGatewayFrontendService) => T,
  nodeId?: string
): T {
  const service = useModelGateway(nodeId)
  const subscribe = React.useCallback((listener: () => void) => service.subscribe(listener), [service])
  const get = React.useCallback(() => select(service), [select, service])
  return React.useSyncExternalStore(subscribe, get, get)
}
