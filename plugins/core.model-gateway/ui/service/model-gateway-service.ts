import type {
  CatalogModelMetadata,
  CredentialSummary,
  DialectDescriptor,
  ModelCatalogStatus,
  ModelChannel,
  ModelRoute,
  TestChannelModelResponse,
  UsageBucket,
} from "@vantaloom/contracts"
import { type BackendService, KERNEL_TOPICS, type Context, Service } from "@vantaloom/workbench-kernel"

import {
  type FlatGatewayUsableModel,
  type GatewayRetrySettings,
  MODEL_GATEWAY_SERVICE,
  type ModelGatewayFrontendService,
  type RetryPolicyDraft,
  type TestChannelModelInput,
  type UpsertChannelPatch,
} from "../modules/model-gateway/api"
import { chatChannelsOf } from "../chat-channels"
import {
  buildFlatUsableModels,
  ChannelCatalogClient,
} from "./channel-catalog-client"
import { withoutOverridesOfRemovedModels } from "./retry-settings-view"

const EMPTY_DIALECTS: readonly DialectDescriptor[] = Object.freeze([])
const EMPTY_ROUTES: readonly ModelRoute[] = Object.freeze([])
const EMPTY_CHANNELS: readonly ModelChannel[] = Object.freeze([])
const EMPTY_USABLE: readonly FlatGatewayUsableModel[] = Object.freeze([])
const EMPTY_CREDENTIALS: readonly CredentialSummary[] = Object.freeze([])

class ModelGatewayNodeStore implements ModelGatewayFrontendService {
  readonly nodeId: string
  private readonly rootForNode: (nodeId: string) => ModelGatewayFrontendService
  private readonly getScopedBackend: () => BackendService | undefined
  private readonly client: ChannelCatalogClient
  private readonly isRemote: boolean
  private readonly listeners = new Set<() => void>()

  private dialectRevision = 0
  private appliedDialects = 0
  private snapshotRevision = 0
  private refreshQueued = false
  private syncedKey: string | null = null
  private dialectList: readonly DialectDescriptor[] = EMPTY_DIALECTS
  private routeList: readonly ModelRoute[] = EMPTY_ROUTES
  private channelList: readonly ModelChannel[] = EMPTY_CHANNELS
  private chatChannelList: readonly ModelChannel[] = EMPTY_CHANNELS
  private flatUsableList: readonly FlatGatewayUsableModel[] = EMPTY_USABLE
  private catStatus: ModelCatalogStatus | undefined = undefined
  private retry: GatewayRetrySettings | undefined = undefined
  private credentialList: readonly CredentialSummary[] = EMPTY_CREDENTIALS
  private totals: UsageBucket | undefined = undefined
  private readonly pullingChannels = new Set<string>()
  private syncingCat = false
  private visibleGatewaySet: ReadonlySet<string> | null = null
  private initialLoaded = false
  private loadingInitial = false
  private loadError: string | null = null
  private accountEpoch = 0
  private unsubConn: (() => void) | null = null
  private unsubPlugins: (() => void) | null = null

  constructor(options: {
    nodeId: string
    isRemote: boolean
    getScopedBackend: () => BackendService | undefined
    rootForNode: (nodeId: string) => ModelGatewayFrontendService
  }) {
    this.nodeId = options.nodeId
    this.isRemote = options.isRemote
    this.getScopedBackend = options.getScopedBackend
    this.rootForNode = options.rootForNode
    this.client = new ChannelCatalogClient(options.getScopedBackend, options.nodeId)
    if (!this.isRemote) {
      this.bindBackend()
    }
  }

  forNode = (nodeId: string): ModelGatewayFrontendService => this.rootForNode(nodeId)

  private bindBackend(): void {
    if (this.unsubConn) return
    const backend = this.getScopedBackend()
    const onConn = () => {
      const snap = backend?.getConnectionSnapshot()
      if (snap?.connected && snap.wireMode === "connect-v1") {
        const key = `${snap.bootId ?? "v3"}:${snap.lastConnectedAtMs ?? 0}`
        if (this.syncedKey !== key) {
          this.syncedKey = key
          void this.refresh()
        }
      } else {
        this.syncedKey = null
        this.loadError = null
      }
      this.emit()
    }
    this.unsubConn = backend?.subscribeConnection(onConn) ?? null
    const states = backend?.subscribeTopic(KERNEL_TOPICS.plugins, () => {
        if (this.client.isConnectV1()) {
          void this.refreshDialectsOnly()
        }
      })
    const verified = backend?.subscribeTopic("kernel.plugins-verified", () => {
      if (this.client.isConnectV1()) void this.refresh()
    })
    this.unsubPlugins = () => { states?.(); verified?.() }
    onConn()
  }

  private unbindBackendIfRemoteIdle(): void {
    if (!this.isRemote || this.listeners.size > 0) return
    this.unsubConn?.()
    this.unsubConn = null
    this.unsubPlugins?.()
    this.unsubPlugins = null
  }

  dispose(): void {
    this.unsubConn?.()
    this.unsubConn = null
    this.unsubPlugins?.()
    this.unsubPlugins = null
    this.listeners.clear()
  }

  resetForAccountSwitch(): void {
    this.accountEpoch++
    this.syncedKey = null
    this.dialectList = EMPTY_DIALECTS
    this.routeList = EMPTY_ROUTES
    this.channelList = EMPTY_CHANNELS
    this.chatChannelList = EMPTY_CHANNELS
    this.flatUsableList = EMPTY_USABLE
    this.catStatus = undefined
    this.retry = undefined
    this.credentialList = EMPTY_CREDENTIALS
    this.totals = undefined
    this.pullingChannels.clear()
    this.syncingCat = false
    this.visibleGatewaySet = null
    this.initialLoaded = false
    this.loadingInitial = false
    this.loadError = null
    this.emit()
    if (this.client.isConnectV1()) void this.refresh()
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener)
    if (this.isRemote) {
      this.bindBackend()
    }
    return () => {
      this.listeners.delete(listener)
      this.unbindBackendIfRemoteIdle()
    }
  }

  private emit(): void {
    for (const fn of [...this.listeners]) fn()
  }

  private ensureLazyRemoteLoad(): void {
    if (this.isRemote && !this.initialLoaded && !this.loadingInitial && this.client.isConnectV1()) {
      void this.refresh()
    }
  }

  private applyChannelUpdate(updated: ModelChannel): void {
    const idx = this.channelList.findIndex((c) => c.channelId === updated.channelId)
    const next =
      idx >= 0
        ? this.channelList.map((c, i) => (i === idx ? updated : c))
        : [...this.channelList, updated]
    this.channelList = Object.freeze(next)
    this.recomputeChatModels()
  }

  private recomputeChatModels(): void {
    this.chatChannelList = chatChannelsOf(this.channelList, this.dialectList)
    this.flatUsableList = buildFlatUsableModels(this.chatChannelList)
  }

  private async refreshDialectsOnly(): Promise<void> {
    if (!this.client.isConnectV1()) return
    const epoch = this.accountEpoch
    try {
      const revision = ++this.dialectRevision
      const dialects = await this.client.fetchDialects()
      if (this.accountEpoch !== epoch || revision <= this.appliedDialects) return
      this.appliedDialects = revision
      this.dialectList = dialects
      this.recomputeChatModels()
      this.emit()
    } catch (err) {
      console.warn(`[model-gateway:${this.nodeId}] refreshDialectsOnly failed:`, err)
    }
  }

  refresh = async (): Promise<void> => {
    if (!this.client.isConnectV1()) return
    if (this.loadingInitial) { this.refreshQueued = true; return }
    const revision = ++this.dialectRevision
    const snapshot = ++this.snapshotRevision
    const epoch = this.accountEpoch
    if (!this.initialLoaded) {
      this.loadingInitial = true
      this.emit()
    }
    try {
      const snap = await this.client.fetchFullSnapshot()
      if (this.accountEpoch !== epoch || snapshot !== this.snapshotRevision) return
      // A later, failed dialect-only refresh must not discard this usable snapshot.
      if (revision > this.appliedDialects) {
        this.appliedDialects = revision
        this.dialectList = snap.dialects
      }
      this.channelList = snap.channels
      this.recomputeChatModels()
      this.catStatus = snap.catalogStatus
      this.retry = snap.retrySettings
      this.routeList = snap.routes
      this.credentialList = snap.credentials
      this.totals = snap.totals
      this.loadError = null
    } catch (err) {
      if (this.accountEpoch !== epoch || snapshot !== this.snapshotRevision) return
      const msg = err instanceof Error ? err.message : String(err)
      this.loadError = msg
      console.error(`[model-gateway:${this.nodeId}] refresh failed:`, err)
    } finally {
      if (this.accountEpoch === epoch) {
        this.initialLoaded = true
        this.loadingInitial = false
        if (this.refreshQueued) { this.refreshQueued = false; void this.refresh() }
        this.emit()
      }
    }
  }

  upsertChannel = async (patch: UpsertChannelPatch): Promise<ModelChannel | undefined> => {
    const existing = patch.channelId
      ? this.channelList.find((c) => c.channelId === patch.channelId)
      : undefined
    const updated = await this.client.upsertChannel(patch, existing)
    if (updated) {
      this.applyChannelUpdate(updated)
      if (this.retry) this.retry = withoutOverridesOfRemovedModels(this.retry, updated)
      const routes = await this.client.fetchRoutes().catch(() => null)
      if (routes) this.routeList = routes
      this.emit()
    }
    return updated
  }

  deleteChannel = async (channelId: string): Promise<void> => {
    await this.client.deleteChannel(channelId)
    this.channelList = Object.freeze(this.channelList.filter((c) => c.channelId !== channelId))
    this.recomputeChatModels()
    await this.refresh()
  }

  pullChannelModels = async (
    channelId: string
  ): Promise<{ ok: boolean; errorMessage?: string; channel?: ModelChannel }> => {
    this.client.requireConnectV1()
    if (this.pullingChannels.has(channelId)) {
      return { ok: true, channel: this.channelList.find((c) => c.channelId === channelId) }
    }
    this.pullingChannels.add(channelId)
    this.emit()
    try {
      const res = await this.client.pullChannelModels(channelId)
      if (res.channel) this.applyChannelUpdate(res.channel)
      return res
    } finally {
      this.pullingChannels.delete(channelId)
      this.emit()
    }
  }

  updateGlobalRetryPolicy = async (policy: RetryPolicyDraft): Promise<void> => {
    const next = await this.client.updateGlobalRetryPolicy(policy)
    if (next) {
      this.retry = next
      this.emit()
    }
  }

  setRetryOverride = async (
    channelId: string,
    modelId: string,
    policy: RetryPolicyDraft | null
  ): Promise<void> => {
    const next = await this.client.setRetryOverride(channelId, modelId, policy)
    if (next) {
      this.retry = next
      this.emit()
    }
  }

  updateCatalogSettings = async (autoSyncEnabled: boolean, syncProxyId: string): Promise<void> => {
    this.catStatus = await this.client.updateCatalogSettings(autoSyncEnabled, syncProxyId)
    this.emit()
  }

  syncCatalogNow = async (
    proxyIdOverride?: string
  ): Promise<{ updated: boolean; errorMessage?: string }> => {
    this.client.requireConnectV1()
    if (this.syncingCat) return { updated: false }
    this.syncingCat = true
    this.emit()
    try {
      const res = await this.client.syncCatalogNow(proxyIdOverride)
      this.catStatus = res.catalogStatus
      await this.refresh()
      return { updated: res.updated, errorMessage: res.errorMessage }
    } finally {
      this.syncingCat = false
      this.emit()
    }
  }

  matchCatalogModel = async (modelId: string): Promise<CatalogModelMetadata | undefined> =>
    this.client.matchCatalogModel(modelId)

  getChannelApiKey = async (channelId: string): Promise<string> =>
    this.client.getChannelApiKey(channelId)

  testChannelModel = async (input: TestChannelModelInput): Promise<TestChannelModelResponse> =>
    this.client.testChannelModel(input)

  setChannelModelsComposerVisible = async (
    channelId: string,
    visibleByModelId: Readonly<Record<string, boolean>>
  ): Promise<void> => {
    this.client.requireConnectV1()
    const ch = this.channelList.find((c) => c.channelId === channelId)
    if (!ch) return
    if (this.visibleGatewaySet !== null) this.visibleGatewaySet = null
    const nextUsable = ch.usableModels.map((um) => ({
      ...um,
      composerVisible:
        visibleByModelId[um.modelId] !== undefined
          ? visibleByModelId[um.modelId]
          : (um.composerVisible ?? true),
    }))
    await this.upsertChannel({
      channelId: ch.channelId,
      name: ch.name,
      dialectId: ch.dialectId,
      rawBaseUrl: ch.rawBaseUrl,
      proxyId: ch.proxyId,
      enabled: ch.enabled,
      pulledModels: ch.pulledModels,
      usableModels: nextUsable,
      sortOrder: ch.sortOrder,
    })
  }

  composerVisibleGatewayIds = (): ReadonlySet<string> | null => this.visibleGatewaySet

  setComposerVisibleGatewayIds = (ids: readonly string[] | null): void => {
    this.visibleGatewaySet = ids ? new Set(ids) : null
    this.emit()
  }

  dialects = (): readonly DialectDescriptor[] => {
    this.ensureLazyRemoteLoad()
    return this.client.isConnectV1() ? this.dialectList : EMPTY_DIALECTS
  }
  routes = (): readonly ModelRoute[] => {
    this.ensureLazyRemoteLoad()
    return this.client.isConnectV1() ? this.routeList : EMPTY_ROUTES
  }
  channels = (): readonly ModelChannel[] => {
    this.ensureLazyRemoteLoad()
    return this.client.isConnectV1() ? this.channelList : EMPTY_CHANNELS
  }
  chatChannels = (): readonly ModelChannel[] => {
    this.ensureLazyRemoteLoad()
    return this.client.isConnectV1() ? this.chatChannelList : EMPTY_CHANNELS
  }
  usableChannelModels = (): readonly FlatGatewayUsableModel[] => {
    this.ensureLazyRemoteLoad()
    return this.client.isConnectV1() ? this.flatUsableList : EMPTY_USABLE
  }
  catalogStatus = (): ModelCatalogStatus | undefined =>
    this.client.isConnectV1() ? this.catStatus : undefined
  retrySettings = (): GatewayRetrySettings | undefined =>
    this.client.isConnectV1() ? this.retry : undefined
  credentials = (): readonly CredentialSummary[] =>
    this.client.isConnectV1() ? this.credentialList : EMPTY_CREDENTIALS
  usageTotals = (): UsageBucket | undefined =>
    this.client.isConnectV1() ? this.totals : undefined
  isInitialLoading = (): boolean =>
    this.client.isConnectV1() && this.loadingInitial && !this.initialLoaded
  lastLoadError = (): string | null =>
    this.client.isConnectV1() ? this.loadError : null
  isPullingChannel = (channelId: string): boolean => this.pullingChannels.has(channelId)
  isSyncingCatalog = (): boolean => this.syncingCat
}

export class LiveModelGatewayService extends Service implements ModelGatewayFrontendService {
  static provide = MODEL_GATEWAY_SERVICE

  readonly nodeId = "local"
  private readonly localStore: ModelGatewayNodeStore
  private readonly remoteStores = new Map<string, ModelGatewayNodeStore>()

  constructor(ctx: Context) {
    super(ctx, MODEL_GATEWAY_SERVICE)
    this.localStore = new ModelGatewayNodeStore({
      nodeId: "local",
      isRemote: false,
      getScopedBackend: () => ctx.backend,
      rootForNode: (id) => this.forNode(id),
    })

    ctx.on?.("backend/account-switched", () => {
      for (const s of this.remoteStores.values()) s.dispose()
      this.remoteStores.clear()
      this.localStore.resetForAccountSwitch()
    })

    ctx.effect(
      () => () => {
        this.localStore.dispose()
        for (const s of this.remoteStores.values()) s.dispose()
        this.remoteStores.clear()
      },
      "modelGateway.live"
    )
  }

  forNode = (nodeId: string): ModelGatewayFrontendService => {
    const clean = this.ctx.backend?.normalizeNodeId
      ? this.ctx.backend.normalizeNodeId(nodeId)
      : (nodeId ?? "").trim() || "local"
    if (clean === "local") return this
    let store = this.remoteStores.get(clean)
    if (!store) {
      store = new ModelGatewayNodeStore({
        nodeId: clean,
        isRemote: true,
        getScopedBackend: () => this.ctx.backend?.forNode(clean),
        rootForNode: (id) => this.forNode(id),
      })
      this.remoteStores.set(clean, store)
    }
    return store
  }

  subscribe = (listener: () => void) => this.localStore.subscribe(listener)
  dialects = () => this.localStore.dialects()
  routes = () => this.localStore.routes()
  channels = () => this.localStore.channels()
  chatChannels = () => this.localStore.chatChannels()
  usableChannelModels = () => this.localStore.usableChannelModels()
  composerVisibleGatewayIds = () => this.localStore.composerVisibleGatewayIds()
  setComposerVisibleGatewayIds = (ids: readonly string[] | null) =>
    this.localStore.setComposerVisibleGatewayIds(ids)
  catalogStatus = () => this.localStore.catalogStatus()
  retrySettings = () => this.localStore.retrySettings()
  updateGlobalRetryPolicy = (policy: RetryPolicyDraft) =>
    this.localStore.updateGlobalRetryPolicy(policy)
  setRetryOverride = (channelId: string, modelId: string, policy: RetryPolicyDraft | null) =>
    this.localStore.setRetryOverride(channelId, modelId, policy)
  credentials = () => this.localStore.credentials()
  usageTotals = () => this.localStore.usageTotals()
  isInitialLoading = () => this.localStore.isInitialLoading()
  lastLoadError = () => this.localStore.lastLoadError()
  isPullingChannel = (channelId: string) => this.localStore.isPullingChannel(channelId)
  isSyncingCatalog = () => this.localStore.isSyncingCatalog()
  refresh = () => this.localStore.refresh()
  upsertChannel = (patch: UpsertChannelPatch) => this.localStore.upsertChannel(patch)
  deleteChannel = (channelId: string) => this.localStore.deleteChannel(channelId)
  pullChannelModels = (channelId: string) => this.localStore.pullChannelModels(channelId)
  updateCatalogSettings = (autoSyncEnabled: boolean, syncProxyId: string) =>
    this.localStore.updateCatalogSettings(autoSyncEnabled, syncProxyId)
  syncCatalogNow = (proxyIdOverride?: string) => this.localStore.syncCatalogNow(proxyIdOverride)
  matchCatalogModel = (modelId: string) => this.localStore.matchCatalogModel(modelId)
  getChannelApiKey = (channelId: string) => this.localStore.getChannelApiKey(channelId)
  setChannelModelsComposerVisible = (
    channelId: string,
    visibleByModelId: Readonly<Record<string, boolean>>
  ) => this.localStore.setChannelModelsComposerVisible(channelId, visibleByModelId)
  testChannelModel = (input: TestChannelModelInput) => this.localStore.testChannelModel(input)
}
