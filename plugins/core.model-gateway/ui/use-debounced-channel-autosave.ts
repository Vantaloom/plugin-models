import * as React from "react"
import type { ChannelUsableModel, ModelChannel } from "@vantaloom/contracts"

import type { ModelGatewayFrontendService } from "./modules/model-gateway/api"

const AUTOSAVE_DEBOUNCE_MS = 350

export interface ChannelDraftState {
  name: string
  dialectId: string
  rawBaseUrl: string
  proxyId: string
  enabled: boolean
  usableModels: ChannelUsableModel[]
}

export interface ApiKeySaveOptions {
  apiKeyPlaintext?: string
  clearApiKey?: boolean
}

function cloneUsableModel(m: ChannelUsableModel): ChannelUsableModel {
  return {
    ...m,
    reasoningEffortLevels: [...m.reasoningEffortLevels],
  }
}

function channelToDraft(channel: ModelChannel): ChannelDraftState {
  return {
    name: channel.name,
    dialectId: channel.dialectId,
    rawBaseUrl: channel.rawBaseUrl,
    proxyId: channel.proxyId,
    enabled: channel.enabled,
    usableModels: channel.usableModels.map(cloneUsableModel),
  }
}

export function useDebouncedChannelAutosave({
  channel,
  svc,
  onError,
  pendingApiKeyRef,
  isSavingApiKeyRef,
}: {
  channel: ModelChannel
  svc: ModelGatewayFrontendService
  onError: (err: unknown) => void
  pendingApiKeyRef?: React.RefObject<string>
  isSavingApiKeyRef?: React.RefObject<boolean>
}) {
  const [draft, setDraft] = React.useState<ChannelDraftState>(() => channelToDraft(channel))
  const draftRef = React.useRef<ChannelDraftState>(draft)
  const channelRef = React.useRef<ModelChannel>(channel)
  channelRef.current = channel

  const svcRef = React.useRef(svc)
  svcRef.current = svc

  const onErrorRef = React.useRef(onError)
  onErrorRef.current = onError

  /** Monotonically increasing revision bumped on every local edit. */
  const localRevRef = React.useRef(0)
  /** Highest revision confirmed settled against the backend. */
  const syncedRevRef = React.useRef(0)
  const inflightCountRef = React.useRef(0)
  const inflightPromiseRef = React.useRef<Promise<boolean> | null>(null)
  const timerRef = React.useRef<ReturnType<typeof setTimeout> | null>(null)
  const hasPendingTimerRef = React.useRef(false)

  // Only adopt external store updates when there are no pending debounced edits or in-flight writes.
  React.useEffect(() => {
    if (
      localRevRef.current === syncedRevRef.current &&
      !hasPendingTimerRef.current &&
      inflightCountRef.current === 0
    ) {
      const next = channelToDraft(channel)
      draftRef.current = next
      setDraft(next)
    }
  }, [channel])

  const sendSaveRpc = React.useCallback(
    (rev: number, snapshot: ChannelDraftState, apiKeyOpts?: ApiKeySaveOptions): Promise<boolean> => {
      const cur = channelRef.current
      inflightCountRef.current += 1
      const p = svcRef.current
        .upsertChannel({
          channelId: cur.channelId,
          name: snapshot.name,
          dialectId: snapshot.dialectId,
          rawBaseUrl: snapshot.rawBaseUrl,
          proxyId: snapshot.proxyId,
          enabled: snapshot.enabled,
          pulledModels: cur.pulledModels,
          usableModels: snapshot.usableModels,
          apiKeyPlaintext: apiKeyOpts?.apiKeyPlaintext,
          clearApiKey: apiKeyOpts?.clearApiKey,
          sortOrder: cur.sortOrder,
        })
        .then((resChannel) => {
          // Stale response guard: never overwrite controlled inputs if user typed newer edits!
          if (rev === localRevRef.current && !hasPendingTimerRef.current) {
            syncedRevRef.current = rev
            if (resChannel) {
              const next = channelToDraft(resChannel)
              draftRef.current = next
              setDraft(next)
            }
          }
          return true
        })
        .catch((err) => {
          if (rev === localRevRef.current && !hasPendingTimerRef.current) {
            syncedRevRef.current = rev
          }
          onErrorRef.current(err)
          return false
        })
        .finally(() => {
          inflightCountRef.current = Math.max(0, inflightCountRef.current - 1)
          if (inflightPromiseRef.current === p) {
            inflightPromiseRef.current = null
          }
        })

      inflightPromiseRef.current = p
      return p
    },
    []
  )

  const clearTimer = React.useCallback(() => {
    if (timerRef.current !== null) {
      clearTimeout(timerRef.current)
      timerRef.current = null
    }
    hasPendingTimerRef.current = false
  }, [])

  const schedulePatch = React.useCallback(
    (updater: Partial<ChannelDraftState> | ((prev: ChannelDraftState) => ChannelDraftState)) => {
      const prev = draftRef.current
      const next = typeof updater === "function" ? updater(prev) : { ...prev, ...updater }
      draftRef.current = next
      setDraft(next)

      const nextRev = localRevRef.current + 1
      localRevRef.current = nextRev

      if (timerRef.current !== null) {
        clearTimeout(timerRef.current)
      }
      hasPendingTimerRef.current = true
      timerRef.current = setTimeout(() => {
        timerRef.current = null
        hasPendingTimerRef.current = false
        void sendSaveRpc(localRevRef.current, draftRef.current)
      }, AUTOSAVE_DEBOUNCE_MS)
    },
    [sendSaveRpc]
  )

  const commitImmediate = React.useCallback(
    (
      updater: Partial<ChannelDraftState> | ((prev: ChannelDraftState) => ChannelDraftState),
      apiKeyOpts?: ApiKeySaveOptions
    ): Promise<boolean> => {
      clearTimer()
      const prev = draftRef.current
      const next = typeof updater === "function" ? updater(prev) : { ...prev, ...updater }
      draftRef.current = next
      setDraft(next)

      const nextRev = localRevRef.current + 1
      localRevRef.current = nextRev
      return sendSaveRpc(nextRev, next, apiKeyOpts)
    },
    [clearTimer, sendSaveRpc]
  )

  const flushPending = React.useCallback(async (): Promise<void> => {
    if (hasPendingTimerRef.current) {
      clearTimer()
      await sendSaveRpc(localRevRef.current, draftRef.current)
      return
    }
    if (inflightPromiseRef.current) {
      await inflightPromiseRef.current
    }
  }, [clearTimer, sendSaveRpc])

  // Flush any pending debounced keystrokes (and unsaved API key input) on unmount so closing settings never drops edits.
  React.useEffect(() => {
    return () => {
      const pendingKey =
        !isSavingApiKeyRef?.current && pendingApiKeyRef?.current
          ? pendingApiKeyRef.current.trim()
          : ""
      if (hasPendingTimerRef.current || pendingKey) {
        if (timerRef.current !== null) {
          clearTimeout(timerRef.current)
          timerRef.current = null
        }
        hasPendingTimerRef.current = false
        const cur = channelRef.current
        const snap = draftRef.current
        void svcRef.current
          .upsertChannel({
            channelId: cur.channelId,
            name: snap.name,
            dialectId: snap.dialectId,
            rawBaseUrl: snap.rawBaseUrl,
            proxyId: snap.proxyId,
            enabled: snap.enabled,
            pulledModels: cur.pulledModels,
            usableModels: snap.usableModels,
            ...(pendingKey ? { apiKeyPlaintext: pendingKey } : {}),
            sortOrder: cur.sortOrder,
          })
          .catch((err) => onErrorRef.current(err))
      }
    }
  }, [isSavingApiKeyRef, pendingApiKeyRef])

  return {
    draft,
    schedulePatch,
    commitImmediate,
    flushPending,
  }
}
