import { isAgentSessionProviderSwitchReleased } from '../../../../shared/agent-session/lifecycle/provider-switch/agent-session-provider-switch-release'
import type { AgentJournalSubmission } from '../../../../shared/agent-session/journal/agent-session-journal-types'
import { agentJournalSubmissionKey } from '../../../../shared/agent-session/journal/agent-session-journal-item-key'
import type { AgentSessionAccountHome } from '../../../../shared/agent-session/lifecycle/accounts/agent-session-account-home'
import type { StructuredAgentId } from '../../../../shared/agent-session/lifecycle/provider-handles/agent-session-provider-handle'
import type { StructuredAgentSessionTargetSelection } from '../../../../shared/agent-session/requests/structured-agent-session-send-mutation'
import { resettleOpenStructuredAgentSessionConversation } from '../host/structured-agent-session-conversation-open'
import {
  commitProviderSwitchOnRecord,
  failSwitchSubmission,
  hostSupportsTargetAgent,
  sessionOwesWorkForProviderSwitch,
  type ProviderSwitchHostContext
} from './structured-agent-session-provider-switch-commit'
import {
  filterSupportedSwitchOptions,
  queuedPickApprovalRefusal,
  queuedPickPermissionMode
} from './structured-agent-session-provider-handoff'

/** The account a switching submission launches under, read without holding the chat's lane.
 *  Null: the pick names the agent the chat already runs. Throws when the agent can't be used. */
export async function resolveQueuedStructuredAgentSessionTarget(
  context: ProviderSwitchHostContext,
  sessionId: string,
  target: StructuredAgentSessionTargetSelection
): Promise<AgentSessionAccountHome | null> {
  const record = context.deps.store.getRecord(sessionId)
  if (!record || target.agent === record.provider) {
    return null
  }
  if (!hostSupportsTargetAgent(context.deps, record, target.agent)) {
    throw new Error(`Could not resolve ${target.agent} for this queued message.`)
  }
  if (!context.deps.resolveSwitchAccountHome) {
    throw new Error(`Could not resolve an account for ${target.agent}.`)
  }
  try {
    return await context.deps.resolveSwitchAccountHome(
      target.agent,
      record,
      queuedPickPermissionMode(target.agent, target.permissionMode, record.permissionMode)
    )
  } catch {
    throw new Error(`Could not resolve an account for ${target.agent}.`)
  }
}

type SwitchAccountLookup =
  | { state: 'pending'; targetAgent: StructuredAgentId }
  | {
      state: 'resolved'
      targetAgent: StructuredAgentId
      accountHome: AgentSessionAccountHome | null
    }
  | { state: 'failed'; targetAgent: StructuredAgentId; reason: string }

export function createHostProviderSwitchHooks(
  input: Pick<
    ProviderSwitchHostContext,
    'deps' | 'sessions' | 'serialize' | 'stopAgent' | 'startFlights' | 'reconcileLeases'
  > & {
    openConversation: ProviderSwitchHostContext['openConversation']
    wakeDelivery: (sessionId: string) => void
    clientDelivery: {
      subscribers: { publish: ProviderSwitchHostContext['publish'] }
      publishGenerationEnded: ProviderSwitchHostContext['publishWorkChanged']
      readChildWork: ProviderSwitchHostContext['readChildWork']
      childWorkOpen: ProviderSwitchHostContext['childWorkOpen']
      readStopping: ProviderSwitchHostContext['readStopping']
    }
  }
) {
  const lookups = new Map<string, Map<string, SwitchAccountLookup>>()
  let disposed = false
  const getContext = (): ProviderSwitchHostContext => ({
    deps: input.deps,
    sessions: input.sessions,
    serialize: input.serialize,
    openConversation: input.openConversation,
    publish: (id, journal) => input.clientDelivery.subscribers.publish(id, journal),
    publishWorkChanged: (id) => input.clientDelivery.publishGenerationEnded(id),
    readChildWork: input.clientDelivery.readChildWork,
    childWorkOpen: input.clientDelivery.childWorkOpen,
    readStopping: input.clientDelivery.readStopping,
    stopAgent: input.stopAgent,
    ...(input.startFlights ? { startFlights: input.startFlights } : {}),
    ...(input.reconcileLeases ? { reconcileLeases: input.reconcileLeases } : {}),
    now: () => input.deps.now?.() ?? Date.now()
  })
  const pruneOtherSettled = (sessionId: string, keepId: string): void => {
    const map = lookups.get(sessionId)
    if (!map) {
      return
    }
    for (const [id, entry] of map) {
      if (id !== keepId && entry.state !== 'pending') {
        map.delete(id)
      }
    }
    if (map.size === 0) {
      lookups.delete(sessionId)
    }
  }
  return {
    switchForSubmission: async (
      sessionId: string,
      submission: AgentJournalSubmission
    ): Promise<'ready' | 'stop' | 'continue'> => {
      const target = submission.targetSelection
      if (
        !target ||
        !(input.deps.isProviderSwitchReleased?.() ?? isAgentSessionProviderSwitchReleased())
      ) {
        return 'ready'
      }
      const session = input.sessions.get(sessionId)
      let record = input.deps.store.getRecord(sessionId)
      if (!session || !record || target.agent === record.provider) {
        return 'ready'
      }
      const ctx = getContext()
      if (!session.child && record.lease.unreconciled && ctx.reconcileLeases) {
        await ctx.reconcileLeases(sessionId)
        await resettleOpenStructuredAgentSessionConversation(ctx.deps, sessionId, session)
        record = ctx.deps.store.getRecord(sessionId)
        if (!record || target.agent === record.provider) {
          return 'ready'
        }
      }
      if (await sessionOwesWorkForProviderSwitch(ctx, sessionId, session)) {
        return 'stop'
      }
      pruneOtherSettled(sessionId, submission.clientMessageId)
      const refusal =
        queuedPickApprovalRefusal(target.agent, record) ??
        (!hostSupportsTargetAgent(ctx.deps, record, target.agent)
          ? `Could not resolve ${target.agent} for this queued message.`
          : undefined)
      if (refusal) {
        lookups.get(sessionId)?.delete(submission.clientMessageId)
        await failSwitchSubmission(session, record.lease.runtimeFence, submission, refusal)
        return 'continue'
      }
      let sessionLookups = lookups.get(sessionId)
      const existing = sessionLookups?.get(submission.clientMessageId)
      if (existing?.state === 'pending') {
        return 'stop'
      }
      if (!existing || existing.targetAgent !== target.agent) {
        if (!sessionLookups) {
          sessionLookups = new Map()
          lookups.set(sessionId, sessionLookups)
        }
        const activeLookups = sessionLookups
        activeLookups.set(submission.clientMessageId, {
          state: 'pending',
          targetAgent: target.agent
        })
        // Resolve the target account off the chat's lane; settling wakes delivery once.
        void resolveQueuedStructuredAgentSessionTarget(ctx, sessionId, target)
          .then(
            (accountHome) => {
              if (activeLookups.get(submission.clientMessageId)?.state === 'pending') {
                activeLookups.set(submission.clientMessageId, {
                  state: 'resolved',
                  targetAgent: target.agent,
                  accountHome
                })
              }
            },
            (error: unknown) => {
              if (activeLookups.get(submission.clientMessageId)?.state === 'pending') {
                activeLookups.set(submission.clientMessageId, {
                  state: 'failed',
                  targetAgent: target.agent,
                  reason: error instanceof Error ? error.message : String(error)
                })
              }
            }
          )
          .finally(() => {
            if (!disposed && input.sessions.has(sessionId)) {
              input.wakeDelivery(sessionId)
            }
          })
        return 'stop'
      }
      sessionLookups?.delete(submission.clientMessageId)
      if (sessionLookups?.size === 0) {
        lookups.delete(sessionId)
      }
      if (existing.state === 'failed') {
        await failSwitchSubmission(session, record.lease.runtimeFence, submission, existing.reason)
        return 'continue'
      }
      if (!existing.accountHome) {
        await failSwitchSubmission(
          session,
          record.lease.runtimeFence,
          submission,
          `Could not resolve an account for ${target.agent}.`
        )
        return 'continue'
      }
      if (session.child) {
        await ctx.stopAgent(sessionId, { cause: 'evict', resting: true })
      }
      const latest = ctx.deps.store.getRecord(sessionId)
      if (
        !latest ||
        latest.rewind?.phase === 'prepared' ||
        latest.rewind?.phase === 'provider-succeeded' ||
        session.child !== null ||
        latest.lease.ownerProcess !== null ||
        latest.lease.claimStatus !== 'released' ||
        (await sessionOwesWorkForProviderSwitch(ctx, sessionId, session))
      ) {
        return 'stop'
      }
      if (target.agent === latest.provider) {
        return 'ready'
      }
      const latestRefusal =
        queuedPickApprovalRefusal(target.agent, latest) ??
        (!hostSupportsTargetAgent(ctx.deps, latest, target.agent)
          ? `Could not resolve ${target.agent} for this queued message.`
          : undefined)
      if (latestRefusal) {
        await failSwitchSubmission(session, latest.lease.runtimeFence, submission, latestRefusal)
        return 'continue'
      }
      const options = filterSupportedSwitchOptions(ctx.deps.agents, target.agent, target.options)
      const permissionMode = queuedPickPermissionMode(
        target.agent,
        target.permissionMode,
        latest.permissionMode
      )
      const updated = await commitProviderSwitchOnRecord(ctx, sessionId, session, latest, {
        provider: target.agent,
        accountHome: existing.accountHome,
        options,
        permissionMode
      })
      // Announce switching sends at handover, never before the send reply or a failed switch.
      const body = await session.journal.reads.itemBody(
        agentJournalSubmissionKey(submission.clientMessageId)
      )
      if (body?.kind === 'message') {
        ctx.deps.onMessageAdmitted?.({
          sessionId,
          workspaceId: updated.location.workspaceId,
          clientMessageId: submission.clientMessageId,
          body,
          joinsRunningTurn: false
        })
      }
      return 'ready'
    },
    clearProviderHandoff: async (sessionId: string): Promise<void> => {
      const ctx = getContext()
      if (!ctx.deps.store.getRecord(sessionId)?.providerHandoff) {
        return
      }
      await ctx.deps.store.updateRecord(sessionId, {
        kind: 'clear-provider-handoff',
        now: ctx.now()
      })
    },
    clearSession: (sessionId: string): void => {
      lookups.delete(sessionId)
    },
    dispose: (): void => {
      disposed = true
      lookups.clear()
    }
  }
}
