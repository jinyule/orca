// Commit an in-chat harness switch at delivery handover once the outgoing harness owes no work.

import type { AgentJournalSubmission } from '../../../../shared/agent-session/journal/agent-session-journal-types'
import {
  agentSessionFailureFact,
  providerDiagnostic
} from '../../../../shared/agent-session/failures/agent-session-failure'
import { agentSessionFailureWords } from '../../../../shared/agent-session/failures/agent-session-failure-words'
import type { AgentSessionRecord } from '../../../../shared/agent-session/lifecycle/agent-session-record'
import type { AgentSessionAccountHome } from '../../../../shared/agent-session/lifecycle/accounts/agent-session-account-home'
import type { StructuredAgentId } from '../../../../shared/agent-session/lifecycle/provider-handles/agent-session-provider-handle'
import {
  restoreJournalSqlFailure,
  type JournalWriterSettled
} from '../../agent-session-journal/journal-sql-failure'
import { attachParamsForRecord } from '../host/structured-agent-session-conversation-open'
import type {
  StructuredAgentSessionHostDeps,
  StructuredAgentSessionHostSession
} from '../host/structured-agent-session-host-types'
import { adapterSupportsCreateIfDeclared } from '../providers/structured-agent-session-provider-support'
import { readHostStructuredAgentSessionWork } from '../observations/structured-agent-session-read-work'
import { structuredAgentSessionChildOwesWork } from '../recovery/structured-agent-session-outgrown-child'
import type { StructuredAgentSessionMutationContext } from './structured-agent-session-mutation-context'
import * as switchRecord from '../../../runtime/agent-session/records/agent-session-record-provider-switch'
import {
  appendHarnessSwitchDivider,
  buildProviderSwitchHandoff,
  hasConversationHistorySinceClear
} from './structured-agent-session-provider-handoff'

export type ProviderSwitchHostContext = Pick<
  StructuredAgentSessionMutationContext,
  | 'deps'
  | 'sessions'
  | 'serialize'
  | 'openConversation'
  | 'publish'
  | 'publishWorkChanged'
  | 'readChildWork'
  | 'childWorkOpen'
  | 'readStopping'
  | 'stopAgent'
  | 'now'
> & {
  startFlights?: StructuredAgentSessionMutationContext['startFlights']
  reconcileLeases?: (sessionId?: string) => Promise<unknown>
}

export function hostSupportsTargetAgent(
  deps: Pick<StructuredAgentSessionHostDeps, 'agents' | 'adapter'>,
  record: AgentSessionRecord,
  agent: StructuredAgentId
): boolean {
  return (
    deps.agents.definition(agent) !== null &&
    adapterSupportsCreateIfDeclared(deps.adapter, record.location, agent)
  )
}

export async function sessionOwesWorkForProviderSwitch(
  context: ProviderSwitchHostContext,
  sessionId: string,
  session: StructuredAgentSessionHostSession
): Promise<boolean> {
  if (
    context.startFlights?.get(sessionId) ||
    (await context.readStopping(sessionId)) ||
    session.child?.phase === 'starting' ||
    session.child?.close
  ) {
    return true
  }
  const workHost = { store: context.deps.store, sessions: context.sessions }
  const { state } = await readHostStructuredAgentSessionWork(workHost, sessionId, { kind: 'state' })
  if (
    state.activeTurn !== null ||
    state.owedEnteredSubmissions.length > 0 ||
    state.commandAdmission.promptPending
  ) {
    return true
  }
  return structuredAgentSessionChildOwesWork({
    currentWork: () =>
      readHostStructuredAgentSessionWork(workHost, sessionId, { kind: 'child-work' }),
    childWork: () => context.readChildWork(sessionId),
    childWorkOpen: () => context.childWorkOpen(sessionId),
    hasOpenDispatch: () => {
      const record = context.deps.store.getConversation(sessionId)
      return record !== null && context.deps.hasOpenDispatch?.(record) === true
    },
    providerHoldsDispatch: () =>
      context.deps.adapter.holdsDispatch?.(sessionId) === true ||
      (session.child?.heldSends?.()?.size ?? 0) > 0
  })
}

export async function commitProviderSwitchOnRecord(
  context: ProviderSwitchHostContext,
  sessionId: string,
  session: StructuredAgentSessionHostSession,
  record: AgentSessionRecord,
  target: {
    provider: StructuredAgentId
    accountHome: AgentSessionAccountHome
    options?: Record<string, string>
    permissionMode?: string
  }
): Promise<AgentSessionRecord> {
  const now = context.now()
  const hasHistory = await hasConversationHistorySinceClear(
    session.journal,
    record.lease.runtimeFence
  )
  const previousHandoff = switchRecord.isProviderHandoffBoundaryIntact(record)
    ? record.providerHandoff
    : undefined
  const fromProvider = previousHandoff?.fromProvider ?? record.provider
  const restorePrevious = switchRecord.canRestorePreviousProviderHandleChain(
    record,
    target.provider,
    target.accountHome
  )
  const hadDividerId = previousHandoff?.dividerItemId
  const dividerItemId =
    hasHistory && !restorePrevious && fromProvider !== target.provider
      ? (hadDividerId ?? `harness-switch:${session.journal.cursor().sequence}`)
      : undefined
  const switchBoundaryOperationId = `switch:${now}:${target.provider}`
  // Use physicalCursor so imported transcripts match the physical epoch for late-dispatch guards.
  const switchedAtPosition = session.journal.physicalCursor()
  const handoff =
    hasHistory && !restorePrevious
      ? buildProviderSwitchHandoff({
          record,
          previousHandoff,
          fromProvider,
          targetProvider: target.provider,
          dividerItemId,
          switchBoundaryOperationId,
          switchedAtPosition,
          now
        })
      : undefined
  const updated = await context.deps.store.updateRecord(sessionId, {
    kind: 'commit-provider-switch',
    commit: {
      provider: target.provider,
      accountHome: target.accountHome,
      options: target.options,
      permissionMode: target.permissionMode,
      handoff,
      ...(restorePrevious ? { restorePrevious: true } : { switchBoundaryOperationId }),
      now
    }
  })
  const conversation = context.deps.store.getConversation(sessionId)
  if (conversation) {
    session.params = attachParamsForRecord(conversation, {
      clientOperationId: session.params.envelope.clientOperationId,
      expectedRuntimeFence: updated.lease.runtimeFence
    })
  }
  let publishedJournal = false
  if (hasHistory && !restorePrevious && dividerItemId) {
    await appendHarnessSwitchDivider(session.journal, {
      dividerItemId,
      fromProvider,
      toProvider: target.provider,
      toModel: target.options?.model,
      fence: updated.lease.runtimeFence
    })
    publishedJournal = true
  } else if (restorePrevious && hadDividerId) {
    await session.journal.appendTombstone(
      { provider: 'orca', clientMessageId: hadDividerId },
      { fence: updated.lease.runtimeFence }
    )
    publishedJournal = true
  }
  if (publishedJournal) {
    context.publish(sessionId, session.journal)
  }
  context.publishWorkChanged(sessionId)
  return updated
}

export async function failSwitchSubmission(
  session: StructuredAgentSessionHostSession,
  fence: number,
  submission: AgentJournalSubmission,
  reason: string
): Promise<void> {
  const detail = providerDiagnostic(reason, 'person')
  const words = agentSessionFailureWords(
    agentSessionFailureFact('providerRejected', {
      ...(detail ? { detail } : {}),
      neverReachedAgent: true
    }),
    { surface: 'rejection' }
  )
  if (submission.queuedMessageId !== undefined) {
    await session.journal.resolveDispatch({
      clientMessageId: submission.clientMessageId,
      fence,
      state: 'rejected',
      ...words
    })
    return
  }
  const commit = await session.journal.write({
    kind: 'hold-unsent',
    fence,
    hold: {
      cause: 'chatClosed',
      select: { only: { clientMessageId: submission.clientMessageId, fence: submission.fence } },
      returned: words
    }
  })
  // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: hold-unsent returns the settled newest sequence or writer failure.
  const result = commit.value as JournalWriterSettled<number | null>
  if ('failure' in result) {
    throw restoreJournalSqlFailure(result.failure)
  }
}
