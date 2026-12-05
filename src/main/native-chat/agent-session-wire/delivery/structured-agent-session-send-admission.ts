import type { AgentJournalMessageItem } from '../../../../shared/agent-session/journal/agent-session-journal-types'
import type { AgentSessionSendResult } from '../../../../shared/agent-session/agent-session-wire'
import type { StructuredAgentId } from '../../../../shared/agent-session/lifecycle/provider-handles/agent-session-provider-handle'
import {
  USER_MESSAGE_SOURCE,
  AGENT_MESSAGE_SOURCE
} from '../../../../shared/agent-session/journal/agent-session-message-source'
import { agentSessionSendBodyFingerprint } from '../../../../shared/agent-session/requests/structured-agent-session-send-mutation'
import type { StructuredAgentSessionTargetSelection } from '../../../../shared/agent-session/requests/structured-agent-session-send-mutation'
import { copyJournalCurrentWorkAuthority } from '../../agent-session-journal/journal-observer-read'
import type {
  JournalContinuationLaunch,
  JournalSendAdmissionResult
} from '../../agent-session-journal/journal-send-admission'
import { captureHostStructuredAgentSessionWork } from '../observations/structured-agent-session-read-work'
import type { StructuredAgentSessionMutationContext } from '../operations/structured-agent-session-mutation-context'
import {
  type AgentSessionTurnContext,
  type TurnOutcome,
  agentSessionAdmissionWriteRefusal
} from '../operations/structured-agent-session-turns'
import { captureStructuredExecutionOptions } from '../options/structured-agent-session-execution-options'
import {
  filterSupportedSwitchOptions,
  queuedPickApprovalRefusal
} from '../operations/structured-agent-session-provider-handoff'
import { refuse } from '../../../../shared/agent-session/failures/agent-session-wire-refusals'
import { isAgentSessionProviderSwitchReleased } from '../../../../shared/agent-session/lifecycle/provider-switch/agent-session-provider-switch-release'

export type StructuredSendAdmissionParams = {
  envelope: { clientOperationId: string; expectedRuntimeFence?: number | null }
  body: AgentJournalMessageItem
  delivery?: 'queue-if-active'
  queuedImageCards?: boolean
  options?: Readonly<Record<string, string>>
  selection?: Readonly<Record<string, string>>
  optionsAgent?: StructuredAgentId
  targetSelection?: StructuredAgentSessionTargetSelection
  userSend?: true
  personsMessage?: true
  usageLimitContinuationOfTurnItemId?: string
  failedTurnContinuationOfTurnItemId?: string
  usageLimitContinuation?: { turnItemId: string; resetsAt: number; resetFromSwitch: true }
  expectedContinuationLaunch?: JournalContinuationLaunch
  expectedEpoch?: string
  /** Asked inside the admission write, right before it commits; a throw refuses the send as itself. */
  admitting?: () => void
}

export type StructuredSendHostParams = Pick<
  StructuredSendAdmissionParams,
  | 'expectedContinuationLaunch'
  | 'expectedEpoch'
  | 'admitting'
  | 'failedTurnContinuationOfTurnItemId'
>

type SendContext = Pick<
  AgentSessionTurnContext,
  | 'sessionId'
  | 'logger'
  | 'journal'
  | 'fence'
  | 'operationReceipt'
  | 'agents'
  | 'agent'
  | 'persistedOptions'
  | 'currentWork'
>

/** Capture only live host authority; the writer decides and persists queue or immediate admission. */
export async function admitStructuredAgentSessionSend(
  context: StructuredAgentSessionMutationContext,
  ctx: SendContext,
  params: StructuredSendAdmissionParams,
  queueOnly?: false
): Promise<TurnOutcome<AgentSessionSendResult>>
export async function admitStructuredAgentSessionSend(
  context: StructuredAgentSessionMutationContext,
  ctx: SendContext,
  params: StructuredSendAdmissionParams,
  queueOnly: true
): Promise<TurnOutcome<AgentSessionSendResult> | null>
export async function admitStructuredAgentSessionSend(
  context: StructuredAgentSessionMutationContext,
  ctx: SendContext,
  params: StructuredSendAdmissionParams,
  queueOnly = false
): Promise<TurnOutcome<AgentSessionSendResult> | null> {
  const record = context.deps.store.getRecord?.(ctx.sessionId)
  let targetSelection = params.targetSelection
  if (
    targetSelection &&
    !(context.deps.isProviderSwitchReleased?.() ?? isAgentSessionProviderSwitchReleased())
  ) {
    ctx.logger.warn('dropping send target selection while provider switching is disabled', {
      scope: 'send-target-selection',
      sessionId: ctx.sessionId,
      agent: targetSelection.agent
    })
    targetSelection = undefined
  }
  const picksOtherAgent = Boolean(
    targetSelection && record && targetSelection.agent !== record.provider
  )
  // Refused now, with a reason the composer words, rather than as a card that can never send.
  const approvalRefusal =
    picksOtherAgent && targetSelection && record
      ? queuedPickApprovalRefusal(targetSelection.agent, record)
      : undefined
  if (approvalRefusal) {
    return {
      ok: false as const,
      refusal: refuse(
        'agent_session_operation_invalid',
        { reason: 'pickDropsApprovals' },
        approvalRefusal
      )
    }
  }
  const staleOptionsAgent = Boolean(
    params.optionsAgent && record && params.optionsAgent !== record.provider
  )
  const switchFence = record?.providerContextBoundary?.operationId?.startsWith('switch:')
    ? record.providerContextBoundary.afterFence
    : undefined
  const staleSwitchFence = Boolean(
    switchFence !== undefined &&
    params.envelope.expectedRuntimeFence !== undefined &&
    params.envelope.expectedRuntimeFence !== null &&
    params.envelope.expectedRuntimeFence < switchFence
  )
  // The card keeps the options it was composed with, as before picks, so turning switching off
  // runs it unchanged. A pick carries its own, kept for its agent; empty means none of the outgoing.
  if (targetSelection && (targetSelection.options || targetSelection.agent !== record?.provider)) {
    targetSelection = {
      ...targetSelection,
      options:
        filterSupportedSwitchOptions(ctx.agents, targetSelection.agent, targetSelection.options) ??
        {}
    }
  }
  // Never bake the outgoing harness's model/effort onto a send composed for a different harness.
  const captured =
    staleOptionsAgent || staleSwitchFence
      ? { options: undefined }
      : captureStructuredExecutionOptions(ctx, params.options, params.selection)
  if ('refusal' in captured) {
    return { ok: false as const, refusal: captured.refusal }
  }
  const session = context.sessions.get(ctx.sessionId)
  const checkSwitchWorkOwed = async (): Promise<boolean> => {
    const busyNow = Boolean(
      context.startFlights?.get(ctx.sessionId) ||
      session?.child?.phase === 'starting' ||
      session?.child?.close ||
      context.childWorkOpen(ctx.sessionId) ||
      context.deps.adapter.holdsDispatch?.(ctx.sessionId) === true ||
      (session?.child?.heldSends?.()?.size ?? 0) > 0
    )
    if (busyNow || (await ctx.currentWork?.())?.working() === true) {
      return busyNow
    }
    return (
      (await context.readStopping(ctx.sessionId)) ||
      Boolean(record && context.deps.hasOpenDispatch?.(record))
    )
  }
  // When an unpaused waiting card exists, try queue-only admission first (zero work/stopping/custody probes).
  // Skip the fast path when Stop paused the queue so stopped queues never scan twice.
  const tryQueueBehindWaiting =
    picksOtherAgent &&
    !queueOnly &&
    !ctx.journal.queuedMessages.isStopped() &&
    (ctx.journal.queuedMessages.waitingCount() ?? 0) > 0
  let queueIfOwed = false
  if (picksOtherAgent && !queueOnly && !tryQueueBehindWaiting) {
    queueIfOwed = await checkSwitchWorkOwed()
  }
  const fromPerson = params.userSend === true || params.personsMessage === true
  const source = fromPerson
    ? USER_MESSAGE_SOURCE
    : params.body.from
      ? AGENT_MESSAGE_SOURCE
      : undefined
  let refused: { error: unknown } | undefined
  let admittedNotified = false
  const writeAdmission = async (mode: { queueOnly: boolean; queueIfOwed: boolean }) => {
    const commit = await ctx.journal.write(
      {
        kind: 'send-admission',
        input: {
          clientMessageId: params.envelope.clientOperationId,
          body: params.body,
          payloadFingerprint: agentSessionSendBodyFingerprint(ctx.sessionId, params.body),
          fence: ctx.fence,
          handoverRecorded: true,
          origin: params.userSend ? 'client' : 'host',
          ...(params.usageLimitContinuation
            ? { usageLimitContinuation: params.usageLimitContinuation }
            : {}),
          ...(source ? { source } : {}),
          options: captured.options,
          ...(record ? { optionsAgent: record.provider } : {}),
          ...(targetSelection ? { targetSelection } : {})
        },
        fromPerson,
        fromAgent: !fromPerson && params.body.from !== undefined,
        // Never steer a message meant for another agent into the running turn.
        deliveryMode: picksOtherAgent || params.delivery === 'queue-if-active' ? 'queue' : 'steer',
        ...(mode.queueIfOwed ? { queueIfOwed: true as const } : {}),
        ...(mode.queueOnly ? { queueOnly: true } : {}),
        ...(params.usageLimitContinuationOfTurnItemId !== undefined
          ? { continuationOfTurnItemId: params.usageLimitContinuationOfTurnItemId }
          : params.failedTurnContinuationOfTurnItemId !== undefined
            ? {
                continuationOfTurnItemId: params.failedTurnContinuationOfTurnItemId,
                continuationMode: 'failed-turn' as const
              }
            : {}),
        ...(params.expectedContinuationLaunch
          ? { expectedContinuationLaunch: params.expectedContinuationLaunch }
          : {}),
        ...(params.expectedEpoch !== undefined ? { expectedEpoch: params.expectedEpoch } : {})
      },
      () => {
        try {
          if (!admittedNotified) {
            admittedNotified = true
            params.admitting?.()
          }
        } catch (error) {
          refused = { error }
          throw error
        }
        return {
          facts: {
            send: copyJournalCurrentWorkAuthority(
              captureHostStructuredAgentSessionWork(
                { store: context.deps.store, sessions: context.sessions },
                ctx.sessionId,
                ctx.journal
              )
            )
          },
          custody: (sender) =>
            context.deps.queuedAgentMessageOwed?.(ctx.sessionId, sender) ?? 'owed',
          ...(ctx.operationReceipt ? { receipt: ctx.operationReceipt } : {})
        }
      }
    )
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: this named command returns its admission result.
    return commit.value as JournalSendAdmissionResult
  }
  try {
    let result = await writeAdmission({
      queueOnly: queueOnly || tryQueueBehindWaiting,
      queueIfOwed
    })
    if (result.kind === 'immediate' && tryQueueBehindWaiting) {
      queueIfOwed = await checkSwitchWorkOwed()
      result = await writeAdmission({ queueOnly: false, queueIfOwed })
    }
    if (result.kind === 'immediate') {
      if (!queueOnly) {
        throw new Error('send admission did not accept the message')
      }
      return null
    }
    if (result.kind === 'refused') {
      return { ok: false as const, refusal: result.refusal }
    }
    if (result.kind !== 'admitted') {
      throw new Error('send admission left mail custody unanswered')
    }
    return { ok: true as const, value: result.value }
  } catch (error) {
    if (refused) {
      throw refused.error
    }
    return agentSessionAdmissionWriteRefusal(ctx, error)
  }
}

/** Commands share the queue decision, then execute their own immediate operation. */
export function maybeQueueStructuredAgentSessionSend(
  context: StructuredAgentSessionMutationContext,
  ctx: SendContext,
  params: StructuredSendAdmissionParams
) {
  return admitStructuredAgentSessionSend(context, ctx, params, true)
}
