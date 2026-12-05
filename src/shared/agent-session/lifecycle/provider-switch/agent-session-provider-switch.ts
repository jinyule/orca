import type { AgentSessionAccountHome } from '../accounts/agent-session-account-home'
import { isAgentSessionProviderSwitchReleased } from './agent-session-provider-switch-release'
import { isAgentSessionAccountHome } from '../accounts/agent-session-account-home'
import {
  decodePersistedAgentSessionProviderHandleChain,
  type PersistedAgentSessionProviderHandleLink,
  type StructuredAgentId
} from '../provider-handles/agent-session-provider-handle'
import { isStructuredAgentId } from '../provider-handles/agent-session-provider-handle-encoding'
import {
  isAgentSessionProviderContextBoundary,
  type AgentSessionProviderContextBoundary
} from '../../conversation-context/agent-session-provider-context'

export const AGENT_SESSION_HARNESS_SWITCHED_PRESENTATION = 'harness-switched' as const

const MAX_OPTION_KEY_OR_VALUE = 512
const MAX_OPTIONS_COUNT = 32
const MAX_DIVIDER_ID_LENGTH = 256

export type AgentSessionJournalPosition = {
  epoch: string
  sequence: number
}

/** Records that this chat switched harnesses with prior history, so the next ordinary turn carries
 *  budgeted conversation context into the new harness until accepted. */
export type AgentSessionProviderHandoff = {
  fromProvider: StructuredAgentId
  toProvider: StructuredAgentId
  switchedAt: number
  /** Journal cursor at switch commit; guards against pre-switch acceptances clearing this handoff. */
  switchedAtPosition?: AgentSessionJournalPosition
  /** Deterministic clientMessageId of the inline divider written for this switch, tombstoned only
   *  when restore-previous returns to the original provider before any turn is accepted. */
  dividerItemId?: string
  /** Original provider's handle chain held until the target accepts a turn, so switching back
   *  before sending restores the native session without losing context or colliding. */
  previousHandleChain?: PersistedAgentSessionProviderHandleLink[]
  previousContextBoundary?: AgentSessionProviderContextBoundary
  /** Account home associated with `previousHandleChain`; prevents restoring onto a different account. */
  previousAccountHome?: AgentSessionAccountHome
  /** Operation ID of the `providerContextBoundary` minted by this switch; mismatch proves a newer `/clear`. */
  switchBoundaryOperationId?: string
  contextRequired: true
}

/** Public wire/composer summary of a picked harness switch; omits host accountHome paths. */
export type AgentSessionPendingProviderSwitchSummary = {
  agent: StructuredAgentId
  model?: string
  effort?: string
  fastMode?: string
  serviceTier?: string
}

/** Structured metadata on an inline harness-switched status row in the journal and transcript. */
export type AgentSessionHarnessSwitchRow = {
  fromAgent: StructuredAgentId
  toAgent: StructuredAgentId
  toModel?: string
}

export type AgentSessionProviderSwitchFields = {
  /** Pending conversation context handoff after switching harnesses with prior history. */
  providerHandoff?: AgentSessionProviderHandoff
}

function isProviderSwitchObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null
}

export function isAgentSessionOptions(value: unknown): value is Record<string, string> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    return false
  }
  const entries = Object.entries(value)
  return (
    entries.length <= MAX_OPTIONS_COUNT &&
    entries.every(
      ([k, v]) =>
        typeof k === 'string' &&
        k.length > 0 &&
        k.length <= MAX_OPTION_KEY_OR_VALUE &&
        typeof v === 'string' &&
        v.length > 0 &&
        v.length <= MAX_OPTION_KEY_OR_VALUE
    )
  )
}

export function isAgentSessionJournalPosition(
  position: unknown
): position is AgentSessionJournalPosition {
  if (!isProviderSwitchObject(position)) {
    return false
  }
  return (
    typeof position.epoch === 'string' &&
    position.epoch.length > 0 &&
    position.epoch.length <= MAX_DIVIDER_ID_LENGTH &&
    typeof position.sequence === 'number' &&
    Number.isSafeInteger(position.sequence) &&
    position.sequence >= 0
  )
}

/** The options a queued card's turn runs with. While picks apply, a pick's own options decide (an
 *  empty set: none). Otherwise the card's own, unless composed for another agent (`optionsAgent`).
 *  A legacy card without `optionsAgent` counts as the chat's agent. */
export function queuedCardTurnOptions<T extends Readonly<Record<string, string>>>(
  card: {
    readonly options?: T | null
    readonly optionsAgent?: string
    readonly targetSelection?: { readonly agent: string; readonly options?: T }
  },
  picksApply: boolean | undefined = isAgentSessionProviderSwitchReleased(),
  chat?: { readonly provider?: string }
): T | undefined {
  const pick = picksApply ? card.targetSelection : undefined
  if (pick?.options !== undefined) {
    return Object.keys(pick.options).length > 0 ? pick.options : undefined
  }
  const targetAgent = pick?.agent ?? chat?.provider
  if (
    !card.options ||
    (card.optionsAgent && targetAgent && card.optionsAgent !== targetAgent) ||
    (pick && chat?.provider && pick.agent !== chat.provider)
  ) {
    return undefined
  }
  return card.options
}

export function isAgentSessionProviderHandoff(
  handoff: unknown
): handoff is AgentSessionProviderHandoff {
  if (!isProviderSwitchObject(handoff)) {
    return false
  }
  return (
    isStructuredAgentId(handoff.fromProvider) &&
    isStructuredAgentId(handoff.toProvider) &&
    Number.isSafeInteger(handoff.switchedAt) &&
    handoff.contextRequired === true &&
    (handoff.switchedAtPosition === undefined ||
      isAgentSessionJournalPosition(handoff.switchedAtPosition)) &&
    (handoff.dividerItemId === undefined ||
      (typeof handoff.dividerItemId === 'string' &&
        handoff.dividerItemId.length > 0 &&
        handoff.dividerItemId.length <= MAX_DIVIDER_ID_LENGTH)) &&
    (handoff.previousHandleChain === undefined ||
      decodePersistedAgentSessionProviderHandleChain(handoff.previousHandleChain) !== null) &&
    (handoff.previousContextBoundary === undefined ||
      isAgentSessionProviderContextBoundary(handoff.previousContextBoundary)) &&
    (handoff.previousAccountHome === undefined ||
      isAgentSessionAccountHome(handoff.previousAccountHome)) &&
    (handoff.switchBoundaryOperationId === undefined ||
      (typeof handoff.switchBoundaryOperationId === 'string' &&
        handoff.switchBoundaryOperationId.length > 0 &&
        handoff.switchBoundaryOperationId.length <= MAX_DIVIDER_ID_LENGTH))
  )
}

export function hasValidOptionalProviderSwitchFields(record: {
  providerHandoff?: unknown
}): boolean {
  return (
    record.providerHandoff === undefined || isAgentSessionProviderHandoff(record.providerHandoff)
  )
}

export function isAgentSessionHarnessSwitchRow(row: unknown): row is AgentSessionHarnessSwitchRow {
  if (!isProviderSwitchObject(row)) {
    return false
  }
  return (
    isStructuredAgentId(row.fromAgent) &&
    isStructuredAgentId(row.toAgent) &&
    (row.toModel === undefined ||
      (typeof row.toModel === 'string' &&
        row.toModel.length > 0 &&
        row.toModel.length <= MAX_OPTION_KEY_OR_VALUE))
  )
}
