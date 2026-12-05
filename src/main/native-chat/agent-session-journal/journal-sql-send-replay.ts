import type Database from '../../sqlite/sync-database'
import { refuse } from '../../../shared/agent-session/failures/agent-session-wire-refusals'
import { journalDomainLinkedInputs } from './journal-domain-input-populations'
import { journalDomainQueueRow } from './journal-domain-queue-rows'
import { journalDomainSubmission } from './journal-domain-status-inputs'
import type { JournalSqlScope } from './journal-sql-scope'
import type { JournalSendAdmissionResult } from './journal-send-admission'

/** Returns a prior admission or idempotency refusal when `clientMessageId` already exists. */
export function replayJournalSqlSendAdmission(
  db: Database.Database,
  scope: JournalSqlScope,
  id: string,
  payloadFingerprint: string
): JournalSendAdmissionResult | null {
  const draft = journalDomainQueueRow(db, scope, id)?.card
  const consumed =
    draft?.state === 'dispatched' && draft.consumedAs !== null
      ? journalDomainSubmission(scope, draft.consumedAs)
      : undefined
  let handoff
  if (!draft) {
    for (const send of journalDomainLinkedInputs(scope, id)) {
      if (
        send.queuedMessageId === id &&
        (send.submittedSequence ?? 0) >= (handoff?.submittedSequence ?? 0)
      ) {
        handoff = send
      }
    }
  }
  if (draft || handoff) {
    return {
      kind: 'admitted',
      value:
        consumed || (!draft && handoff?.dispatchState !== 'rejected')
          ? { clientMessageId: id, submission: { ...(consumed ?? handoff!) } }
          : {
              clientMessageId: id,
              queued: draft
                ? { messageId: id, position: draft.position, state: draft.state }
                : { messageId: id, position: 0, state: 'withdrawn' }
            }
    }
  }
  const existing = journalDomainSubmission(scope, id)
  if (!existing) {
    return null
  }
  return existing.payloadFingerprint !== payloadFingerprint
    ? {
        kind: 'refused',
        refusal: refuse(
          'agent_session_operation_invalid',
          { reason: 'messageIdReused' },
          `Message id ${id} was already used for another send.`
        )
      }
    : { kind: 'admitted', value: { clientMessageId: id, submission: existing } }
}
