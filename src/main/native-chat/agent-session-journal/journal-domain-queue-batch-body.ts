import type Database from '../../sqlite/sync-database'
import { typedOnAnotherDevice } from '../../bots/bot-typed-in-orca'
import {
  personTypistOf,
  typistOtherThanViewer
} from '../../../shared/agent-session/journal/agent-journal-typed-by'
import type { AgentJournalMessageItem } from '../../../shared/agent-session/journal/agent-session-journal-types'
import {
  AgentSessionRefusalError,
  refuseUnclassified
} from '../../../shared/agent-session/failures/agent-session-wire-refusals'
import {
  QUEUE_BATCH_BLOCK_COPY,
  type AgentSessionQueueBatchBlock
} from '../../../shared/agent-session/requests/agent-session-queued-message-wire'
import { SendBody } from '../../../shared/rpc-contract/structured-agent-session/structured-agent-session-message-params'
import { insertJournalDomainQueueRow } from './journal-domain-queue-rows'
import type { JournalDomainSubmissionTarget } from './journal-domain-submission-records'
import type { JournalSubmissionInput } from './journal-store-contracts'
import type { QueuedMessageRow } from './queued-messages/queued-message-table'

export function refuseJournalQueueBatch(block: AgentSessionQueueBatchBlock): never {
  throw new AgentSessionRefusalError(
    refuseUnclassified('agent_session_operation_invalid', QUEUE_BATCH_BLOCK_COPY[block])
  )
}

/** Older hosts can return one card. Keep the complete prompt available to their settlement path. */
export function retainQueueBatchFallback(
  db: Database.Database,
  target: JournalDomainSubmissionTarget,
  input: JournalSubmissionInput,
  familyId: string,
  first: QueuedMessageRow
): void {
  insertJournalDomainQueueRow(db, target, {
    ...first,
    messageId: familyId,
    body: input.body,
    fingerprint: input.payloadFingerprint,
    state: 'dispatched',
    consumedAs: input.clientMessageId,
    recovers: input.clientMessageId,
    deliveryMode: 'queue'
  })
}

export function combinedQueueBatchBody(
  cards: readonly QueuedMessageRow[]
): AgentJournalMessageItem {
  const blocks: AgentJournalMessageItem['blocks'] = []
  const skills: NonNullable<AgentJournalMessageItem['skills']> = []
  let text: string[] = []
  const flushText = () => {
    if (text.length) {
      blocks.push({ type: 'text', text: text.join('') })
      text = []
    }
  }
  for (const [index, { body }] of cards.entries()) {
    const typist = typistOtherThanViewer(personTypistOf(body.typedBy), undefined)?.name.replace(
      /[\r\n]+/g,
      ' '
    )
    text.push(
      `${index ? '\n\n---\n\n' : ''}Queued #${index + 1}${typist ? ` (from ${typist})` : ''}\n\n`
    )
    let adjacentText = false
    for (const block of body.blocks) {
      if (block.type === 'text') {
        if (block.text.length > 0) {
          if (adjacentText) {
            text.push('\n')
          }
          text.push(block.text)
          adjacentText = true
        }
      } else {
        flushText()
        blocks.push(block)
        adjacentText = false
      }
    }
    if (body.skills) {
      skills.push(...body.skills)
    }
  }
  flushText()
  const parsed = SendBody.safeParse({
    kind: 'message',
    role: 'user',
    blocks,
    ...(skills.length ? { skills } : {})
  })
  if (!parsed.success) {
    refuseJournalQueueBatch('limits')
  }
  const typedBy =
    cards.find(typedOnAnotherDevice)?.body.typedBy ??
    cards.find(({ body }) => body.typedBy?.by === 'agent')?.body.typedBy
  // The heading labels each author. Retain the restrictive device stamp for authorization.
  return {
    ...parsed.data,
    ...(typedBy
      ? {
          typedBy:
            typedBy.by === 'device'
              ? { by: 'device', deviceId: typedBy.deviceId, own: typedBy.own }
              : typedBy
        }
      : {})
  }
}
