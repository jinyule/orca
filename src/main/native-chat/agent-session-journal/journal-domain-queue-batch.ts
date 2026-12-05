import type Database from '../../sqlite/sync-database'
import { isBotGroupMemberSession } from '../../../shared/bots/bot-group'
import {
  AgentSessionRefusalError,
  refuseUnclassified
} from '../../../shared/agent-session/failures/agent-session-wire-refusals'
import { agentSessionSendBodyFingerprint } from '../../../shared/agent-session/requests/structured-agent-session-send-mutation'
import { queueBatchCompatibility } from '../../../shared/agent-session/view/structured-agent-session-queue-batch'
import { queuedMessageShowsAsCard } from '../../../shared/agent-session/view/structured-agent-session-queued-cards'
import { queuedMessageIsWaitingAgentMail } from '../../../shared/agent-session/view/structured-agent-session-waiting-agent-mail'
import { journalDomainHeldMessageIds } from './journal-domain-edit-leases'
import { journalDomainInputEligibility } from './journal-domain-input-eligibility'
import {
  readJournalDomainLiveQueueRows,
  readJournalDomainQueuePauses
} from './journal-domain-queue-reads'
import { JournalSqlScope } from './journal-sql-scope'
import {
  insertJournalDomainQueueRow,
  replaceJournalDomainQueueRow
} from './journal-domain-queue-rows'
import { appendJournalSqlEvent } from './journal-sql-event-tail'
import { applyJournalDomainSubmission } from './journal-domain-submission-admission'
import type { JournalSubmissionInput } from './journal-store-contracts'
import type { JournalWriterOperation, JournalWriterTarget } from './journal-writer-command'
import type { JournalWriterHostFacts } from './journal-writer-host-facts'
import {
  queueBatchRevision,
  visibleResumableQueuePause
} from './queued-messages/queued-message-pause'
import {
  publishedQueuedBodyBytes,
  queuedMessagePublishedBytesRefusal
} from './queued-messages/queued-message-published-bytes'
import type { QueuedMessageRow } from './queued-messages/queued-message-table'
import { combinedQueueBatchBody, refuseJournalQueueBatch } from './journal-domain-queue-batch-body'

/** The displayed batch and current-work check share the submission transaction. */
export function admitJournalQueueBatch(
  db: Database.Database,
  target: JournalWriterTarget,
  operation: Extract<JournalWriterOperation, { kind: 'queue-batch' }>,
  facts: JournalWriterHostFacts,
  savedAt: number
) {
  const { batch } = operation
  if (facts.send?.handle !== target.ownerToken) {
    refuseJournalQueueBatch('changed')
  }
  if (isBotGroupMemberSession(target.sessionId)) {
    refuseJournalQueueBatch('separate')
  }
  const live = readJournalDomainLiveQueueRows(db, target)
  const liveCards = live.map(({ card, revision }) => ({ ...card, rowRevision: revision }))
  const pauses = readJournalDomainQueuePauses(db, target, facts.reopenFloor ?? null, live)
  if (batch.revision !== queueBatchRevision(target.epoch, liveCards, pauses)) {
    refuseJournalQueueBatch('changed')
  }
  const work = journalDomainInputEligibility(
    new JournalSqlScope(db, target.sessionId, target.epoch),
    facts.send
  )
  if (work.blocked || !work.record) {
    refuseJournalQueueBatch('unavailable')
  }
  if (work.prompts.length) {
    refuseJournalQueueBatch('prompt')
  }
  if (work.work.working() || work.activeTurnId || work.pending || work.handover.length) {
    refuseJournalQueueBatch('working')
  }

  const pause = visibleResumableQueuePause(pauses, liveCards)
  const paused = pause?.reason === 'stopped' || pause?.reason === 'failed'
  const requested = new Set(batch.messageIds)
  const rows = live.filter(({ card }) => {
    const message = {
      body: card.body,
      messageId: card.messageId,
      position: card.position,
      state: card.state === 'returned' ? ('returned' as const) : ('waiting' as const),
      ...(card.holdReason !== null && card.state === 'waiting' ? { paused: true as const } : {})
    }
    // Waiting mail is normally drawn in the transcript. If a client shows it as a card,
    // keep that member in the compatibility check so the entire request is refused.
    return (
      queuedMessageShowsAsCard(message, paused) &&
      (!queuedMessageIsWaitingAgentMail(message) || requested.has(card.messageId))
    )
  })
  if (
    rows.length < 2 ||
    rows.length !== batch.messageIds.length ||
    rows.some(({ card }, index) => card.messageId !== batch.messageIds[index])
  ) {
    refuseJournalQueueBatch('changed')
  }
  if (journalDomainHeldMessageIds(db, target, savedAt).length) {
    refuseJournalQueueBatch('editing')
  }
  const cards = rows.map(({ card }) => card)
  if (operation.picksApply && operation.readableAgents !== undefined) {
    const allowed = new Set(operation.readableAgents)
    for (const card of cards) {
      const agent = card.targetSelection?.agent
      if (agent && !allowed.has(agent)) {
        throw new AgentSessionRefusalError(
          refuseUnclassified(
            'agent_session_operation_invalid',
            `This device can't use ${agent}. Send this message from a device that can.`
          )
        )
      }
    }
  }
  const compatible = queueBatchCompatibility(
    cards,
    work.record.provider,
    operation.picksApply === true
  )
  if (compatible.block) {
    refuseJournalQueueBatch(compatible.block)
  }
  const rowById = new Map(rows.map((row) => [row.card.messageId, row]))
  const otherBytes = live.reduce(
    (total, { card }) =>
      requested.has(card.messageId) || (card.state !== 'waiting' && card.state !== 'returned')
        ? total
        : total + publishedQueuedBodyBytes(card.body),
    0
  )
  return {
    provider: work.record.provider,
    otherBytes,
    runs: compatible.runs.map((run) => ({
      cards: run.cards,
      rows: run.cards.map((card) => rowById.get(card.messageId)!),
      options: run.options,
      ...(operation.picksApply && run.targetSelection
        ? { targetSelection: run.targetSelection }
        : {})
    }))
  }
}

export function applyJournalDomainQueueBatch(
  db: Database.Database,
  stateDirectory: string,
  target: JournalWriterTarget,
  operation: Extract<JournalWriterOperation, { kind: 'queue-batch' }>,
  facts: JournalWriterHostFacts,
  savedAt: number
) {
  const { clientMessageId, fence } = operation
  const { provider, otherBytes, runs } = admitJournalQueueBatch(
    db,
    target,
    operation,
    facts,
    savedAt
  )
  const firstRun = runs[0]
  if (!firstRun) {
    throw new Error('queue batch produced no submissions')
  }
  // Prepare subsequent agent-split runs as waiting cards BEFORE Run 0's submission so the final
  // coordinate/cursor stays Run 0's submission row and Run 0 failure never exposes later runs.
  const preparedRuns = runs.slice(1).map((run) => ({
    run,
    body: run.rows.length === 1 ? run.cards[0]!.body : combinedQueueBatchBody(run.cards)
  }))
  if (preparedRuns.length > 0) {
    const remainingBytes = preparedRuns.reduce(
      (total, entry) => total + publishedQueuedBodyBytes(entry.body),
      otherBytes
    )
    if (queuedMessagePublishedBytesRefusal(remainingBytes, true)) {
      refuseJournalQueueBatch('limits')
    }
  }
  const changedCards: QueuedMessageRow[] = []
  for (let offset = 0; offset < preparedRuns.length; offset++) {
    const { run, body } = preparedRuns[offset]!
    const index = offset + 1
    if (run.rows.length === 1) {
      const row = run.rows[0]!
      if (row.card.state !== 'waiting' || row.card.holdReason !== null) {
        const resumed: QueuedMessageRow = {
          ...row.card,
          state: 'waiting',
          holdReason: null,
          returnedReason: null,
          returnedRejection: null,
          consumedAs: null
        }
        replaceJournalDomainQueueRow(db, target, row, resumed)
        changedCards.push(resumed)
      }
      continue
    }
    for (const row of run.rows) {
      const withdrawn: QueuedMessageRow = {
        ...row.card,
        state: 'withdrawn',
        holdReason: null,
        returnedReason: null,
        returnedRejection: null
      }
      replaceJournalDomainQueueRow(db, target, row, withdrawn)
      changedCards.push(withdrawn)
    }
    const combinedCard: QueuedMessageRow = {
      messageId: `${clientMessageId}:split:${index}`,
      body,
      position: run.rows[0]!.card.position,
      fingerprint: agentSessionSendBodyFingerprint(target.sessionId, body),
      state: 'waiting',
      holdReason: null,
      returnedReason: null,
      returnedRejection: null,
      consumedAs: null,
      queuedAt: run.rows[0]!.card.queuedAt,
      deliveryMode: 'queue',
      unattended: false,
      ...(run.options ? { options: run.options } : {}),
      optionsAgent: run.targetSelection?.agent ?? provider,
      ...(run.targetSelection ? { targetSelection: run.targetSelection } : {})
    }
    insertJournalDomainQueueRow(db, target, combinedCard)
    changedCards.push(combinedCard)
  }
  if (changedCards.length > 0) {
    const head = db
      .prepare('SELECT last_sequence FROM journal_chat_state WHERE session_id=? AND epoch=?')
      .get(target.sessionId, target.epoch)
    if (!head) {
      throw new Error('queue batch targets a retired chat epoch')
    }
    appendJournalSqlEvent(
      db,
      target,
      Number(head.last_sequence) + 1,
      savedAt,
      { items: [], submissions: [], cards: changedCards.map((card) => card.messageId) },
      { fence, observedAt: savedAt }
    )
  }
  const firstSingle = firstRun.rows.length === 1
  const firstBody = firstSingle ? firstRun.cards[0]!.body : combinedQueueBatchBody(firstRun.cards)
  const firstInput: JournalSubmissionInput = {
    clientMessageId,
    fence,
    origin: 'client',
    handoverRecorded: true,
    queuedMessageId: firstSingle ? firstRun.cards[0]!.messageId : `queue-batch:${clientMessageId}`,
    body: firstBody,
    payloadFingerprint: firstSingle
      ? firstRun.cards[0]!.fingerprint
      : agentSessionSendBodyFingerprint(target.sessionId, firstBody),
    ...(firstRun.options
      ? { options: firstRun.options, optionsAgent: firstRun.targetSelection?.agent ?? provider }
      : {}),
    ...(firstRun.targetSelection ? { targetSelection: firstRun.targetSelection } : {})
  }
  const committed = applyJournalDomainSubmission(
    db,
    stateDirectory,
    target,
    firstSingle
      ? {
          kind: 'submission',
          input: firstInput,
          consume: {
            messageId: firstRun.cards[0]!.messageId,
            expect: firstRun.cards[0]!.state === 'returned' ? 'returned' : 'waiting'
          }
        }
      : { kind: 'submission', input: firstInput },
    facts,
    savedAt,
    firstSingle ? undefined : firstRun.rows
  )
  if (changedCards.length > 0) {
    committed.cards.unshift(...changedCards)
  }
  return committed
}
