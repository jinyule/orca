import type Database from '../../sqlite/sync-database'

type Target = { sessionId: string; epoch: string }

/** Several dependency changes in one source unit share its next event position. */
export function invalidateJournalDomainQueue(
  db: Database.Database,
  target: Target,
  sequence?: number
): void {
  db.prepare(`UPDATE journal_chat_state SET queue_revision=MAX(queue_revision,COALESCE(?,last_sequence+1))
    WHERE session_id=? AND epoch=?`).run(sequence ?? null, target.sessionId, target.epoch)
}

export function readJournalDomainQueueRevision(db: Database.Database, sessionId: string) {
  const head = db
    .prepare(`SELECT epoch,queue_revision,
      COALESCE(json_extract(queue_latest_stop_json,'$.sequence'),0) AS stop_sequence,
      queue_resumed_sequence,queue_reopened_sequence
    FROM journal_chat_state WHERE session_id=? AND epoch IS NOT NULL`)
    .get(sessionId)
  if (!head) {
    throw new Error('queue revision targets a retired chat')
  }
  return {
    epoch: String(head.epoch),
    revision: Number(head.queue_revision),
    stopped:
      Number(head.stop_sequence ?? 0) >
      Math.max(Number(head.queue_resumed_sequence ?? 0), Number(head.queue_reopened_sequence ?? 0))
  }
}

export function readJournalDomainWaitingCardCount(
  db: Database.Database,
  sessionId: string,
  epoch: string
): number {
  const row = db
    .prepare(`SELECT COUNT(*) AS count FROM journal_queue_cards INDEXED BY journal_queue_order
      WHERE session_id=? AND epoch=? AND state IN ('waiting','returned') AND state='waiting'`)
    .get(sessionId, epoch)
  return Number(row?.count ?? 0)
}
