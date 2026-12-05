// Fleet-scale stall fix (#51980): workspaceMadeForWorker previously scanned all worker_dispatches rows with
// json_valid/json_extract on the Electron main thread. Guards that both branches seek via index.
import { afterEach, describe, expect, it, vi } from 'vitest'
import { OrchestrationDb } from '../orchestration-db'
import {
  WORKSPACE_MADE_FOR_WORKER_SQL,
  workspaceMadeForWorker
} from '../../../rpc/methods/orchestration/worker/release/chat-worker-release-sleep'
import {
  ACTIVE_WORKER_WORKTREE_USES_SQL,
  readActiveWorkerWorktreeUseRows
} from './worker-created-worktrees'
import { refuseRemovalWithLiveChildWorkers } from '../../../workspaces/removal/live-child-worker-refusal'
import type { RuntimeStore } from '../../../construction/runtime-store-contract'
import type { WorktreeLineage } from '../../../../../shared/worktree/lineage-types'

function planDetails(db: OrchestrationDb, sql: string, ...params: string[]): string[] {
  return db.db
    .prepare(`EXPLAIN QUERY PLAN ${sql}`)
    .all(...params)
    .map((row) => String(row.detail ?? ''))
}

describe('worker_dispatches worktree lookup performance contract', () => {
  const dbs: OrchestrationDb[] = []
  afterEach(() => dbs.splice(0).forEach((db) => db.close()))

  it('seeks worker_dispatches and remote_dispatch_attachments by worktree index without table scans', () => {
    const db = new OrchestrationDb(':memory:')
    dbs.push(db)

    const insertWorker = db.db.prepare(
      `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, effects, start_options)
       VALUES (?, 'succeeded', ?, ?, ?)`
    )
    const run = db.createRun({
      objective: 'perf-fixture',
      coordinatorHandle: 'coord',
      coordinatorPaneKey: null
    })
    for (let i = 0; i < 100; i += 1) {
      const wtId = `repo::/wt/${i}`
      const effects = JSON.stringify([{ kind: 'worktree', id: wtId, action: 'created_child' }])
      if (i % 2 === 0) {
        insertWorker.run(`ctx_${i}`, wtId, effects, '{}')
      } else {
        insertWorker.run(`ctx_${i}`, null, effects, JSON.stringify({ resolvedWorktreeId: wtId }))
      }
    }
    const targetTask = db.createTask({ runId: run.id, spec: 'owned' })
    const targetDispatch = db.createDispatchContext({
      taskId: targetTask.id,
      assigneeHandle: 'worker-1',
      creator: { kind: 'system' },
      maxDepth: 4
    })
    const targetWt = 'repo::/wt/target'
    insertWorker.run(
      targetDispatch.id,
      null,
      JSON.stringify([{ kind: 'worktree', id: targetWt, action: 'created_child' }]),
      JSON.stringify({ resolvedWorktreeId: targetWt })
    )

    const details = planDetails(db, WORKSPACE_MADE_FOR_WORKER_SQL, targetWt, targetWt)

    expect(details).toContain(
      'SEARCH worker_dispatches USING INDEX idx_worker_dispatches_worktree (<expr>=?)'
    )
    expect(details).toContain(
      'SEARCH remote_dispatch_attachments USING INDEX idx_remote_dispatch_attachments_worktree (worktree_id=?)'
    )
    expect(details.some((line) => line.startsWith('SCAN '))).toBe(false)

    // Correctness control: matches resolvedWorktreeId fallback and rejects shared worktrees.
    expect(workspaceMadeForWorker(db, targetDispatch.id, targetWt)).toBe(true)
    insertWorker.run('ctx_other', targetWt, '[]', '{}')
    expect(workspaceMadeForWorker(db, targetDispatch.id, targetWt)).toBe(false)
  })

  it('uses active partial indexes without scanning settled child history and bounds metadata fallback scans', async () => {
    const db = new OrchestrationDb(':memory:')
    dbs.push(db)

    const targetChild = 'repo::C:/LongLivedChild'
    const insertSettled = db.db.prepare(
      `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle, effects)
       VALUES (?, 'succeeded', ?, ?, ?)`
    )
    db.db.exec('BEGIN')
    for (let i = 0; i < 2000; i += 1) {
      insertSettled.run(`settled_${i}`, targetChild, `term_old_${i}`, 'x'.repeat(256))
    }
    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('active_1', 'ready', ?, 'term_live_1')`
      )
      .run('repo::c:/longlivedchild')
    db.db.exec('COMMIT')

    const details = planDetails(db, ACTIVE_WORKER_WORKTREE_USES_SQL)
    expect(details.some((line) => line.includes('idx_worker_dispatches_recoverable'))).toBe(true)
    expect(
      details.some((line) => line.includes('idx_remote_dispatch_attachments_active_pane'))
    ).toBe(true)
    expect(readActiveWorkerWorktreeUseRows(db, [targetChild])).toEqual([
      {
        dispatch_id: 'active_1',
        state: 'ready',
        terminal_handle: 'term_live_1',
        worktree_id: 'repo::c:/longlivedchild'
      }
    ])

    // Unrelated SSH lineage entries must trigger zero whole-metadata projections on a childless local removal.
    const lineage: Record<string, WorktreeLineage> = {}
    for (let i = 0; i < 750; i += 1) {
      lineage[`ssh-repo::/child/${i}`] = {
        worktreeId: `ssh-repo::/child/${i}`,
        worktreeInstanceId: `inst-child-${i}`,
        parentWorktreeId: `ssh-repo::/parent/${i}`,
        parentWorktreeInstanceId: `inst-parent-${i}`,
        origin: 'orchestration',
        capture: { source: 'orchestration-context', confidence: 'explicit' },
        createdAt: 1
      }
    }
    const getAllWorktreeMetaForHost = vi.fn(() => ({}))
    const getAllWorktreeLineage = vi.fn(() => lineage)
    const getAllWorkspaceLineage = vi.fn(() => ({}))
    // oxlint-disable-next-line typescript/consistent-type-assertions -- SAFETY: guard reads only these store members.
    const store = {
      getRepos: () => [],
      getAllWorktreeLineage,
      getAllWorkspaceLineage,
      peekWorktreeMetaForHost: (id: string) => ({ instanceId: `inst-${id}` }),
      getAllWorktreeMetaForHost
    } as unknown as RuntimeStore

    const approvedNestedWorktrees = Array.from({ length: 75 }, (_, i) => ({
      path: `/target/nested-${i}`
    }))
    await refuseRemovalWithLiveChildWorkers({ getExistingOrchestrationDb: () => db }, store, {
      kind: 'worktree',
      selector: 'id:local-repo::/target',
      hostId: 'local',
      approvedNestedWorktrees
    })
    expect(getAllWorktreeMetaForHost).toHaveBeenCalledTimes(0)
    expect(getAllWorktreeLineage).toHaveBeenCalledTimes(1)
    expect(getAllWorkspaceLineage).toHaveBeenCalledTimes(1)
  })
})
