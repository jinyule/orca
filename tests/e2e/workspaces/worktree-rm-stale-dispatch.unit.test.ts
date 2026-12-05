import { execFileSync } from 'node:child_process'
import { existsSync } from 'node:fs'
import { mkdir, mkdtemp, realpath } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, expect, it, vi } from 'vitest'
import { dispatch } from '../../../src/cli/dispatch/dispatch'
import { RuntimeClient } from '../../../src/cli/runtime/client'
import { RuntimeClientError } from '../../../src/cli/runtime/connection/types'
import { removeTree } from '../../../src/shared/file-write/windows-transient-lock-removal'
import { hostWorktreeTarget } from '../../../src/shared/worktree/host-qualified-identity'
import { composeWorktreeId } from '../../../src/shared/worktree/id'
import {
  closeTestStores,
  createStore,
  makeRepo,
  testState
} from '../../../src/main/persistence/persistence-test-harness'
import { LocalPtyProvider } from '../../../src/main/providers/local-pty/local-pty-provider'
import { OrcaRuntimeService } from '../../../src/main/runtime/orca-runtime'
import { OrchestrationDb } from '../../../src/main/runtime/orchestration/db/orchestration-db'
import { RpcDispatcher } from '../../../src/main/runtime/rpc/dispatcher'
import { WORKTREE_METHODS } from '../../../src/main/runtime/rpc/methods/workspaces/worktree'
import { installRealWorkerThreadChildProcesses } from '../../../src/main/worker-thread-child-process/worker-thread-child-process-real.test-fixtures'
import { loadWorktreeRemovalRecordsForStore } from '../../../src/main/workspaces/removal/worktree-removal-records-load'
import { closeWorktreeRemovalRecords } from '../../../src/main/workspaces/removal/worktree-removal-table'

installRealWorkerThreadChildProcesses()

afterEach(async () => {
  vi.restoreAllMocks()
  vi.unstubAllEnvs()
  await closeWorktreeRemovalRecords()
  await closeTestStores()
  await removeTree(testState.dir)
})

async function setupRepoFixture() {
  vi.stubEnv('ORCA_TERMINAL_HANDLE', '')
  vi.stubEnv('ORCA_PANE_KEY', '')
  vi.stubEnv('ORCA_SESSION_ID', '')

  testState.dir = await realpath(await mkdtemp(join(tmpdir(), 'orca-stale-dispatch-rm-')))
  const repoPath = join(testState.dir, 'repo')
  await mkdir(repoPath)
  const git = (...args: string[]): void => {
    execFileSync('git', args, { cwd: repoPath, windowsHide: true })
  }
  git('init', '-q')
  git('-c', 'user.name=T', '-c', 'user.email=t@e.invalid', 'commit', '--allow-empty', '-qm', 'seed')

  const store = createStore()
  await loadWorktreeRemovalRecordsForStore(store)
  const repo = makeRepo({ id: 'repo', path: repoPath })
  store.addRepo(repo)

  const db = new OrchestrationDb(':memory:')
  const provider = new LocalPtyProvider()
  const runtime = new OrcaRuntimeService(store, undefined, { getLocalProvider: () => provider })
  runtime.setOrchestrationDb(db)

  const rpc = new RpcDispatcher({ runtime, methods: WORKTREE_METHODS })
  const client = new RuntimeClient(testState.dir, undefined, null, 'test-host', 'orca')
  vi.spyOn(client, 'call').mockImplementation(async (method, params, options) => {
    const status = runtime.getStatus()
    if (method === 'status.get') {
      return {
        id: method,
        ok: true,
        result: status,
        _meta: { runtimeId: runtime.getRuntimeId() }
      }
    }
    const selection = options?.requestSelection
    const request = selection?.paramsForStatus(status) ?? params
    selection?.onDispatch?.()
    const reply = await rpc.dispatch({
      id: method,
      authToken: 'test',
      method,
      params: request
    })
    if (!reply.ok) {
      throw new RuntimeClientError(reply.error.code, reply.error.message, reply.error.data)
    }
    return reply
  })

  const addWorktree = (name: string) => {
    const path = join(testState.dir, name)
    git('worktree', 'add', '-qb', name, path)
    const id = composeWorktreeId(repo.id, path)
    store.setWorktreeMeta(hostWorktreeTarget({ id, hostId: 'local' }), {
      instanceId: name
    })
    return { id, path }
  }

  return { repoPath, store, db, runtime, client, addWorktree }
}

function linkChildWorktree(
  store: ReturnType<typeof createStore>,
  parent: { id: string; instanceId: string },
  child: { id: string; instanceId: string }
) {
  store.setWorktreeLineage(hostWorktreeTarget({ id: child.id, hostId: 'local' }), {
    worktreeId: child.id,
    worktreeInstanceId: child.instanceId,
    parentWorktreeId: parent.id,
    parentWorktreeInstanceId: parent.instanceId,
    origin: 'orchestration',
    capture: { source: 'orchestration-context', confidence: 'explicit' },
    createdAt: 1
  })
}

it('removes a worktree without --force when a stale context-only dispatch record exists', async () => {
  const { repoPath, db, client, addWorktree } = await setupRepoFixture()
  try {
    const target = addWorktree('target')
    db.db
      .prepare(
        `INSERT INTO dispatch_contexts (id, task_id, status, assignee_handle)
         VALUES ('stale-ctx', 'task-stale', 'dispatched', 'stale-terminal')`
      )
      .run()

    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${target.id}`],
        ['force', false]
      ]),
      json: true
    })

    const output = JSON.parse(String(log.mock.calls.at(-1)?.[0]))
    expect(output.result.removed).toBe(true)
    expect(existsSync(target.path)).toBe(false)
  } finally {
    db.close()
  }
})

it('removes a parent when its child has an unsettled dispatch row whose handle is not live', async () => {
  const { repoPath, store, db, client, addWorktree } = await setupRepoFixture()
  try {
    const parent = addWorktree('parent')
    const child = addWorktree('child')
    linkChildWorktree(
      store,
      { id: parent.id, instanceId: 'parent' },
      { id: child.id, instanceId: 'child' }
    )

    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('stale-worker', 'ready', ?, 'term_dead_handle')`
      )
      .run(child.id)

    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${parent.id}`],
        ['force', false]
      ]),
      json: true
    })

    const output = JSON.parse(String(log.mock.calls.at(-1)?.[0]))
    expect(output.result.removed).toBe(true)
    expect(existsSync(parent.path)).toBe(false)
  } finally {
    db.close()
  }
})

it('refuses removing a parent even with --force while a child runs a live worker handle', async () => {
  const { repoPath, store, db, runtime, client, addWorktree } = await setupRepoFixture()
  try {
    const parent = addWorktree('parent')
    const child = addWorktree('child')
    linkChildWorktree(
      store,
      { id: parent.id, instanceId: 'parent' },
      { id: child.id, instanceId: 'child' }
    )

    runtime.registerPty('pty-live-child', child.id)
    const listed = await runtime.listTerminals(`id:${child.id}`, 10)
    const liveHandle = listed.terminals[0]?.handle
    expect(liveHandle).toEqual(expect.any(String))

    db.db
      .prepare(
        `INSERT INTO worker_dispatches (dispatch_id, state, worktree_id, agent_terminal_handle)
         VALUES ('live-worker', 'ready', ?, ?)`
      )
      .run(child.id, liveHandle)

    await expect(
      dispatch(['worktree', 'rm'], {
        client,
        cwd: repoPath,
        flags: new Map<string, string | boolean>([
          ['worktree', `id:${parent.id}`],
          ['force', true]
        ]),
        json: true
      })
    ).rejects.toThrow(
      `Cannot remove parent: a worker is still running in child workspace child (${liveHandle}). Stop the worker or remove the child workspace first.`
    )
    expect(existsSync(parent.path)).toBe(true)

    await runtime.onPtyExit('pty-live-child', 0)
    const log = vi.spyOn(console, 'log').mockImplementation(() => {})
    await dispatch(['worktree', 'rm'], {
      client,
      cwd: repoPath,
      flags: new Map<string, string | boolean>([
        ['worktree', `id:${parent.id}`],
        ['force', false]
      ]),
      json: true
    })
    const output = JSON.parse(String(log.mock.calls.at(-1)?.[0]))
    expect(output.result.removed).toBe(true)
    expect(existsSync(parent.path)).toBe(false)
  } finally {
    db.close()
  }
})
