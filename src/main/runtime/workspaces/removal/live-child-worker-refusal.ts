import {
  parseExecutionHostId,
  type ExecutionHostId
} from '../../../../shared/execution-host/execution-host'
import {
  folderWorkspaceKey,
  parseWorkspaceKey
} from '../../../../shared/workspace/identity/workspace-scope'
import { splitWorktreeId, worktreeIdsEqual } from '../../../../shared/worktree/id'
import type { OrcaRuntimeService } from '../../orca-runtime'
import type { RuntimeStore } from '../../construction/runtime-store-contract'
import { orchestrationReader } from '../../orchestration/db/reader-worker/orchestration-reader-client'
import type { WorkerWorktreeUseRow } from '../../orchestration/db/worker-dispatch/worker-created-worktrees'
import { WORKER_SETTLED_STATES } from '../../orchestration/terminal-authority/release/worker-terminal-ownership'
import { ptyFiledIn } from '../../terminal/records/runtime-terminal-state-records'
import { parseExactWorktreeIdSelector } from '../catalog/runtime-worktree-selection'

export type LiveChildWorkerRefusalParent =
  | {
      kind: 'worktree'
      selector: string
      hostId?: string
      resolved?: { id: string; path: string; displayName?: string; instanceId?: string }
    }
  | {
      kind: 'folder'
      folderWorkspaceId: string
    }

type LiveChildWorkerRefusalRuntime = Partial<
  Pick<
    OrcaRuntimeService,
    'getExistingOrchestrationDb' | 'getLivePtyForHandle' | 'requireStore' | 'showManagedWorktree'
  >
>

function readWorktreeMeta(
  store: RuntimeStore,
  worktreeId: string,
  hostId: ExecutionHostId | undefined
) {
  return hostId && store.peekWorktreeMetaForHost
    ? store.peekWorktreeMetaForHost(worktreeId, hostId)
    : store.getWorktreeMeta?.(worktreeId)
}

function pathBasename(worktreePath: string): string {
  const trimmed = worktreePath.replace(/[\\/]+$/, '')
  const parts = trimmed.split(/[\\/]/)
  return parts.at(-1) || trimmed
}

function formatWorktreeLabel(
  store: RuntimeStore,
  worktreeId: string,
  hostId: ExecutionHostId | undefined,
  displayName?: string
): string {
  const metaName = readWorktreeMeta(store, worktreeId, hostId)?.displayName?.trim()
  if (metaName) {
    return metaName
  }
  if (displayName?.trim()) {
    return displayName.trim()
  }
  const parsed = splitWorktreeId(worktreeId)
  return parsed?.worktreePath ? pathBasename(parsed.worktreePath) : worktreeId
}

function formatChildLabel(
  store: RuntimeStore,
  childWorktreeId: string,
  hostId: ExecutionHostId | undefined
): string {
  const scope = parseWorkspaceKey(childWorktreeId)
  if (scope?.type === 'folder') {
    const folder =
      store.getFolderWorkspace?.(scope.folderWorkspaceId) ??
      store.getFolderWorkspaces?.().find((entry) => entry.id === scope.folderWorkspaceId)
    return folder?.name?.trim() || scope.folderWorkspaceId
  }
  return formatWorktreeLabel(store, childWorktreeId, hostId)
}

function findWorktreeChildIds(
  store: RuntimeStore,
  parentWorktreeId: string,
  parentInstanceId: string | undefined,
  hostId: ExecutionHostId | undefined
): string[] {
  const lineage = store.getAllWorktreeLineage?.() ?? {}
  const childIds: string[] = []
  for (const [key, edge] of Object.entries(lineage)) {
    const childId = edge.worktreeId || key
    if (!worktreeIdsEqual(edge.parentWorktreeId, parentWorktreeId)) {
      continue
    }
    if (
      parentInstanceId &&
      edge.parentWorktreeInstanceId &&
      edge.parentWorktreeInstanceId !== parentInstanceId
    ) {
      continue
    }
    const childInstanceId = readWorktreeMeta(store, childId, hostId)?.instanceId
    if (childInstanceId && edge.worktreeInstanceId && edge.worktreeInstanceId !== childInstanceId) {
      continue
    }
    childIds.push(childId)
  }
  return childIds
}

function findFolderChildIds(store: RuntimeStore, parentFolderWorkspaceId: string): string[] {
  const parentKey = folderWorkspaceKey(parentFolderWorkspaceId)
  const lineage = store.getAllWorkspaceLineage?.() ?? {}
  const childIds: string[] = []
  for (const [key, edge] of Object.entries(lineage)) {
    if (edge.parentWorkspaceKey !== parentKey) {
      continue
    }
    if (edge.parentInstanceId && edge.parentInstanceId !== parentFolderWorkspaceId) {
      continue
    }
    const scope = parseWorkspaceKey(edge.childWorkspaceKey || key)
    if (!scope) {
      continue
    }
    if (scope.type === 'worktree') {
      const childInstanceId = store.getWorktreeMeta?.(scope.worktreeId)?.instanceId
      if (childInstanceId && edge.childInstanceId && edge.childInstanceId !== childInstanceId) {
        continue
      }
      childIds.push(scope.worktreeId)
    } else {
      if (edge.childInstanceId && edge.childInstanceId !== scope.folderWorkspaceId) {
        continue
      }
      childIds.push(folderWorkspaceKey(scope.folderWorkspaceId))
    }
  }
  return childIds
}

export function refuseLiveChildWorkers(
  runtime: LiveChildWorkerRefusalRuntime,
  selector: string,
  hostId?: string,
  resolved?: { id: string; path: string; displayName?: string; instanceId?: string }
): Promise<void> {
  return refuseRemovalWithLiveChildWorkers(
    runtime,
    typeof runtime.requireStore === 'function' ? runtime.requireStore() : null,
    { kind: 'worktree', selector, hostId, resolved }
  )
}

/** Refuses removing a parent workspace while a direct child still runs a live worker PTY. */
export async function refuseRemovalWithLiveChildWorkers(
  runtime: LiveChildWorkerRefusalRuntime,
  store: RuntimeStore | null,
  parent: LiveChildWorkerRefusalParent
): Promise<void> {
  if (!store) {
    return
  }

  let hostId: ExecutionHostId | undefined
  let parentLabel: string
  let childIds: string[]

  if (parent.kind === 'folder') {
    const folder =
      store.getFolderWorkspace?.(parent.folderWorkspaceId) ??
      store.getFolderWorkspaces?.().find((entry) => entry.id === parent.folderWorkspaceId)
    parentLabel = folder?.name?.trim() || parent.folderWorkspaceId
    childIds = findFolderChildIds(store, parent.folderWorkspaceId)
  } else {
    hostId = parseExecutionHostId(parent.hostId)?.id
    let target: { id: string; displayName?: string; instanceId?: string } | null =
      parent.resolved ?? null
    if (!target) {
      const exact = parseExactWorktreeIdSelector(parent.selector)
      if (exact) {
        target = { id: exact.id }
      } else if (runtime.showManagedWorktree) {
        try {
          target = await runtime.showManagedWorktree(parent.selector, hostId)
        } catch (error) {
          if (error instanceof Error && error.message === 'selector_not_found') {
            return
          }
          throw error
        }
      }
    }
    if (!target) {
      return
    }
    const parentInstanceId =
      target.instanceId ?? readWorktreeMeta(store, target.id, hostId)?.instanceId
    parentLabel = formatWorktreeLabel(store, target.id, hostId, target.displayName)
    childIds = findWorktreeChildIds(store, target.id, parentInstanceId, hostId)
  }

  if (childIds.length === 0) {
    return
  }

  let rows: WorkerWorktreeUseRow[]
  try {
    const db = runtime.getExistingOrchestrationDb?.()
    if (!db) {
      return
    }
    rows = await orchestrationReader().read(db, 'workerWorktreeUses', { worktreeIds: childIds })
  } catch (error) {
    console.warn('Workspace removal could not read child worker activity', error)
    return
  }

  for (const row of rows) {
    if (WORKER_SETTLED_STATES.includes(row.state) || !row.terminal_handle) {
      continue
    }
    const live = runtime.getLivePtyForHandle?.(row.terminal_handle)
    if (
      !live ||
      !live.pty.connected ||
      !ptyFiledIn(live.pty.worktreeId, row.worktree_id, 'every')
    ) {
      continue
    }
    const childName = formatChildLabel(store, row.worktree_id, hostId)
    throw new Error(
      `Cannot remove ${parentLabel}: a worker is still running in child workspace ${childName} (${row.terminal_handle}). Stop the worker or remove the child workspace first.`
    )
  }
}
