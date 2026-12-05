import {
  getRepoExecutionHostId,
  parseExecutionHostId,
  type ExecutionHostId
} from '../../../../shared/execution-host/execution-host'
import {
  folderWorkspaceKey,
  parseWorkspaceKey
} from '../../../../shared/workspace/identity/workspace-scope'
import {
  splitWorktreeId,
  worktreeIdentityKey,
  worktreeIdsEqual
} from '../../../../shared/worktree/id'
import type { OrcaRuntimeService } from '../../orca-runtime'
import type { RuntimeStore } from '../../construction/runtime-store-contract'
import { orchestrationReader } from '../../orchestration/db/reader-worker/orchestration-reader-client'
import type { ActiveWorkerWorktreeUseRow } from '../../orchestration/db/worker-dispatch/worker-created-worktrees'
import { WORKER_SETTLED_STATES } from '../../orchestration/terminal-authority/release/worker-terminal-ownership'
import {
  ptyFiledIn,
  type RuntimePtyWorktreeRecord
} from '../../terminal/records/runtime-terminal-state-records'
import { parseExactWorktreeIdSelector } from '../catalog/runtime-worktree-selection'
import { worktreePtyBelongsToHost, type WorktreePtyHostFence } from './worktree-pty-host-fence'

/** Definite refusal for a live child worker; user-chosen workspace labels must not look like lost contact. */
export class LiveChildWorkerRemovalRefusalError extends Error {}

export type LiveChildWorkerRefusalParent =
  | {
      kind: 'worktree'
      selector: string
      hostId?: string
      resolved?: { id: string; path: string; displayName?: string; instanceId?: string }
    }
  | { kind: 'folder'; folderWorkspaceId: string }

type LiveChildWorkerRefusalRuntime = Partial<
  Pick<
    OrcaRuntimeService,
    'getExistingOrchestrationDb' | 'getLivePtyForHandle' | 'requireStore' | 'showManagedWorktree'
  >
>

type DiscoveredChild = { worktreeId: string; hostId: ExecutionHostId | undefined }

function readWorktreeMeta(
  store: RuntimeStore,
  worktreeId: string,
  hostId: ExecutionHostId | undefined
) {
  const direct =
    hostId && store.peekWorktreeMetaForHost
      ? store.peekWorktreeMetaForHost(worktreeId, hostId)
      : store.getWorktreeMeta?.(worktreeId)
  if (direct) {
    return direct
  }
  const all =
    hostId && store.getAllWorktreeMetaForHost
      ? store.getAllWorktreeMetaForHost(hostId)
      : store.getAllWorktreeMeta?.()
  const targetKey = worktreeIdentityKey(worktreeId)
  return Object.entries(all ?? {}).find(([id]) => worktreeIdentityKey(id) === targetKey)?.[1]
}

function inferWorktreeChildHostId(
  store: RuntimeStore,
  childWorktreeId: string,
  inheritedHostId: ExecutionHostId | undefined
): ExecutionHostId | undefined {
  const known =
    inheritedHostId ??
    parseExecutionHostId(readWorktreeMeta(store, childWorktreeId, undefined)?.hostId)?.id
  if (known) {
    return known
  }
  const repoId = splitWorktreeId(childWorktreeId)?.repoId
  const repos = repoId ? store.getRepos().filter((repo) => repo.id === repoId) : []
  return repos.length === 1 ? getRepoExecutionHostId(repos[0]) : undefined
}

function ptyMatchesExecutionHost(
  pty: Pick<RuntimePtyWorktreeRecord, 'ptyId' | 'connectionId'>,
  hostId: ExecutionHostId | undefined
): boolean {
  const parsed = parseExecutionHostId(hostId)
  if (!parsed) {
    return true
  }
  const fence: WorktreePtyHostFence =
    parsed.kind === 'runtime'
      ? { resolvedRuntimeEnvironmentId: parsed.environmentId }
      : { resolvedConnectionId: parsed.kind === 'ssh' ? parsed.targetId : null }
  return worktreePtyBelongsToHost(pty.ptyId, pty.connectionId, fence)
}

function formatFolderLabel(store: RuntimeStore, folderWorkspaceId: string): string {
  const folder =
    store.getFolderWorkspace?.(folderWorkspaceId) ??
    store.getFolderWorkspaces?.().find((entry) => entry.id === folderWorkspaceId)
  return folder?.name?.trim() || folderWorkspaceId
}

function formatWorktreeLabel(
  store: RuntimeStore,
  worktreeId: string,
  hostId: ExecutionHostId | undefined,
  displayName?: string
): string {
  const name =
    readWorktreeMeta(store, worktreeId, hostId)?.displayName?.trim() || displayName?.trim()
  if (name) {
    return name
  }
  const worktreePath = splitWorktreeId(worktreeId)?.worktreePath
  if (!worktreePath) {
    return worktreeId
  }
  const trimmed = worktreePath.replace(/[\\/]+$/, '')
  return trimmed.split(/[\\/]/).at(-1) || trimmed
}

function formatChildLabel(
  store: RuntimeStore,
  childWorktreeId: string,
  hostId: ExecutionHostId | undefined
): string {
  const scope = parseWorkspaceKey(childWorktreeId)
  return scope?.type === 'folder'
    ? formatFolderLabel(store, scope.folderWorkspaceId)
    : formatWorktreeLabel(store, childWorktreeId, hostId)
}

function collectWorkspaceLineageChildren(
  store: RuntimeStore,
  children: Map<string, DiscoveredChild>,
  matchesParent: (parentKey: string, parentInstanceId: string | null | undefined) => boolean,
  inheritedHostId: ExecutionHostId | undefined
): void {
  for (const [key, edge] of Object.entries(store.getAllWorkspaceLineage?.() ?? {})) {
    const scope = matchesParent(edge.parentWorkspaceKey, edge.parentInstanceId)
      ? parseWorkspaceKey(edge.childWorkspaceKey || key)
      : null
    if (!scope) {
      continue
    }
    if (scope.type === 'worktree') {
      const childHostId = inferWorktreeChildHostId(store, scope.worktreeId, inheritedHostId)
      const childInstanceId = readWorktreeMeta(store, scope.worktreeId, childHostId)?.instanceId
      if (!childInstanceId || !edge.childInstanceId || edge.childInstanceId === childInstanceId) {
        const childKey = worktreeIdentityKey(scope.worktreeId)
        if (!children.has(childKey)) {
          children.set(childKey, { worktreeId: scope.worktreeId, hostId: childHostId })
        }
      }
    } else if (!edge.childInstanceId || edge.childInstanceId === scope.folderWorkspaceId) {
      const folderId = folderWorkspaceKey(scope.folderWorkspaceId)
      if (!children.has(folderId)) {
        children.set(folderId, { worktreeId: folderId, hostId: undefined })
      }
    }
  }
}

function findWorktreeChildren(
  store: RuntimeStore,
  parentWorktreeId: string,
  parentInstanceId: string | undefined,
  hostId: ExecutionHostId | undefined
): Map<string, DiscoveredChild> {
  const children = new Map<string, DiscoveredChild>()
  for (const [key, edge] of Object.entries(store.getAllWorktreeLineage?.() ?? {})) {
    const childId = edge.worktreeId || key
    const childInstanceId = readWorktreeMeta(store, childId, hostId)?.instanceId
    const parentMatches =
      worktreeIdsEqual(edge.parentWorktreeId, parentWorktreeId) &&
      (!parentInstanceId ||
        !edge.parentWorktreeInstanceId ||
        edge.parentWorktreeInstanceId === parentInstanceId)
    const childMatches =
      !childInstanceId || !edge.worktreeInstanceId || edge.worktreeInstanceId === childInstanceId
    if (parentMatches && childMatches) {
      const childKey = worktreeIdentityKey(childId)
      if (!children.has(childKey)) {
        children.set(childKey, {
          worktreeId: childId,
          hostId: inferWorktreeChildHostId(store, childId, hostId)
        })
      }
    }
  }
  // recordCreatedWorktreeLineage writes a workspace-lineage fallback when parent instance identity was unavailable.
  collectWorkspaceLineageChildren(
    store,
    children,
    (parentKey, edgeParentInstanceId) => {
      const scope = parseWorkspaceKey(parentKey)
      return (
        scope?.type === 'worktree' &&
        worktreeIdsEqual(scope.worktreeId, parentWorktreeId) &&
        !(parentInstanceId && edgeParentInstanceId && edgeParentInstanceId !== parentInstanceId)
      )
    },
    hostId
  )
  return children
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

async function resolveWorktreeParent(
  runtime: LiveChildWorkerRefusalRuntime,
  parent: Extract<LiveChildWorkerRefusalParent, { kind: 'worktree' }>,
  hostId: ExecutionHostId | undefined
): Promise<{ id: string; displayName?: string; instanceId?: string } | null> {
  if (parent.resolved) {
    return parent.resolved
  }
  const exact = parseExactWorktreeIdSelector(parent.selector)
  if (exact) {
    return { id: exact.id }
  }
  if (!runtime.showManagedWorktree) {
    return null
  }
  try {
    return await runtime.showManagedWorktree(parent.selector, hostId)
  } catch (error) {
    if (error instanceof Error && error.message === 'selector_not_found') {
      return null
    }
    throw error
  }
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

  let parentLabel: string
  let children: Map<string, DiscoveredChild>

  if (parent.kind === 'folder') {
    parentLabel = formatFolderLabel(store, parent.folderWorkspaceId)
    children = new Map<string, DiscoveredChild>()
    const parentKey = folderWorkspaceKey(parent.folderWorkspaceId)
    collectWorkspaceLineageChildren(
      store,
      children,
      (edgeParentKey, edgeParentInstanceId) =>
        edgeParentKey === parentKey &&
        !(edgeParentInstanceId && edgeParentInstanceId !== parent.folderWorkspaceId),
      undefined
    )
  } else {
    const hostId = parseExecutionHostId(parent.hostId)?.id
    const target = await resolveWorktreeParent(runtime, parent, hostId)
    if (!target) {
      return
    }
    const parentInstanceId =
      target.instanceId ?? readWorktreeMeta(store, target.id, hostId)?.instanceId
    parentLabel = formatWorktreeLabel(store, target.id, hostId, target.displayName)
    children = findWorktreeChildren(store, target.id, parentInstanceId, hostId)
  }

  if (children.size === 0) {
    return
  }

  let rows: ActiveWorkerWorktreeUseRow[]
  try {
    const db = runtime.getExistingOrchestrationDb?.()
    if (!db) {
      return
    }
    rows = await orchestrationReader().read(db, 'workerWorktreeUses', {
      worktreeIds: [...children.values()].map((child) => child.worktreeId)
    })
  } catch (error) {
    console.warn('Workspace removal could not read child worker activity', error)
    return
  }

  for (const row of rows) {
    if (WORKER_SETTLED_STATES.includes(row.state) || !row.terminal_handle) {
      continue
    }
    const child = children.get(worktreeIdentityKey(row.worktree_id))
    const live = runtime.getLivePtyForHandle?.(row.terminal_handle)
    if (
      !live?.pty.connected ||
      !ptyFiledIn(live.pty.worktreeId, row.worktree_id, 'every') ||
      !ptyMatchesExecutionHost(live.pty, child?.hostId)
    ) {
      continue
    }
    const childName = formatChildLabel(store, row.worktree_id, child?.hostId)
    throw new LiveChildWorkerRemovalRefusalError(
      `Cannot remove ${parentLabel}: a worker is still running in child workspace ${childName} (${row.terminal_handle}). Stop the worker or remove the child workspace first.`
    )
  }
}
