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
import type { RuntimeStore } from '../../construction/runtime-store-contract'

type StoredWorktreeMeta = NonNullable<ReturnType<RuntimeStore['getWorktreeMeta']>>

export type DiscoveredChild = {
  worktreeId: string
  hostId: ExecutionHostId | undefined
  parentLabel: string
}

export type WorktreeMetaLookup = (
  worktreeId: string,
  hostId: ExecutionHostId | undefined
) => StoredWorktreeMeta | undefined

/** Caches normalized metadata maps at most once per host per removal check so exact-key misses stay linear. */
export function createWorktreeMetaLookup(store: RuntimeStore): WorktreeMetaLookup {
  const byHost = new Map<string, Map<string, StoredWorktreeMeta>>()
  return (worktreeId, hostId) => {
    const direct =
      hostId && store.peekWorktreeMetaForHost
        ? store.peekWorktreeMetaForHost(worktreeId, hostId)
        : store.getWorktreeMeta?.(worktreeId)
    if (direct) {
      return direct
    }
    const cacheKey = hostId ?? ''
    let index = byHost.get(cacheKey)
    if (!index) {
      const all =
        hostId && store.getAllWorktreeMetaForHost
          ? store.getAllWorktreeMetaForHost(hostId)
          : store.getAllWorktreeMeta?.()
      index = new Map()
      for (const [id, meta] of Object.entries(all ?? {})) {
        const key = worktreeIdentityKey(id)
        if (!index.has(key)) {
          index.set(key, meta)
        }
      }
      byHost.set(cacheKey, index)
    }
    return index.get(worktreeIdentityKey(worktreeId))
  }
}

function inferWorktreeChildHostId(
  store: RuntimeStore,
  readMeta: WorktreeMetaLookup,
  childWorktreeId: string,
  inheritedHostId: ExecutionHostId | undefined
): ExecutionHostId | undefined {
  const known =
    inheritedHostId ?? parseExecutionHostId(readMeta(childWorktreeId, undefined)?.hostId)?.id
  if (known) {
    return known
  }
  const repoId = splitWorktreeId(childWorktreeId)?.repoId
  const repos = repoId ? store.getRepos().filter((repo) => repo.id === repoId) : []
  return repos.length === 1 ? getRepoExecutionHostId(repos[0]) : undefined
}

export function formatFolderLabel(store: RuntimeStore, folderWorkspaceId: string): string {
  const folder =
    store.getFolderWorkspace?.(folderWorkspaceId) ??
    store.getFolderWorkspaces?.().find((entry) => entry.id === folderWorkspaceId)
  return folder?.name?.trim() || folderWorkspaceId
}

export function formatWorktreeLabel(
  readMeta: WorktreeMetaLookup,
  worktreeId: string,
  hostId: ExecutionHostId | undefined,
  displayName?: string
): string {
  const name = readMeta(worktreeId, hostId)?.displayName?.trim() || displayName?.trim()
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

export function collectWorkspaceLineageChildren(
  store: RuntimeStore,
  readMeta: WorktreeMetaLookup,
  children: Map<string, DiscoveredChild>,
  parentLabel: string,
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
      const childHostId = inferWorktreeChildHostId(
        store,
        readMeta,
        scope.worktreeId,
        inheritedHostId
      )
      const childInstanceId = readMeta(scope.worktreeId, childHostId)?.instanceId
      if (!childInstanceId || !edge.childInstanceId || edge.childInstanceId === childInstanceId) {
        const childKey = worktreeIdentityKey(scope.worktreeId)
        if (!children.has(childKey)) {
          children.set(childKey, { worktreeId: scope.worktreeId, hostId: childHostId, parentLabel })
        }
      }
    } else if (!edge.childInstanceId || edge.childInstanceId === scope.folderWorkspaceId) {
      const folderId = folderWorkspaceKey(scope.folderWorkspaceId)
      if (!children.has(folderId)) {
        children.set(folderId, { worktreeId: folderId, hostId: undefined, parentLabel })
      }
    }
  }
}

export function collectWorktreeChildren(
  store: RuntimeStore,
  readMeta: WorktreeMetaLookup,
  children: Map<string, DiscoveredChild>,
  parentWorktreeId: string,
  parentInstanceId: string | undefined,
  parentLabel: string,
  hostId: ExecutionHostId | undefined
): void {
  for (const [key, edge] of Object.entries(store.getAllWorktreeLineage?.() ?? {})) {
    if (
      !worktreeIdsEqual(edge.parentWorktreeId, parentWorktreeId) ||
      (parentInstanceId &&
        edge.parentWorktreeInstanceId &&
        edge.parentWorktreeInstanceId !== parentInstanceId)
    ) {
      continue
    }
    const childId = edge.worktreeId || key
    const childInstanceId = readMeta(childId, hostId)?.instanceId
    if (childInstanceId && edge.worktreeInstanceId && edge.worktreeInstanceId !== childInstanceId) {
      continue
    }
    const childKey = worktreeIdentityKey(childId)
    if (!children.has(childKey)) {
      children.set(childKey, {
        worktreeId: childId,
        hostId: inferWorktreeChildHostId(store, readMeta, childId, hostId),
        parentLabel
      })
    }
  }
  // recordCreatedWorktreeLineage writes a workspace-lineage fallback when parent instance identity was unavailable.
  collectWorkspaceLineageChildren(
    store,
    readMeta,
    children,
    parentLabel,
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
}
