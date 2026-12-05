import { afterEach, describe, expect, it, vi } from 'vitest'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../../shared/agent-session/journal/agent-session-journal-types'
import { AGENT_SESSION_HARNESS_SWITCHED_PRESENTATION } from '../../../../../shared/agent-session/lifecycle/provider-switch/agent-session-provider-switch'
import { QUEUED_MESSAGE_PAUSED_SEND_FAILED } from '../../../../../shared/agent-session/requests/agent-session-queued-message-wire'
import {
  createQueuedMessageTestRig,
  type QueuedMessageTestRig
} from './structured-agent-session-queued-message-rig.test-fixture'
import {
  HOST_TEST_SESSION as SESSION,
  HOST_TEST_THREAD as THREAD
} from './structured-agent-session-host-test-data.test-fixture'
import { eventually } from './structured-agent-session-queued-message-rig-provider.test-fixture'

const release = vi.hoisted(() => ({ on: true }))
vi.mock(
  '../../../../../shared/agent-session/lifecycle/provider-switch/agent-session-provider-switch-release',
  () => ({ isAgentSessionProviderSwitchReleased: () => release.on })
)

let rig: QueuedMessageTestRig | undefined
afterEach(async () => {
  release.on = true
  await rig?.dispose()
  rig = undefined
})

const claudeHome = { variable: 'CLAUDE_CONFIG_DIR', path: '/private-fixture/claude' } as const
const codexHome = { variable: 'CODEX_HOME', path: '/private-fixture/codex' } as const

function currentFence(current: QueuedMessageTestRig): number {
  return current.store.getConversation(SESSION)!.currentFence
}

async function appendAssistantReply(
  current: QueuedMessageTestRig,
  text: string,
  turnId: string
): Promise<void> {
  current
    .providerEvents()
    .appendItem(
      { provider: 'claude', sessionId: THREAD, uuid: `${turnId}-reply` },
      { kind: 'message', role: 'assistant', blocks: [{ type: 'text', text }] },
      { turnScope: AGENT_JOURNAL_THREAD_SCOPE }
    )
  await current.host.flushStreamedEvents(SESSION)
}

async function waitForIdleLoop(current: QueuedMessageTestRig): Promise<void> {
  await eventually(() =>
    expect(current.host.collaboratorsForTests().conversationDelivery.loop.isRunning(SESSION)).toBe(
      false
    )
  )
}

async function listHarnessSwitchDividers(current: QueuedMessageTestRig) {
  const page = await current.host.history({ sessionId: SESSION, direction: 'tail' })
  if (!page.ok) {
    throw new Error('history refused')
  }
  return page.page.items.filter(
    (item) =>
      item.body.kind === 'status' &&
      item.body.presentation === AGENT_SESSION_HARNESS_SWITCHED_PRESENTATION
  )
}

function dispatchedText(call: Parameters<QueuedMessageTestRig['dispatch']>): string {
  return call[0].body.blocks
    .filter((block): block is { type: 'text'; text: string } => block.type === 'text')
    .map((block) => block.text)
    .join('\n')
}

describe('in-chat harness switching recovery & boundary guards', () => {
  it('returns a queued target as a failed card when its account cannot resolve without switching or writing a divider', async () => {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async () => {
          throw new Error('not signed in')
        }
      }
    })
    rig = current

    const running = await current.workingSend()
    const failed = current.send('Use unavailable Codex', 'queue-if-active', {
      targetSelection: { agent: 'codex' }
    })
    const accepted = await failed.result
    expect(accepted).toMatchObject({ ok: true })
    if (!accepted.ok || !('queued' in accepted.value)) {
      throw new Error('expected target selection to queue')
    }
    const messageId = accepted.value.queued.messageId
    await current.settleAccepted(running, 'running')
    await eventually(async () =>
      expect(
        await current.host
          .collaboratorsForTests()
          .sessions.get(SESSION)!
          .journal.queuedMessages.get(messageId)
      ).toMatchObject({
        state: 'returned',
        targetSelection: { agent: 'codex' }
      })
    )
    expect(current.store.getRecord(SESSION)?.provider).toBe('claude')
    expect(await listHarnessSwitchDividers(current)).toEqual([])
  })

  it('never holds a later card that carries its own pick when an earlier pick switches', async () => {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async () => codexHome
      }
    })
    rig = current

    const running = await current.workingSend()
    const first = current.send('First on Codex', 'queue-if-active', {
      targetSelection: { agent: 'codex' }
    })
    expect(await first.result).toMatchObject({ ok: true })
    const second = await current.send('Second on Codex', 'queue-if-active', {
      targetSelection: { agent: 'codex' }
    }).result
    if (!second.ok || !('queued' in second.value)) {
      throw new Error('expected the second pick to queue')
    }
    const secondId = second.value.queued.messageId
    await current.settleAccepted(running, 'running')
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(2))
    expect(current.store.getRecord(SESSION)?.provider).toBe('codex')
    expect(
      await current.host
        .collaboratorsForTests()
        .sessions.get(SESSION)!
        .journal.queuedMessages.get(secondId)
    ).toMatchObject({ state: 'waiting', holdReason: null })
  })

  async function queuePickBehindRunningTurn(): Promise<{
    current: QueuedMessageTestRig
    running: string
    messageId: string
  }> {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async () => codexHome
      }
    })
    rig = current
    const running = await current.workingSend()
    const queued = await current.send('Run this on Codex', 'queue-if-active', {
      targetSelection: { agent: 'codex' }
    }).result
    if (!queued.ok || !('queued' in queued.value)) {
      throw new Error('expected the pick to queue')
    }
    return { current, running, messageId: queued.value.queued.messageId }
  }

  async function expectStillOnClaude(current: QueuedMessageTestRig): Promise<void> {
    await waitForIdleLoop(current)
    expect(current.store.getRecord(SESSION)?.provider).toBe('claude')
    expect(await listHarnessSwitchDividers(current)).toEqual([])
  }

  it('leaves the chat on its agent when Stop lands between the pick and its claim', async () => {
    const { current } = await queuePickBehindRunningTurn()
    expect(await current.stop()).toMatchObject({ ok: true })
    await expectStillOnClaude(current)
  })

  it('leaves the chat on its agent when the picked card is deleted before its claim', async () => {
    const { current, running, messageId } = await queuePickBehindRunningTurn()
    expect(await current.deleteQueued(messageId)).toMatchObject({ ok: true })
    await current.settleAccepted(running, 'running')
    await expectStillOnClaude(current)
    expect(current.dispatch.mock.calls).toHaveLength(1)
  })

  it('never switches for a picked card whose claim is refused', async () => {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async () => codexHome,
        assertQueuedMessageAllowed: () => {
          throw new Error('not allowed')
        }
      }
    })
    rig = current
    const running = await current.workingSend()
    const queued = await current.send('Run this on Codex', 'queue-if-active', {
      targetSelection: { agent: 'codex' }
    }).result
    if (!queued.ok || !('queued' in queued.value)) {
      throw new Error('expected the pick to queue')
    }
    const { messageId } = queued.value.queued
    await current.settleAccepted(running, 'running')
    await eventually(async () =>
      expect(
        await current.host
          .collaboratorsForTests()
          .sessions.get(SESSION)!
          .journal.queuedMessages.get(messageId)
      ).toMatchObject({ holdReason: QUEUED_MESSAGE_PAUSED_SEND_FAILED })
    )
    await expectStillOnClaude(current)
  })

  it('leaves the chat on its agent after a crash between the pick and its claim', async () => {
    const { current } = await queuePickBehindRunningTurn()
    await current.crashRestartHostFromDisk()
    await expectStillOnClaude(current)
  })

  it('sends a target matching the current agent without a divider', async () => {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: { isProviderSwitchReleased: () => true }
    })
    rig = current

    const sent = current.send('Stay on Claude', undefined, { targetSelection: { agent: 'claude' } })
    expect(await sent.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(1))
    expect(current.store.getRecord(SESSION)?.provider).toBe('claude')
    expect(await listHarnessSwitchDividers(current)).toEqual([])
  })

  it('keeps legacy sends without a target on its existing dispatch path', async () => {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: { isProviderSwitchReleased: () => true }
    })
    rig = current

    const sent = current.send('Old client send')
    expect(await sent.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(1))
    expect(current.store.getRecord(SESSION)?.provider).toBe('claude')
    expect(await listHarnessSwitchDividers(current)).toEqual([])
  })

  it('preserves the new handoff when an already-accepted pre-switch receipt repeats', async () => {
    const current = await createQueuedMessageTestRig({
      restartable: true,
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async (agent) => (agent === 'claude' ? claudeHome : codexHome)
      }
    })
    rig = current

    const firstId = await current.workingSend()
    const contextText = 'The earlier Codex turn left this context.'
    current
      .providerEvents()
      .appendItem(
        { provider: 'codex', threadId: THREAD, turnId: 'turn-old', ordinal: 1 },
        { kind: 'message', role: 'assistant', blocks: [{ type: 'text', text: contextText }] },
        { turnScope: AGENT_JOURNAL_THREAD_SCOPE }
      )
    await current.host.flushStreamedEvents(SESSION)
    const receipt = {
      sessionId: SESSION,
      clientMessageId: firstId,
      providerIdentity: {
        provider: 'codex' as const,
        threadId: THREAD,
        turnId: 'turn-old',
        ordinal: 0
      }
    }
    await current.host.settleLateDispatch(receipt)
    await waitForIdleLoop(current)

    // Commit switch via a rejected first attempt, replay the stale pre-switch receipt, then send.
    const dispatchBefore = current.dispatch.mock.calls.length
    const firstClaude = current.send('First Claude attempt', undefined, {
      targetSelection: { agent: 'claude' }
    })
    expect(await firstClaude.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(dispatchBefore + 1))
    await current.settleRejected(firstClaude.id, 'unrun')
    await waitForIdleLoop(current)
    await current.host.settleLateDispatch(receipt)
    expect(current.store.getRecord(SESSION)?.providerHandoff?.contextRequired).toBe(true)

    const secondClaude = current.send('Continue the prior work', undefined, {
      fence: currentFence(current)
    })
    expect(await secondClaude.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(dispatchBefore + 2))
    expect(dispatchedText(current.dispatch.mock.calls[dispatchBefore + 1]!)).toContain(contextText)
  })

  it('preserves conversation handoff context even behind 300 trailing status rows', async () => {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async () => codexHome
      }
    })
    rig = current

    const firstId = await current.workingSend()
    await appendAssistantReply(current, 'History behind 300 status rows.', 'turn-300')
    await current.settleAccepted(firstId, 'one')
    for (let i = 0; i < 300; i++) {
      current
        .providerEvents()
        .appendItem(
          { provider: 'claude', sessionId: THREAD, uuid: `status-300-${i}` },
          { kind: 'status', text: `status row ${i}` },
          { turnScope: AGENT_JOURNAL_THREAD_SCOPE }
        )
    }
    await current.host.flushStreamedEvents(SESSION)
    await waitForIdleLoop(current)

    const dispatchBefore = current.dispatch.mock.calls.length
    const next = current.send('Continue after 300 status rows', undefined, {
      targetSelection: { agent: 'codex' }
    })
    expect(await next.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(dispatchBefore + 1))
    expect(dispatchedText(current.dispatch.mock.calls[dispatchBefore]!)).toContain(
      'History behind 300 status rows.'
    )
  })

  it('steps down full-access to ask across providers without explicit permissionMode, keeps compatible lower modes, and honors explicit permissionMode', async () => {
    const current = await createQueuedMessageTestRig({
      agent: 'claude',
      restartable: true,
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async (agent) => (agent === 'codex' ? codexHome : claudeHome)
      }
    })
    rig = current

    await current.store.replaceSessionOptions({
      sessionId: SESSION,
      fence: currentFence(current),
      permissionMode: 'full-access',
      now: 1_700_000_000_000
    })

    // Implicit cross-provider switch must step full-access down to ask.
    const toCodex = current.send('To Codex', undefined, { targetSelection: { agent: 'codex' } })
    expect(await toCodex.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(1))
    expect(current.store.getRecord(SESSION)?.permissionMode).toBe('ask')
    await current.settleAccepted(toCodex.id, 'codex-1')
    await waitForIdleLoop(current)

    // Explicit per-destination permissionMode is honored when not wider than current mode.
    await current.store.replaceSessionOptions({
      sessionId: SESSION,
      fence: currentFence(current),
      permissionMode: 'full-access',
      now: 1_700_000_000_001
    })
    const toClaudeFull = current.send('To Claude full', undefined, {
      fence: currentFence(current),
      targetSelection: { agent: 'claude', permissionMode: 'full-access' }
    })
    expect(await toClaudeFull.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(2))
    expect(current.store.getRecord(SESSION)?.permissionMode).toBe('full-access')
    await current.settleAccepted(toClaudeFull.id, 'claude-1')
    await waitForIdleLoop(current)

    // Compatible lower modes (auto, own) remain intact across providers.
    await current.store.replaceSessionOptions({
      sessionId: SESSION,
      fence: currentFence(current),
      permissionMode: 'auto',
      now: 1_700_000_000_002
    })
    const toCodexAuto = current.send('To Codex auto', undefined, {
      fence: currentFence(current),
      targetSelection: { agent: 'codex' }
    })
    expect(await toCodexAuto.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(3))
    expect(current.store.getRecord(SESSION)?.permissionMode).toBe('auto')
    await current.settleAccepted(toCodexAuto.id, 'codex-2')
    await waitForIdleLoop(current)

    await current.store.replaceSessionOptions({
      sessionId: SESSION,
      fence: currentFence(current),
      permissionMode: 'own',
      now: 1_700_000_000_003
    })
    const toClaudeOwn = current.send('To Claude own', undefined, {
      fence: currentFence(current),
      targetSelection: { agent: 'claude' }
    })
    expect(await toClaudeOwn.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(4))
    expect(current.store.getRecord(SESSION)?.permissionMode).toBe('own')
  })
})
