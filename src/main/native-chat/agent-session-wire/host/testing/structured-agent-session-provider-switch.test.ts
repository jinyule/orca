import { afterEach, describe, expect, it, vi } from 'vitest'
import { AGENT_JOURNAL_THREAD_SCOPE } from '../../../../../shared/agent-session/journal/agent-session-journal-types'
import { AGENT_SESSION_HARNESS_SWITCHED_PRESENTATION } from '../../../../../shared/agent-session/lifecycle/provider-switch/agent-session-provider-switch'
import {
  canRestorePreviousProviderHandleChain,
  commitAgentSessionProviderSwitch
} from '../../../../runtime/agent-session/records/agent-session-record-provider-switch'
import { withStructuredChatStatus } from '../../../../runtime/session-lifecycle/projection/runtime-mobile-structured-tab-status'
import {
  createQueuedMessageTestRig,
  type QueuedMessageTestRig
} from './structured-agent-session-queued-message-rig.test-fixture'
import {
  HOST_TEST_SESSION as SESSION,
  HOST_TEST_THREAD as THREAD
} from './structured-agent-session-host-test-data.test-fixture'
import { eventually } from './structured-agent-session-queued-message-rig-provider.test-fixture'

vi.mock(
  '../../../../../shared/agent-session/lifecycle/provider-switch/agent-session-provider-switch-release',
  () => ({ isAgentSessionProviderSwitchReleased: () => true })
)

let rig: QueuedMessageTestRig | undefined
afterEach(async () => {
  await rig?.dispose()
  rig = undefined
})

const claudeHome = { variable: 'CLAUDE_CONFIG_DIR', path: '/private-fixture/claude' } as const
const codexHome = { variable: 'CODEX_HOME', path: '/private-fixture/codex' } as const

function currentFence(current: QueuedMessageTestRig): number {
  return current.store.getConversation(SESSION)!.currentFence
}

async function createSwitchRig(
  overrides?: Parameters<typeof createQueuedMessageTestRig>[0]
): Promise<QueuedMessageTestRig> {
  const created = await createQueuedMessageTestRig({
    agent: 'claude',
    restartable: true,
    ...overrides,
    hostDeps: {
      isProviderSwitchReleased: () => true,
      resolveSwitchAccountHome: async (agent) => (agent === 'codex' ? codexHome : claudeHome),
      ...overrides?.hostDeps
    }
  })
  rig = created
  return created
}

async function appendAssistantReply(
  current: QueuedMessageTestRig,
  provider: 'claude',
  text: string,
  turnId: string
): Promise<void> {
  current
    .providerEvents()
    .appendItem(
      { provider, sessionId: THREAD, uuid: `${turnId}-reply` },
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
  const body = call[0].body
  return body.blocks
    .filter((block): block is { type: 'text'; text: string } => block.type === 'text')
    .map((block) => block.text)
    .join('\n')
}

describe('in-chat harness switching', () => {
  it('switches an empty chat without emitting a divider or requiring handoff context', async () => {
    const current = await createSwitchRig()
    const sent = current.send('First prompt on Codex', undefined, {
      targetSelection: { agent: 'codex', options: { model: 'gpt-6.2-sol' } }
    })
    expect(await sent.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(1))

    expect(current.store.getRecord(SESSION)?.provider).toBe('codex')
    expect(current.store.getRecord(SESSION)?.providerHandoff).toBeUndefined()
    expect(await listHarnessSwitchDividers(current)).toHaveLength(0)
    expect(dispatchedText(current.dispatch.mock.calls[0]!)).toBe('First prompt on Codex')
  })

  it('mints a fresh providerContextBoundary on Claude -> Codex -> Claude after a Codex turn so launch never collides', async () => {
    const current = await createSwitchRig()
    const firstId = await current.workingSend()
    await appendAssistantReply(current, 'claude', 'Initial Claude reply.', 'turn-1')
    await current.settleAccepted(firstId, 'one')
    await waitForIdleLoop(current)

    const beforeCodex = current.dispatch.mock.calls.length
    const codexSend = current.send('Work on Codex', undefined, {
      targetSelection: { agent: 'codex' }
    })
    expect(await codexSend.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(beforeCodex + 1))
    await current.settleAccepted(codexSend.id, 'codex-turn')
    await waitForIdleLoop(current)

    const codexBoundary = current.store.getRecord(SESSION)!.providerContextBoundary
    expect(codexBoundary).toBeDefined()

    const beforeClaude = current.dispatch.mock.calls.length
    const backSend = current.send('Back on Claude', undefined, {
      fence: currentFence(current),
      targetSelection: { agent: 'claude' }
    })
    expect(await backSend.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(beforeClaude + 1))

    const afterReturn = current.store.getRecord(SESSION)!
    expect(afterReturn.provider).toBe('claude')
    expect(afterReturn.providerContextBoundary?.operationId).not.toBe(codexBoundary?.operationId)
    expect(dispatchedText(current.dispatch.mock.calls[beforeClaude]!)).toContain(
      'Initial Claude reply.'
    )
  })

  it('keeps providerHandoff intact when a slash command is accepted before the first ordinary turn', async () => {
    const current = await createSwitchRig()
    const firstId = await current.workingSend()
    await appendAssistantReply(current, 'claude', 'Context that must survive /review.', 'turn-1')
    await current.settleAccepted(firstId, 'one')
    await waitForIdleLoop(current)

    const beforeSlash = current.dispatch.mock.calls.length
    const slash = current.send('/review', undefined, {
      targetSelection: { agent: 'codex' }
    })
    expect(await slash.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(beforeSlash + 1))
    expect(dispatchedText(current.dispatch.mock.calls[beforeSlash]!)).toBe('/review')

    await current.settleAccepted(slash.id, 'slash-review')
    expect(current.store.getRecord(SESSION)?.providerHandoff?.contextRequired).toBe(true)
    await waitForIdleLoop(current)

    const followUp = current.send('Now summarize our earlier plan', undefined, {
      fence: currentFence(current)
    })
    expect(await followUp.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(beforeSlash + 2))
    expect(dispatchedText(current.dispatch.mock.calls[beforeSlash + 1]!)).toContain(
      'Context that must survive /review.'
    )
  })

  it('does not resurrect pre-clear native handles after a simulated downgrade /clear and switch back', async () => {
    const current = await createSwitchRig()
    const firstId = await current.workingSend()
    await appendAssistantReply(current, 'claude', 'Before downgrade clear.', 'turn-1')
    await current.settleAccepted(firstId, 'one')
    await waitForIdleLoop(current)

    const beforeCodex = current.dispatch.mock.calls.length
    const codexSend = current.send('On Codex', undefined, {
      targetSelection: { agent: 'codex' }
    })
    expect(await codexSend.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(beforeCodex + 1))

    const afterSwitch = current.store.getRecord(SESSION)!
    expect(afterSwitch.providerHandoff?.previousHandleChain?.length).toBeGreaterThan(0)

    const downgradedAfterClear = {
      ...afterSwitch,
      lease: { ...afterSwitch.lease, ownerProcess: null, claimStatus: 'released' as const },
      providerContextBoundary: {
        operationId: 'clear-from-older-build',
        afterFence: afterSwitch.lease.runtimeFence,
        clearedAt: afterSwitch.updatedAt + 100
      }
    }

    expect(canRestorePreviousProviderHandleChain(downgradedAfterClear, 'claude', claudeHome)).toBe(
      false
    )
    const afterReturn = commitAgentSessionProviderSwitch(downgradedAfterClear, {
      provider: 'claude',
      accountHome: claudeHome,
      restorePrevious: true,
      now: afterSwitch.updatedAt + 200
    })
    expect(afterReturn.provider).toBe('claude')
    expect(afterReturn.providerHandleChain).toEqual([])
    expect(afterReturn.providerContextBoundary?.operationId).toMatch(/^switch:/)
  })

  it('does not restore an earlier account handle chain when switching back under a different account home', async () => {
    let activeClaudeHome: { variable: string; path: string } = claudeHome
    const current = await createSwitchRig({
      hostDeps: {
        isProviderSwitchReleased: () => true,
        resolveSwitchAccountHome: async (agent) =>
          agent === 'codex' ? codexHome : activeClaudeHome
      }
    })
    const firstId = await current.workingSend()
    await appendAssistantReply(current, 'claude', 'Account A conversation.', 'turn-1')
    await current.settleAccepted(firstId, 'one')
    await waitForIdleLoop(current)
    const originalNativeId =
      current.store.getRecord(SESSION)!.providerHandleChain[0]!.handle.nativeId

    const beforeCodex = current.dispatch.mock.calls.length
    const codexSend = current.send('On Codex', undefined, {
      targetSelection: { agent: 'codex' }
    })
    expect(await codexSend.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(beforeCodex + 1))
    await current.settleRejected(codexSend.id, 'unrun')
    await waitForIdleLoop(current)
    expect(current.store.getRecord(SESSION)?.providerHandoff?.previousAccountHome).toEqual(
      claudeHome
    )

    const claudeAccountB = { variable: 'CLAUDE_CONFIG_DIR', path: '/private-fixture/claude-b' }
    activeClaudeHome = claudeAccountB
    const beforeBack = current.dispatch.mock.calls.length
    const backSend = current.send('Back on Claude B', undefined, {
      fence: currentFence(current),
      targetSelection: { agent: 'claude' }
    })
    expect(await backSend.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(beforeBack + 1))
    const afterReturn = current.store.getRecord(SESSION)!
    expect(afterReturn.provider).toBe('claude')
    expect(afterReturn.accountHome).toEqual(claudeAccountB)
    expect(
      afterReturn.providerHandleChain.every((link) => link.handle.nativeId !== originalNativeId)
    ).toBe(true)
    expect(dispatchedText(current.dispatch.mock.calls[beforeBack]!)).toContain(
      'Account A conversation.'
    )
  })

  it('drops stale outgoing-harness options on a delayed direct send carrying the previous optionsAgent', async () => {
    const current = await createSwitchRig()
    const switchSend = current.send('Move to Codex', undefined, {
      targetSelection: { agent: 'codex', options: { model: 'gpt-6.2-sol', effort: 'high' } }
    })
    expect(await switchSend.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls).toHaveLength(1))
    await current.settleAccepted(switchSend.id, 'codex-1')
    await waitForIdleLoop(current)

    const dispatchBefore = current.dispatch.mock.calls.length
    const staleSend = current.send('Delayed send from Claude UI', undefined, {
      fence: currentFence(current),
      carried: { model: 'claude-opus-4-8', effort: 'max' },
      optionsAgent: 'claude'
    })
    expect(await staleSend.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(dispatchBefore + 1))
    expect(current.dispatch.mock.calls[dispatchBefore]![0].executionOptions?.model).not.toBe(
      'claude-opus-4-8'
    )
  })

  it('projects the switched live agent onto mobile structured tab summaries', () => {
    const projected = withStructuredChatStatus(
      {
        type: 'agent-session',
        id: 'tab-1',
        title: 'Claude',
        sessionId: SESSION,
        agent: 'claude',
        isActive: true
      },
      'wt-1',
      () => [
        {
          paneKey: `chat:${SESSION}`,
          connectionId: null,
          worktreeId: 'wt-1',
          state: 'done',
          agentType: 'codex',
          prompt: '',
          stateStartedAt: 2_000,
          receivedAt: 2_000
        }
      ]
    )
    expect(projected.agent).toBe('codex')
  })

  it('recovers earlier user prompt and assistant prose on first harness switch behind a 300-tool-call tail', async () => {
    const current = await createSwitchRig()
    const firstId = await current.workingSend()
    await appendAssistantReply(
      current,
      'claude',
      'Billing retry uses exponential backoff.',
      'turn-1'
    )
    for (let i = 0; i < 300; i++) {
      current.providerEvents().appendItem(
        { provider: 'claude', sessionId: THREAD, uuid: `tool-tail-${i}` },
        {
          kind: 'tool-call',
          name: 'shell',
          callId: `call-${i}`,
          input: { command: `check-${i}` },
          state: 'completed',
          output: { head: 'ok', byteLength: 2, digest: `d-${i}`, truncated: false }
        },
        { turnScope: AGENT_JOURNAL_THREAD_SCOPE }
      )
    }
    await current.host.flushStreamedEvents(SESSION)
    await current.settleAccepted(firstId, 'one')
    await waitForIdleLoop(current)

    const dispatchBefore = current.dispatch.mock.calls.length
    const followUp = current.send('Summarize the retry limits', undefined, {
      targetSelection: { agent: 'codex' }
    })
    expect(await followUp.result).toMatchObject({ ok: true })
    await eventually(() => expect(current.dispatch.mock.calls.length).toBe(dispatchBefore + 1))

    const sentPrompt = dispatchedText(current.dispatch.mock.calls[dispatchBefore]!)
    expect(sentPrompt).toContain('[user] work on this')
    expect(sentPrompt).toContain('Billing retry uses exponential backoff.')
    expect(sentPrompt).toContain('Summarize the retry limits')
  })
})
