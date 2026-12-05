import { beforeEach, expect, it, vi } from 'vitest'

const release = vi.hoisted(() => ({ on: false }))
vi.mock(
  '../../../../../../shared/agent-session/lifecycle/provider-switch/agent-session-provider-switch-release',
  () => ({ isAgentSessionProviderSwitchReleased: () => release.on })
)

beforeEach(() => {
  release.on = false
})

it('hides the in-chat agent switch capability until released', async () => {
  vi.resetModules()
  const hidden =
    await import('../../../../../../shared/agent-session/capabilities/agent-session-runtime-capabilities')
  expect(hidden.AGENT_SESSION_RUNTIME_CAPABILITIES).not.toContain(
    'agent-session.switch-provider.v1'
  )

  release.on = true
  vi.resetModules()
  const shown =
    await import('../../../../../../shared/agent-session/capabilities/agent-session-runtime-capabilities')
  expect(shown.AGENT_SESSION_RUNTIME_CAPABILITIES).toContain('agent-session.switch-provider.v1')
})
