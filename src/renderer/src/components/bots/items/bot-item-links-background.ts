import { createContext, useContext, useMemo } from 'react'
import type { BotItemQuestionStepsSend } from '../../../../../shared/bots/use-bot-item-question-steps'
import type { NativeChatFileLinkContext } from '../../native-chat/links/actions/native-chat-file-link-context'

/** True where the item floats over the app (the Activity popover): its web links open their Orca browser
 *  tab in the background, so the workspace and focus stay put and the floating item stays open. */
export const BotItemLinksInBackgroundContext = createContext(false)

/** The item's link context, marked to open web links in the background where the item floats. */
export function useBotItemLinkContext(
  base: NativeChatFileLinkContext | null
): NativeChatFileLinkContext | null {
  const inBackground = useContext(BotItemLinksInBackgroundContext)
  return useMemo(
    () => (base && inBackground ? { ...base, openWebLinksInBackground: true } : base),
    [base, inBackground]
  )
}

/** Where the item floats: called once an answer to its question is sent, so the popover closes. */
export const BotItemAnswerSentContext = createContext<(() => void) | null>(null)

/** `send`, then where the item floats, closes it after an answer; a comment of its own (`plain`)
 *  answers no question and keeps it open. A failed send still shows as a toast and on the item. */
export function useBotItemAnswerSend(send: BotItemQuestionStepsSend): BotItemQuestionStepsSend {
  const answerSent = useContext(BotItemAnswerSentContext)
  return (text, paths, questionId, plain, ...rest) => {
    send(text, paths, questionId, plain, ...rest)
    if (plain !== true) {
      answerSent?.()
    }
  }
}
