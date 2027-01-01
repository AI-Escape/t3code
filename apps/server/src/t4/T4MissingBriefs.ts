/**
 * t4 fork (AI-878): asks a session at rest for the brief its open question card still lacks. Only a
 * turn that goes on for the card can give it one (`questionBrief.ts`), and after a cut any other
 * message can wake the session first, so the card stayed locked until someone pressed Resume.
 */
import { MessageId, type OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { isThreadProviderBlocked } from "./limitCapacity.ts";
import { isNonBlockingMessageQuestion, readOpenCard } from "./openQuestionBrief.ts";
import { briefResumeMessagePrefix } from "./questionBrief.ts";
import * as T4Delivery from "./T4Delivery.ts";
import { isRetired, isRunning, isSnoozed, lastActivityMs } from "./T4Threads.ts";

/** A turn's end can be saved just before the wake that follows it. */
const AT_REST_MS = 60_000;
/** Each ask starts a session, so after a long outage they go out over a few minutes. */
const ASKS_PER_SWEEP = 3;

export const MISSING_BRIEF_NOTE =
  "(Thread tools: your open question card has no finished brief, so the user can't approve it. " +
  "Your final reply to this message becomes the brief on the card. Write all of it, also if you " +
  "wrote it in an earlier turn, because the card can't show that one: everything they decide from, " +
  "with the screenshots or videos a UI card needs. Don't ask the question again.)";

/** The thread's card and last turn: one pair is judged once. */
const cardKey = (thread: OrchestrationV2ThreadShell) =>
  `${thread.pendingRuntimeRequest?.id ?? ""}|${thread.latestRunId ?? ""}`;

/** A stopped turn stays stopped, and a failed one has its own retry, which asks for the brief. */
const restsWithCard = (thread: OrchestrationV2ThreadShell, now: number): boolean =>
  isNonBlockingMessageQuestion(thread.pendingRuntimeRequest) &&
  thread.status === "completed" &&
  !isRunning(thread) &&
  thread.deletedAt === null &&
  !isRetired(thread) &&
  !isSnoozed(thread, now) &&
  now - lastActivityMs(thread) >= AT_REST_MS &&
  !isThreadProviderBlocked(thread, now);

const judged = new Map<string, string>();

export const sweep = Effect.gen(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const delivery = yield* T4Delivery.T4Delivery;
  const crypto = yield* SecureRandom.SecureRandom;
  const snapshot = yield* threads.getShellSnapshot({
    location: "active",
    pendingRuntimeRequestOnly: true,
  });
  const now = yield* Clock.currentTimeMillis;
  const waiting = new Set<string>(snapshot.threads.map((thread) => thread.id));
  for (const id of judged.keys()) if (!waiting.has(id)) judged.delete(id);

  let asked = 0;
  for (const thread of snapshot.threads) {
    if (asked >= ASKS_PER_SWEEP) return;
    const key = cardKey(thread);
    if (!restsWithCard(thread, now) || judged.get(thread.id) === key) continue;
    const card = yield* readOpenCard(threads, thread);
    if (card === undefined || card.briefStatus === "pending") continue;
    const prefix = briefResumeMessagePrefix(card.requestId);
    const answeredAnAsk = card.runs.some(
      (run) => run.status === "completed" && run.userMessageId.startsWith(prefix),
    );
    // Without its turns an ask already answered can't be seen, and it would be asked every time.
    if (card.briefStatus === "ready" || answeredAnAsk || card.runs.length === 0) {
      judged.set(thread.id, key);
      continue;
    }
    const sent = yield* delivery
      .deliver({
        target: thread,
        text: MISSING_BRIEF_NOTE,
        messageId: MessageId.make(`${prefix}${yield* crypto.uuidV4().pipe(Effect.orDie)}`),
        force: true,
        createdBy: "system",
        creationSource: "server",
        stillCurrent: Effect.gen(function* () {
          const fresh = yield* threads
            .getThreadShell(thread.id)
            .pipe(Effect.orElseSucceed(() => null));
          return (
            fresh !== null &&
            cardKey(fresh) === key &&
            restsWithCard(fresh, yield* Clock.currentTimeMillis)
          );
        }),
      })
      .pipe(Effect.isSuccess);
    if (!sent) continue;
    judged.set(thread.id, key);
    asked += 1;
    yield* Effect.logInfo("t4: asked for a question card's missing brief", {
      threadId: thread.id,
      requestId: card.requestId,
    });
  }
}).pipe(Effect.ignoreCause({ log: true }));
