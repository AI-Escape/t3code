/**
 * t4 fork: asks a session at rest for what a cut turn took from its question card: the brief of an
 * open card, which an ordinary turn can't give it (AI-878), or a `Plan` card that was held in memory
 * and so was never posted (`planBriefGate.ts`, AI-888).
 */
import {
  MessageId,
  type OrchestrationV2ThreadShell,
  type RuntimeRequestId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { isThreadProviderBlocked } from "./limitCapacity.ts";
import { isNonBlockingMessageQuestion, readOpenCard } from "./openQuestionBrief.ts";
import * as T4PlanBriefGate from "./planBriefGate.ts";
import { briefResumeMessagePrefix } from "./questionBrief.ts";
import * as T4Delivery from "./T4Delivery.ts";
import { STALL_RECOVERY_REASON } from "./T4Stalls.ts";
import {
  hasBlockingRuntimeRequest,
  isRetired,
  isRunning,
  isSnoozed,
  lastActivityMs,
} from "./T4Threads.ts";

type Shell = OrchestrationV2ThreadShell;

/** A turn's end can be saved just before the wake that follows it. */
const AT_REST_MS = 60_000;
/** Each ask starts a session, so after a long outage they go out over a few minutes. */
const ASKS_PER_SWEEP = 3;

export const MISSING_BRIEF_NOTE =
  "(Thread tools: your open question card has no finished brief, so the user can't approve it. " +
  "Your final reply to this message becomes the brief on the card. Write all of it, also if you " +
  "wrote it in an earlier turn, because the card can't show that one: everything they decide from, " +
  "with the screenshots or videos a UI card needs. Don't ask the question again.)";

/** A card lost in every turn that asks it stays lost, as after a hook that stops each of them. */
const LOST_IN_A_ROW = 3;

const ASK_AGAIN_PREFIX = "t4:plan-card-again:";
const askAgainPrefix = (requestId: RuntimeRequestId) => `${ASK_AGAIN_PREFIX}${requestId}:`;

/** The thread's card and last turn: one pair is judged once. */
const cardKey = (thread: Shell) =>
  `${thread.pendingRuntimeRequest?.id ?? ""}|${thread.latestRunId ?? ""}`;

/** A stopped turn stays stopped, and a failed one has its own retry. */
const isAtRest = (thread: Shell, now: number): boolean =>
  thread.status === "completed" &&
  !isRunning(thread) &&
  !hasBlockingRuntimeRequest(thread) &&
  thread.deletedAt === null &&
  !isRetired(thread) &&
  !isSnoozed(thread, now) &&
  now - lastActivityMs(thread) >= AT_REST_MS &&
  !isThreadProviderBlocked(thread, now);

/**
 * Whether the card `mark` stands for, no longer held, was never posted and the session still has to
 * ask it. Its turn can read as completed: a restart can fall before the check, and a provider can
 * end a turn early and still report it completed.
 */
const isLost = Effect.fn("t4.isLostPlanCard")(function* (
  threads: ThreadManagementService.ThreadManagementServiceShape,
  thread: Shell,
  mark: T4PlanBriefGate.HeldPlanMark,
) {
  const target = { projectId: thread.projectId, threadId: thread.id };
  const { runs, runtimeRequests, turnItems } = yield* threads.getProjectThreadRecords(
    target,
    ["runs", "runtimeRequests", "turnItems"],
    { turnItemTypes: ["run_interrupt_request"], turnItemRunIds: [mark.runId] },
  );
  const postedOrReplaced = runtimeRequests.some(
    (request) =>
      request.kind === "user_input" &&
      (request.id === mark.requestId || DateTime.toEpochMillis(request.createdAt) > mark.askedAt),
  );
  const stopped = turnItems.some(
    (item) =>
      item.type === "run_interrupt_request" &&
      item.status !== "cancelled" &&
      item.message !== STALL_RECOVERY_REASON,
  );
  // The session was told and ended that turn without the question, so it no longer wants it.
  const toldAlready = runs.some(
    (run) =>
      run.status === "completed" &&
      (run.userMessageId.startsWith(askAgainPrefix(mark.requestId)) ||
        T4PlanBriefGate.isPlanBriefRepairOf(run.userMessageId, mark.requestId)),
  );
  const rewound = runs.some((run) => run.id === mark.runId && run.status === "rolled_back");
  const newestFirst = runs.toSorted((left, right) => right.ordinal - left.ordinal);
  const lostInARow = newestFirst
    .slice(0, LOST_IN_A_ROW)
    .filter((run) => run.userMessageId.startsWith(ASK_AGAIN_PREFIX)).length;
  if (postedOrReplaced || stopped || rewound || toldAlready) return false;
  if (lostInARow === LOST_IN_A_ROW) {
    yield* Effect.logWarning("t4: stopped asking for a Plan card that is lost every time", {
      threadId: thread.id,
      requestId: mark.requestId,
    });
    return false;
  }
  const since = runs.filter(
    (run) => run.completedAt !== null && DateTime.toEpochMillis(run.completedAt) > mark.askedAt,
  );
  const { messages } = yield* threads.getProjectThreadRecords(target, ["messages"], {
    messageRoles: ["user"],
    messageRunIds: since.map((run) => run.id),
  });
  return !messages.some(
    (message) =>
      message.createdBy === "user" && DateTime.toEpochMillis(message.createdAt) > mark.askedAt,
  );
});

/** What was judged or asked per thread, by its card and last turn. */
const judgedBriefs = new Map<string, string>();
const askedAgain = new Map<string, string>();

const keepOnly = (judged: Map<string, string>, ids: ReadonlySet<string>) => {
  for (const id of judged.keys()) if (!ids.has(id)) judged.delete(id);
};

export const sweep = Effect.gen(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const delivery = yield* T4Delivery.T4Delivery;
  const held = yield* T4PlanBriefGate.T4PlanBriefHold;
  const crypto = yield* SecureRandom.SecureRandom;
  const now = yield* Clock.currentTimeMillis;

  let sent = 0;
  const ask = Effect.fnUntraced(function* (thread: Shell, prefix: string, text: string) {
    const delivered = yield* delivery
      .deliver({
        target: thread,
        text,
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
            cardKey(fresh) === cardKey(thread) &&
            isAtRest(fresh, yield* Clock.currentTimeMillis)
          );
        }),
      })
      .pipe(Effect.isSuccess);
    if (delivered) sent += 1;
    return delivered;
  });

  const marks = yield* held.marks;
  keepOnly(askedAgain, new Set(marks.map((mark) => mark.threadId)));
  const lostIn = new Set<string>();
  for (const mark of marks) {
    if (sent >= ASKS_PER_SWEEP) return;
    const { threadId, requestId } = mark;
    const thread = yield* threads
      .getThreadShell(threadId)
      .pipe(Effect.orElseSucceed(() => undefined));
    if (thread === undefined) continue;
    if (thread === null || thread.deletedAt !== null || isRetired(thread)) {
      yield* held.forgetMark(threadId, requestId);
      continue;
    }
    if (!isAtRest(thread, now) || askedAgain.get(threadId) === cardKey(thread)) continue;
    // It waits for the background turn that asked it (AI-850), or its check is still running.
    if (yield* held.isHeld(requestId)) continue;
    const lost = yield* isLost(threads, thread, mark).pipe(Effect.orElseSucceed(() => undefined));
    if (lost === undefined) continue;
    if (!lost) {
      yield* held.forgetMark(threadId, requestId);
      continue;
    }
    lostIn.add(threadId);
    const text = T4PlanBriefGate.formatPlanBriefRepairNotice(T4PlanBriefGate.PLAN_BRIEF_CUT_REASON);
    if (!(yield* ask(thread, askAgainPrefix(requestId), text))) continue;
    askedAgain.set(threadId, cardKey(thread));
    yield* Effect.logInfo("t4: asked for a Plan card its cut turn had lost", {
      threadId,
      requestId,
    });
  }

  const snapshot = yield* threads.getShellSnapshot({
    location: "active",
    pendingRuntimeRequestOnly: true,
  });
  keepOnly(judgedBriefs, new Set(snapshot.threads.map((thread) => thread.id)));
  for (const thread of snapshot.threads) {
    if (sent >= ASKS_PER_SWEEP) return;
    const key = cardKey(thread);
    // A lost card replaces the open one, so that is the one to ask for.
    if (lostIn.has(thread.id) || judgedBriefs.get(thread.id) === key) continue;
    if (!isNonBlockingMessageQuestion(thread.pendingRuntimeRequest) || !isAtRest(thread, now)) {
      continue;
    }
    const card = yield* readOpenCard(threads, thread);
    if (card === undefined || card.briefStatus === "pending") continue;
    const prefix = briefResumeMessagePrefix(card.requestId);
    const answeredAnAsk = card.runs.some(
      (run) => run.status === "completed" && run.userMessageId.startsWith(prefix),
    );
    // Without its turns an ask already answered can't be seen, and it would be asked every time.
    if (card.briefStatus === "ready" || answeredAnAsk || card.runs.length === 0) {
      judgedBriefs.set(thread.id, key);
      continue;
    }
    if (!(yield* ask(thread, prefix, MISSING_BRIEF_NOTE))) continue;
    judgedBriefs.set(thread.id, key);
    yield* Effect.logInfo("t4: asked for a question card's missing brief", {
      threadId: thread.id,
      requestId: card.requestId,
    });
  }
}).pipe(Effect.ignoreCause({ log: true }));
