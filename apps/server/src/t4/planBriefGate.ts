// oxlint-disable effecttsgo/node-builtin-import -- short hook subprocess per held Plan card, outside adapter layers.
// oxlint-disable effecttsgo/global-timers -- the hook's own kill timer, inside a plain Promise.
/**
 * t4 fork (AI-552): hold new USA-RS message-mode cards containing a Plan until the asking turn's
 * complete final brief is available, then pass the full brief and questions (including option
 * previews) to `/defaults/lib/claude-ui-gate` (`tool_name: "t4_plan_brief"`) before exposing the
 * card or replacing any open card.
 */
import * as NodePath from "node:path";

import {
  MessageId,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2TurnItem,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";

import { formatGuardQuestions, type GuardQuestion, refusalOf } from "./codexAskGuard.ts";
import * as LaunchProcess from "./launchProcess.ts";
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";
import * as T4Store from "./T4Store.ts";

const DEFAULT_PLAN_BRIEF_GATE_COMMAND = "/defaults/lib/claude-ui-gate";
const DEFAULT_PLAN_BRIEF_TIMEOUT_MS = 30_000;
const PLAN_BRIEF_REFUSAL_MESSAGE_PREFIX = "message:t4-plan-brief-refusal:";

export const PLAN_BRIEF_MAX_REFUSAL_REPAIRS = 2;
export const PLAN_BRIEF_MAX_ERROR_REPAIRS = 1;

type HeldPlanTurnItem = Extract<OrchestrationV2TurnItem, { readonly type: "user_input_request" }>;

export interface HeldPlanCard {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly driver: ProviderDriverKind;
  readonly providerInstanceId: ProviderInstanceId;
  readonly providerSessionId: ProviderSessionId | null;
  readonly cwd: string | null;
  readonly node: OrchestrationV2ExecutionNode;
  readonly runtimeRequest: OrchestrationV2RuntimeRequest;
  readonly turnItem: HeldPlanTurnItem;
  readonly prevHeldAskAt?: number;
  /** AI-850: its turn has ended, but the background wake that asked it still has its own to come. */
  readonly waitsForWake?: true;
}

type NewHeldPlanCard = Omit<HeldPlanCard, "prevHeldAskAt" | "waitsForWake">;

/**
 * AI-888: what is saved about a thread's last held card. The card itself is in memory only, so this
 * is what still says that one was asked after its turn was cut. `T4MissingBriefs` removes it.
 */
const HeldPlanMark = Schema.Struct({
  threadId: ThreadId,
  runId: RunId,
  requestId: RuntimeRequestId,
  askedAt: Schema.Finite,
});
export type HeldPlanMark = typeof HeldPlanMark.Type;
const HeldPlanMarkJson = Schema.fromJsonString(HeldPlanMark);
const decodeMark = Schema.decodeUnknownOption(HeldPlanMarkJson);
const encodeMark = Schema.encodeSync(HeldPlanMarkJson);
const MARK_PREFIX = "held-plan:";
const marksOf = (threadId: ThreadId) => `${MARK_PREFIX}${threadId}|`;
const markKey = (threadId: ThreadId, requestId: RuntimeRequestId) =>
  `${marksOf(threadId)}${requestId}|`;

type PlanBriefGateDecision =
  | { readonly decision: "allow" }
  | {
      readonly decision: "deny";
      readonly reason: string;
      readonly kind: "refusal" | "error";
    };

const isUsaRsPlanBriefClient = (env: NodeJS.ProcessEnv = process.env): boolean => {
  const client = env.T4_CLIENT?.trim();
  if (client) return client === "usa-rs";
  return env.T4_LABEL?.trim() === "t4-usa-rs";
};

const hasPlanQuestion = (questions: ReadonlyArray<{ readonly header?: string | null }>): boolean =>
  questions.some((question) => (question.header ?? "").trim().toLowerCase() === "plan");

export const shouldHoldPlanCard = (
  questions: ReadonlyArray<{ readonly header?: string | null }>,
  env: NodeJS.ProcessEnv = process.env,
): boolean => isUsaRsPlanBriefClient(env) && hasPlanQuestion(questions);

const planBriefGateCommand = (env: NodeJS.ProcessEnv = process.env): string => {
  const override = env.T4_PLAN_BRIEF_GUARD?.trim();
  if (override) return override;
  const raw = env.T4_CODEX_ASK_GUARD?.trim();
  if (raw) {
    const match = raw
      .split(",")
      .map((entry) => entry.trim())
      .find((entry) => entry.length > 0 && NodePath.basename(entry) === "claude-ui-gate");
    if (match !== undefined) return match;
  }
  return DEFAULT_PLAN_BRIEF_GATE_COMMAND;
};

const planBriefHookPayload = (input: {
  readonly threadId: string;
  readonly cwd: string;
  readonly questions: ReadonlyArray<GuardQuestion>;
  readonly brief: string;
}) => ({
  hook_event_name: "PreToolUse" as const,
  tool_name: "t4_plan_brief" as const,
  session_id: input.threadId,
  cwd: input.cwd,
  tool_input: {
    questions: formatGuardQuestions(input.questions),
    brief: input.brief,
  },
});

const serializePlanBriefHookPayload = (input: {
  readonly threadId: string;
  readonly cwd: string;
  readonly questions: ReadonlyArray<GuardQuestion>;
  readonly brief: string;
}): string => JSON.stringify(planBriefHookPayload(input));

const interpretHookResult = (input: {
  readonly stdout: string;
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly timedOut: boolean;
  readonly spawnErrorCode?: string;
}): PlanBriefGateDecision => {
  if (input.timedOut) {
    return {
      decision: "deny",
      kind: "error",
      reason:
        "The Plan brief check timed out before verifying this Plan. Run `ui-proof preflight` in the USA-RS worktree and retry.",
    };
  }
  if (input.spawnErrorCode !== undefined) {
    return {
      decision: "deny",
      kind: "error",
      reason: `Could not run the Plan brief check (${input.spawnErrorCode}). Verify the USA-RS worktree and \`ui-proof preflight\`, then retry.`,
    };
  }
  const refusal = refusalOf(input.stdout);
  if (refusal !== undefined) {
    return { decision: "deny", kind: "refusal", reason: refusal };
  }
  if (input.code !== 0 || input.signal !== null) {
    const exitDetail = input.signal !== null ? `signal ${input.signal}` : `exit ${input.code}`;
    return {
      decision: "deny",
      kind: "error",
      reason: `The Plan brief check failed (${exitDetail}). Run \`ui-proof preflight\` in the USA-RS worktree and retry.`,
    };
  }
  const trimmed = input.stdout.trim();
  if (trimmed.length === 0) {
    return { decision: "allow" };
  }
  try {
    const parsed = JSON.parse(trimmed) as {
      hookSpecificOutput?: { permissionDecision?: string; permissionDecisionReason?: string };
    };
    const decision = parsed.hookSpecificOutput;
    if (decision?.permissionDecision === "deny") {
      return {
        decision: "deny",
        kind: "refusal",
        reason:
          decision.permissionDecisionReason?.trim() ||
          "The Plan brief check refused this Plan card. Run `ui-proof preflight` in the USA-RS worktree and retry.",
      };
    }
    return { decision: "allow" };
  } catch {
    return {
      decision: "deny",
      kind: "error",
      reason:
        "The Plan brief check returned unreadable output. Run `ui-proof preflight` in the USA-RS worktree and retry.",
    };
  }
};

const runPlanBriefHook = (input: {
  readonly command: string;
  readonly threadId: string;
  readonly cwd: string;
  readonly questions: ReadonlyArray<GuardQuestion>;
  readonly brief: string;
  readonly env: NodeJS.ProcessEnv;
  readonly timeoutMs: number;
}): Promise<PlanBriefGateDecision> =>
  new Promise((resolve) => {
    const payload = serializePlanBriefHookPayload(input);
    let out = "";
    let settled = false;
    const done = (decision: PlanBriefGateDecision) => {
      if (!settled) {
        settled = true;
        resolve(decision);
      }
    };
    try {
      const child = LaunchProcess.spawn(input.command, [], {
        env: { ...input.env, T3CODE_THREAD_ID: input.threadId },
        stdio: ["pipe", "pipe", "ignore"],
      });
      const timer = setTimeout(() => {
        child.kill("SIGKILL");
        done(interpretHookResult({ stdout: out, code: null, signal: "SIGKILL", timedOut: true }));
      }, input.timeoutMs);
      child.stdout.on("data", (chunk: Buffer) => {
        out += chunk.toString("utf8");
      });
      child.on("error", (error: NodeJS.ErrnoException) => {
        clearTimeout(timer);
        done(
          interpretHookResult({
            stdout: out,
            code: null,
            signal: null,
            timedOut: false,
            spawnErrorCode: error.code ?? error.name ?? "error",
          }),
        );
      });
      child.on("close", (code, signal) => {
        clearTimeout(timer);
        done(interpretHookResult({ stdout: out, code, signal, timedOut: false }));
      });
      child.stdin.on("error", () => undefined);
      child.stdin.end(payload);
    } catch (error) {
      const code =
        typeof error === "object" && error !== null && "code" in error
          ? String((error as { code?: unknown }).code)
          : "spawn_error";
      done(
        interpretHookResult({
          stdout: out,
          code: null,
          signal: null,
          timedOut: false,
          spawnErrorCode: code,
        }),
      );
    }
  });

/**
 * Checks a completed Plan card and brief against `/defaults/lib/claude-ui-gate`.
 * Unlike `codexAskGuard`, hook errors, non-zero exits, and timeouts fail closed.
 */
export const planBriefGuard = Effect.fn("t4.planBriefGuard")(function* (input: {
  readonly threadId: string;
  readonly cwd: string;
  readonly questions: ReadonlyArray<GuardQuestion>;
  readonly brief: string;
  readonly env?: NodeJS.ProcessEnv;
  readonly timeoutMs?: number;
}) {
  const env = input.env ?? process.env;
  const command = planBriefGateCommand(env);
  const timeoutMs = input.timeoutMs ?? DEFAULT_PLAN_BRIEF_TIMEOUT_MS;

  // t4 fork (AI-770): run Plan brief hook on the thread's Session Box, waking BEFORE starting timeout.
  const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
  if (Option.isSome(boxesOpt)) {
    const box =
      (yield* boxesOpt.value.getBoxForThread(input.threadId)) ??
      (input.cwd ? yield* boxesOpt.value.getBoxForPath(input.cwd) : null);
    if (box !== null && box.state !== "terminated") {
      const ready = yield* boxesOpt.value
        .ensureBoxReady(box.boxId)
        .pipe(Effect.orElseSucceed(() => null));
      if (ready === null) {
        return interpretHookResult({
          stdout: "",
          code: null,
          signal: null,
          timedOut: false,
          spawnErrorCode: "session_box_unavailable",
        });
      }
      const payload = serializePlanBriefHookPayload(input);
      const runResult = yield* boxesOpt.value
        .runCommand(ready.box.boxId, {
          command,
          args: [],
          cwd: input.cwd || ready.box.worktreePath,
          env: { T3CODE_THREAD_ID: input.threadId },
          cgroup: "work",
          stdin: payload,
          timeoutMs,
          wakeIfStopped: false,
        })
        .pipe(
          Effect.map((res) =>
            res === null
              ? interpretHookResult({
                  stdout: "",
                  code: null,
                  signal: null,
                  timedOut: false,
                  spawnErrorCode: "session_box_unavailable",
                })
              : interpretHookResult({
                  stdout: res.stdout,
                  code: res.code,
                  signal: res.signal,
                  timedOut: res.timedOut,
                }),
          ),
          Effect.orElseSucceed(() =>
            interpretHookResult({
              stdout: "",
              code: null,
              signal: null,
              timedOut: false,
              spawnErrorCode: "remote_spawn_error",
            }),
          ),
        );
      return runResult;
    }
  }

  return yield* Effect.promise(() =>
    runPlanBriefHook({
      command,
      threadId: input.threadId,
      cwd: input.cwd,
      questions: input.questions,
      brief: input.brief,
      env,
      timeoutMs,
    }),
  );
});

/** Whether a turn started by this message was told that the card was not posted. */
export const isPlanBriefRepairOf = (messageId: string, requestId: RuntimeRequestId): boolean =>
  messageId.startsWith(PLAN_BRIEF_REFUSAL_MESSAGE_PREFIX) && messageId.endsWith(`:${requestId}`);

export const planBriefRepairMessageId = (requestId: RuntimeRequestId, attempt: number): MessageId =>
  MessageId.make(`${PLAN_BRIEF_REFUSAL_MESSAGE_PREFIX}a${attempt}:${requestId}`);

export const parsePlanBriefRepairAttempt = (messageId: string | null | undefined): number => {
  if (!messageId || !messageId.startsWith(PLAN_BRIEF_REFUSAL_MESSAGE_PREFIX)) return 0;
  const match = /^a(\d+):/.exec(messageId.slice(PLAN_BRIEF_REFUSAL_MESSAGE_PREFIX.length));
  if (!match) return 0;
  const parsed = Number.parseInt(match[1]!, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 0;
};

export const PLAN_BRIEF_TURN_LOST_REASON =
  "The turn that held this Plan card ended before its brief was written.";

export const PLAN_BRIEF_CUT_REASON =
  "The turn that asked it was cut off before T3 could check its brief.";

export const formatPlanBriefRepairNotice = (reason: string): string =>
  "(From t4, not the user) Your Plan card was not posted to the user, and this message is not " +
  "the user's answer. Any previously open card was left unchanged.\n\n" +
  `Reason: ${reason.trim()}\n\n` +
  "Fix the issue above, then post the Plan card again with its complete final brief.";

export const formatPlanBriefLoopStoppedNotice = (reason: string): string =>
  `Plan card was not posted to the user after repeated checks failed (${reason.trim()}). ` +
  "Automatic repair retries stopped to avoid a loop; any previously open card was left unchanged.";

const holdKey = (threadId: ThreadId, runId: RunId): string => `${threadId}\0${runId}`;

export class T4PlanBriefHold extends Context.Service<
  T4PlanBriefHold,
  {
    readonly hold: (card: NewHeldPlanCard) => Effect.Effect<void>;
    /** The thread's held card, if the end of this turn decides it. It stays held. */
    readonly peek: (threadId: ThreadId, runId: RunId) => Effect.Effect<HeldPlanCard | undefined>;
    readonly waitForWake: (threadId: ThreadId, runId: RunId) => Effect.Effect<void>;
    /** Takes the card to check it. Until the scope closes, `isHeld` still says it is held. */
    readonly take: (
      threadId: ThreadId,
      runId: RunId,
    ) => Effect.Effect<HeldPlanCard | undefined, never, Scope.Scope>;
    readonly isHeld: (requestId: RuntimeRequestId) => Effect.Effect<boolean>;
    readonly discard: (threadId: ThreadId, runId: RunId) => Effect.Effect<void>;
    /** Drops the thread's card and its mark: another question took its place, or it was withdrawn. */
    readonly discardOlder: (threadId: ThreadId, upToMs: number) => Effect.Effect<void>;
    readonly hasNewer: (threadId: ThreadId, afterMs: number) => Effect.Effect<boolean>;
    readonly recordRefusal: (threadId: ThreadId, attempt: number) => Effect.Effect<void>;
    readonly refusalCount: (threadId: ThreadId) => Effect.Effect<number>;
    readonly clearRefusals: (threadId: ThreadId) => Effect.Effect<void>;
    /** The last held card of each thread, until its mark is removed. */
    readonly marks: Effect.Effect<ReadonlyArray<HeldPlanMark>>;
    readonly forgetMark: (threadId: ThreadId, requestId: RuntimeRequestId) => Effect.Effect<void>;
  }
>()("t3/t4/planBriefGate/T4PlanBriefHold") {}

export const layer = Layer.effect(
  T4PlanBriefHold,
  Effect.gen(function* () {
    const heldByRun = yield* Ref.make(new Map<string, HeldPlanCard>());
    const beingChecked = yield* Ref.make<ReadonlySet<RuntimeRequestId>>(new Set());
    const refusalsByThread = yield* Ref.make(new Map<ThreadId, number>());
    // Only the running server provides it (`layerPlanBriefHold`); elsewhere no mark is kept.
    const store = Option.getOrUndefined(yield* Effect.serviceOption(T4Store.T4Store));

    const forgetMarks = (threadId: ThreadId, keyPrefix: string) =>
      store === undefined
        ? Effect.void
        : store
            .deleteMeta(keyPrefix)
            .pipe(
              Effect.catchCause((cause) =>
                Effect.logWarning("t4: a held Plan card's mark stays", { threadId, cause }),
              ),
            );

    const hold = Effect.fn("T4PlanBriefHold.hold")(function* (card: NewHeldPlanCard) {
      const { threadId } = card;
      if (store !== undefined) {
        const requestId = card.runtimeRequest.id;
        const askedAt = DateTime.toEpochMillis(card.runtimeRequest.createdAt);
        yield* store.deleteMeta(marksOf(threadId)).pipe(
          Effect.andThen(
            store.setMeta(
              markKey(threadId, requestId),
              encodeMark({ threadId, runId: card.runId, requestId, askedAt }),
            ),
          ),
          Effect.catchCause((cause) =>
            Effect.logWarning("t4: a held Plan card could not be marked", { threadId, cause }),
          ),
        );
      }
      yield* Ref.update(heldByRun, (current) => {
        const next = new Map(current);
        const key = holdKey(card.threadId, card.runId);
        const existing = next.get(key);
        // Drop any stale held card from an earlier run on the same thread.
        for (const [entryKey, entry] of next) {
          if (entry.threadId === card.threadId && entryKey !== key) {
            next.delete(entryKey);
          }
        }
        const prevHeldAskAt =
          existing === undefined
            ? undefined
            : Math.max(
                DateTime.toEpochMillis(existing.runtimeRequest.createdAt),
                existing.prevHeldAskAt ?? Number.NEGATIVE_INFINITY,
              );
        next.set(key, prevHeldAskAt === undefined ? card : { ...card, prevHeldAskAt });
        return next;
      });
    });

    const peek = Effect.fn("T4PlanBriefHold.peek")(function* (threadId: ThreadId, runId: RunId) {
      const current = yield* Ref.get(heldByRun);
      // `hold` leaves one card per thread, so a waiting one is the only one.
      return (
        current.get(holdKey(threadId, runId)) ??
        [...current.values()].find(
          (card) => card.threadId === threadId && card.waitsForWake === true,
        )
      );
    });

    const waitForWake = Effect.fn("T4PlanBriefHold.waitForWake")(function* (
      threadId: ThreadId,
      runId: RunId,
    ) {
      yield* Ref.update(heldByRun, (current) => {
        const key = holdKey(threadId, runId);
        const card = current.get(key);
        return card === undefined || card.waitsForWake === true
          ? current
          : new Map(current).set(key, { ...card, waitsForWake: true });
      });
    });

    const take = Effect.fn("T4PlanBriefHold.take")(function* (threadId: ThreadId, runId: RunId) {
      const card = (yield* Ref.get(heldByRun)).get(holdKey(threadId, runId));
      if (card === undefined) return undefined;
      const requestId = card.runtimeRequest.id;
      yield* Effect.acquireRelease(
        Ref.update(beingChecked, (current) => new Set(current).add(requestId)),
        () =>
          Ref.update(
            beingChecked,
            (current) => new Set([...current].filter((id) => id !== requestId)),
          ),
      );
      return yield* Ref.modify(heldByRun, (current) => {
        const key = holdKey(threadId, runId);
        const taken = current.get(key);
        if (taken === undefined) return [undefined, current] as const;
        const next = new Map(current);
        next.delete(key);
        return [taken, next] as const;
      });
    });

    const isHeld = Effect.fn("T4PlanBriefHold.isHeld")(function* (requestId: RuntimeRequestId) {
      const current = yield* Ref.get(heldByRun);
      return (
        [...current.values()].some((card) => card.runtimeRequest.id === requestId) ||
        (yield* Ref.get(beingChecked)).has(requestId)
      );
    });

    const discard = Effect.fn("T4PlanBriefHold.discard")(function* (
      threadId: ThreadId,
      runId: RunId,
    ) {
      yield* Ref.update(heldByRun, (current) => {
        const key = holdKey(threadId, runId);
        if (!current.has(key)) return current;
        const next = new Map(current);
        next.delete(key);
        return next;
      });
    });

    const discardOlder = Effect.fn("T4PlanBriefHold.discardOlder")(function* (
      threadId: ThreadId,
      upToMs: number,
    ) {
      yield* Ref.update(heldByRun, (current) => {
        let next: Map<string, HeldPlanCard> | undefined;
        for (const [key, entry] of current) {
          if (
            entry.threadId === threadId &&
            DateTime.toEpochMillis(entry.runtimeRequest.createdAt) <= upToMs
          ) {
            next ??= new Map(current);
            next.delete(key);
          }
        }
        return next ?? current;
      });
      yield* forgetMarks(threadId, marksOf(threadId));
    });

    const hasNewer = Effect.fn("T4PlanBriefHold.hasNewer")(function* (
      threadId: ThreadId,
      afterMs: number,
    ) {
      const current = yield* Ref.get(heldByRun);
      for (const entry of current.values()) {
        if (
          entry.threadId === threadId &&
          DateTime.toEpochMillis(entry.runtimeRequest.createdAt) > afterMs
        ) {
          return true;
        }
      }
      return false;
    });

    const recordRefusal = Effect.fn("T4PlanBriefHold.recordRefusal")(function* (
      threadId: ThreadId,
      attempt: number,
    ) {
      yield* Ref.update(refusalsByThread, (current) => {
        const next = new Map(current);
        next.set(threadId, Math.max(attempt, current.get(threadId) ?? 0));
        return next;
      });
    });

    const refusalCount = Effect.fn("T4PlanBriefHold.refusalCount")(function* (threadId: ThreadId) {
      return (yield* Ref.get(refusalsByThread)).get(threadId) ?? 0;
    });

    const clearRefusals = Effect.fn("T4PlanBriefHold.clearRefusals")(function* (
      threadId: ThreadId,
    ) {
      yield* Ref.update(refusalsByThread, (current) => {
        if (!current.has(threadId)) return current;
        const next = new Map(current);
        next.delete(threadId);
        return next;
      });
    });

    const marks = Effect.gen(function* () {
      if (store === undefined) return [];
      const rows = yield* store.metaByPrefix(MARK_PREFIX);
      return [...rows.values()].flatMap((raw) => Option.toArray(decodeMark(raw)));
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("t4: the marks of held Plan cards could not be read", { cause }).pipe(
          Effect.as([]),
        ),
      ),
    );

    const forgetMark = Effect.fn("T4PlanBriefHold.forgetMark")(function* (
      threadId: ThreadId,
      requestId: RuntimeRequestId,
    ) {
      yield* forgetMarks(threadId, markKey(threadId, requestId));
    });

    return T4PlanBriefHold.of({
      hold,
      peek,
      waitForWake,
      take,
      isHeld,
      discard,
      discardOlder,
      hasNewer,
      recordRefusal,
      refusalCount,
      clearRefusals,
      marks,
      forgetMark,
    });
  }),
);
