import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  type OrchestrationV2ThreadShell,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { briefResumeMessagePrefix } from "./questionBrief.ts";
import * as T4PlanBriefGate from "./planBriefGate.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4MissingBriefs from "./T4MissingBriefs.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const NOW = Date.UTC(2027, 0, 1, 23);
const minutesAgo = (minutes: number) => DateTime.makeUnsafe(NOW - minutes * 60_000);
const requestId = RuntimeRequestId.make("req-theme-card");

interface Turn {
  readonly status: string;
  readonly endedMinutesAgo: number;
  readonly reply: string;
  readonly userMessageId?: string;
  /** Who wrote the message that started it. A script signs as the user. */
  readonly from?: "user" | "script";
  /** The reply was finished this long before the turn ended. */
  readonly silentMinutes?: number;
  readonly workAfterReply?: boolean;
}

/** A session whose first turn asked the question, with the turns given. */
const session = (
  name: string,
  turns: ReadonlyArray<Turn>,
  shell: Partial<OrchestrationV2ThreadShell> = {},
) => {
  const threadId = ThreadId.make(`t4-${name}`);
  const runId = (index: number) => RunId.make(`run:${name}:${index + 1}`);
  const last = turns.length - 1;
  const thread = {
    ...liveThreadShell(threadId, { activeRunId: null }),
    status: turns[last]!.status,
    latestRunId: runId(last),
    latestRunCompletedAt: minutesAgo(turns[last]!.endedMinutesAgo),
    latestRunRequestedAt: minutesAgo(turns[last]!.endedMinutesAgo + 1),
    latestUserMessageAt: minutesAgo(turns[last]!.endedMinutesAgo + 1),
    pendingRuntimeRequest: {
      id: requestId,
      kind: "user_input",
      createdAt: minutesAgo(180),
      blocking: false,
    },
    ...shell,
  } as OrchestrationV2ThreadShell;
  const records = {
    runs: turns.map((turn, index) => ({
      id: runId(index),
      threadId,
      ordinal: index + 1,
      status: turn.status,
      userMessageId: turn.userMessageId ?? `user-${index}`,
      completedAt: minutesAgo(turn.endedMinutesAgo),
    })),
    messages: turns.flatMap((turn, index) => [
      {
        id: MessageId.make(turn.from === "script" ? `t4:script:${index}` : `start-${index}`),
        runId: runId(index),
        role: "user",
        createdBy: turn.from === undefined ? "agent" : "user",
        text: "Go on.",
        streaming: false,
        createdAt: minutesAgo(turn.endedMinutesAgo + (turn.silentMinutes ?? 0) + 2),
      },
      {
        id: MessageId.make(`reply-${index}`),
        runId: runId(index),
        role: "assistant",
        createdBy: "agent",
        text: turn.reply,
        streaming: false,
        createdAt: minutesAgo(turn.endedMinutesAgo + (turn.silentMinutes ?? 0)),
      },
    ]),
    runtimeRequests: [
      {
        id: requestId,
        kind: "user_input",
        status: "pending",
        createdAt: minutesAgo(180),
        nativeRequestRef: null,
        responseCapability: { type: "message" },
      },
    ],
    turnItems: [
      {
        type: "user_input_request",
        id: TurnItemId.make("item-ask"),
        runId: runId(0),
        nodeId: NodeId.make("node-ask"),
        ordinal: 1,
        status: "running",
        requestId,
        questions: [{ id: "q1", header: "Question", question: "Go live?", options: [] }],
        updatedAt: minutesAgo(180),
      },
      ...turns.flatMap((turn, index) => {
        const at = minutesAgo(turn.endedMinutesAgo + (turn.silentMinutes ?? 0));
        const item = { runId: runId(index), status: "completed", completedAt: at, updatedAt: at };
        const messageId = MessageId.make(`reply-${index}`);
        return [
          { ...item, type: "assistant_message", ordinal: 2, messageId, text: turn.reply },
          ...(turn.workAfterReply ? [{ ...item, type: "command_execution", ordinal: 3 }] : []),
        ];
      }),
    ],
  };
  return { thread, records };
};

const storeLayer = T4Store.layer.pipe(
  Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer)),
);

const LIMIT = "You've hit your weekly limit · resets Jan 4, 4pm (America/Los_Angeles)";
const cutByLimit: Turn = { status: "failed", endedMinutesAgo: 179, reply: LIMIT };
const answeredSibling: Turn = { status: "completed", endedMinutesAgo: 5, reply: "Noted, thanks." };

const sweep = Effect.fnUntraced(function* (
  { thread, records }: ReturnType<typeof session>,
  {
    failReads = false,
    beforeSending = thread,
    // A fresh one remembers no held card, as after a restart.
    holdLayer = T4PlanBriefGate.layer,
  }: {
    readonly failReads?: boolean;
    readonly beforeSending?: OrchestrationV2ThreadShell;
    readonly holdLayer?: typeof T4PlanBriefGate.layer;
  } = {},
) {
  const sent: Array<Parameters<T4Delivery.T4DeliveryShape["deliver"]>[0]> = [];
  yield* T4MissingBriefs.sweep.pipe(
    Effect.provide(
      Layer.mergeAll(
        NodeCrypto.layer,
        holdLayer,
        Layer.succeed(T4Delivery.T4Delivery, {
          deliver: (input) =>
            (input.stillCurrent ?? Effect.succeed(true)).pipe(
              Effect.flatMap((current) =>
                current
                  ? Effect.sync(() => {
                      sent.push(input);
                      return { messageId: input.messageId!, delivery: "started", how: "delivered" };
                    })
                  : Effect.fail(new T4Delivery.T4DeliveryError({ message: "changed" })),
              ),
            ),
        } as T4Delivery.T4DeliveryShape),
        Layer.succeed(ThreadManagementService.ThreadManagementService, {
          getShellSnapshot: () => Effect.succeed({ threads: [thread] }),
          getThreadShell: () => Effect.succeed(beforeSending),
          getProjectThreadRecords: (
            _target: unknown,
            fields: ReadonlyArray<string>,
            filter?: { readonly turnItemTypes?: ReadonlyArray<string> },
          ) =>
            failReads && fields.includes("messages")
              ? Effect.fail("busy")
              : Effect.succeed({
                  ...records,
                  turnItems: records.turnItems.filter(
                    ({ type }) => filter?.turnItemTypes?.includes(type) ?? true,
                  ),
                }),
        } as unknown as ThreadManagementService.ThreadManagementServiceShape),
      ),
    ),
  );
  return sent;
});

it.effect("asks once for a brief that no turn of the card wrote, whatever woke the session", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const turns = [cutByLimit, answeredSibling];
    const [ask, ...more] = yield* sweep(session("theme", turns));
    expect(more).toEqual([]);
    expect(ask?.text).toBe(T4MissingBriefs.MISSING_BRIEF_NOTE);
    expect(ask?.messageId?.startsWith(briefResumeMessagePrefix(requestId))).toBe(true);
    expect(yield* sweep(session("theme", turns))).toEqual([]);

    // The turn it starts is the card's own: cut short it is asked again, finished it is not.
    const asked = { userMessageId: ask!.messageId!, endedMinutesAgo: 4 };
    const cutAgain = [...turns, { ...asked, status: "failed", reply: LIMIT }, answeredSibling];
    expect(yield* sweep(session("theme", cutAgain))).toHaveLength(1);
    const empty = [...turns, { ...asked, status: "completed", reply: "" }, answeredSibling];
    expect(yield* sweep(session("theme-asked", empty))).toEqual([]);
  }).pipe(Effect.provide(storeLayer)),
);

it.effect("leaves every other session alone", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const turns = [cutByLimit, answeredSibling];
    const wrote = { ...answeredSibling, reply: "The pages are built. Approve to go live." };
    const quiet = {
      "has its brief": session("ready", [wrote]),
      "turn stopped": session("stopped", [
        cutByLimit,
        { ...answeredSibling, status: "interrupted" },
      ]),
      "turn failed": session("failed", [cutByLimit]),
      "just ended": session("fresh", [cutByLimit, { ...answeredSibling, endedMinutesAgo: 0 }]),
      running: session("running", turns, { activeRunId: RunId.make("run:running:3") }),
      snoozed: session("snoozed", turns, { snoozedUntil: minutesAgo(-60) }),
      settled: session("settled", turns, { settledOverride: "settled" }),
      "out of usage": session("limited", turns, {
        usageLimitResetAt: DateTime.formatIso(minutesAgo(-60)),
      }),
    };
    const stalled: Turn = {
      ...wrote,
      status: "interrupted",
      endedMinutesAgo: 60,
      silentMinutes: 16,
    };
    expect(yield* sweep(session("missed-end", [stalled, answeredSibling]))).toEqual([]);
    const noted = { ...stalled, workAfterReply: true };
    expect(yield* sweep(session("noted", [noted, answeredSibling]))).toHaveLength(1);

    const moved = session("moved", turns);
    const beforeSending = { ...moved.thread, latestRunId: RunId.make("run:moved:3") };
    expect(yield* sweep(moved, { beforeSending }), "woke up meanwhile").toEqual([]);

    for (const [why, quietSession] of Object.entries(quiet)) {
      expect(yield* sweep(quietSession), why).toEqual([]);
    }
    const unfiled = session("unfiled", turns);
    Object.assign(unfiled.records.turnItems[0]!, { runId: null });
    expect(yield* sweep(unfiled), "card without a turn").toEqual([]);
    const unread = { failReads: true };
    expect(yield* sweep(session("unread", turns), unread), "could not be read").toEqual([]);
    expect(yield* sweep(session("unread", turns)), "read a minute later").toHaveLength(1);
  }).pipe(Effect.provide(storeLayer)),
);

describe("a Plan card held when its turn was cut (AI-888)", () => {
  const planId = RuntimeRequestId.make("req-plan-card");
  const hold = (name: string) =>
    Effect.gen(function* () {
      const held = yield* T4PlanBriefGate.T4PlanBriefHold;
      yield* held.hold({
        threadId: ThreadId.make(`t4-${name}`),
        runId: RunId.make(`run:${name}:1`),
        runtimeRequest: { id: planId, createdAt: minutesAgo(180) },
      } as never);
      return held;
    });
  const marks = Effect.gen(function* () {
    return yield* (yield* T4PlanBriefGate.T4PlanBriefHold).marks;
  }).pipe(Effect.provide(T4PlanBriefGate.layer));
  const planSession = (
    name: string,
    turns: ReadonlyArray<Turn>,
    shell: Partial<OrchestrationV2ThreadShell> = {},
  ) => {
    const { thread, records } = session(name, turns, { pendingRuntimeRequest: null, ...shell });
    return { thread, records: { ...records, runtimeRequests: [] as Array<object> } };
  };
  const turns = [cutByLimit, answeredSibling];

  it.effect(
    "is asked again after a restart, and after another cut, until the session was told",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        yield* hold("plan").pipe(Effect.provide(T4PlanBriefGate.layer));
        const [ask, ...more] = yield* sweep(planSession("plan", turns) as never);
        expect(more).toEqual([]);
        expect(ask?.text).toContain("Your Plan card was not posted to the user");
        expect(yield* sweep(planSession("plan", turns) as never)).toEqual([]);

        const told = { userMessageId: ask!.messageId!, endedMinutesAgo: 4, reply: LIMIT };
        const cutAgain = [...turns, { ...told, status: "failed" }, answeredSibling];
        expect(yield* sweep(planSession("plan", cutAgain) as never)).toHaveLength(1);
        expect(yield* marks).toHaveLength(1);

        const done = [...turns, { ...told, status: "completed" }, answeredSibling, answeredSibling];
        expect(yield* sweep(planSession("plan", done) as never)).toEqual([]);
        expect(yield* marks).toEqual([]);
      }).pipe(Effect.provide(storeLayer)),
  );

  it.effect("is asked instead of the brief of the older card it replaces", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      yield* hold("both").pipe(Effect.provide(T4PlanBriefGate.layer));
      const both = session("both", turns);
      Object.assign(both.records.runtimeRequests[0]!, { createdAt: minutesAgo(200) });
      const asks = yield* sweep(both);
      expect(asks.map((ask) => ask.text)).toEqual([
        expect.stringContaining("Your Plan card was not posted"),
      ]);
    }).pipe(Effect.provide(storeLayer)),
  );

  it.effect("is not asked again when nobody waits for it any more", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const request = { kind: "user_input", status: "resolved", createdAt: minutesAgo(170) };
      const posted = planSession("posted", turns);
      posted.records.runtimeRequests.push({ ...request, id: planId, createdAt: minutesAgo(180) });
      const newer = planSession("newer", turns);
      newer.records.runtimeRequests.push({ ...request, id: "req-newer" });
      const stop = (name: string, message: string) => {
        const stopped = planSession(name, [
          { ...cutByLimit, status: "interrupted" },
          answeredSibling,
        ]);
        const runId = RunId.make(`run:${name}:1`);
        const item = { type: "run_interrupt_request", runId, status: "completed", message };
        stopped.records.turnItems.push(item as never);
        return stopped;
      };
      const over = {
        posted,
        newer,
        stopped: stop("stopped", "Stopped by user"),
        rewound: planSession("rewound", [
          { ...cutByLimit, status: "rolled_back" },
          answeredSibling,
        ]),
        wrote: planSession("wrote", [cutByLimit, { ...answeredSibling, from: "user" }]),
        "lost every time": planSession("lost every time", [
          { ...answeredSibling, userMessageId: "t4:plan-card-again:req-a:1", endedMinutesAgo: 9 },
          { ...answeredSibling, userMessageId: "t4:plan-card-again:req-b:1", endedMinutesAgo: 7 },
          { ...answeredSibling, userMessageId: "t4:plan-card-again:req-c:1" },
        ]),
        settled: planSession("settled", turns, { settledOverride: "settled" }),
      };
      for (const [name, quiet] of Object.entries(over)) {
        yield* hold(name).pipe(Effect.provide(T4PlanBriefGate.layer));
        expect(yield* sweep(quiet as never), name).toEqual([]);
        expect(yield* marks, name).toEqual([]);
      }

      yield* hold("stalled").pipe(Effect.provide(T4PlanBriefGate.layer));
      const stalled = stop("stalled", "t4 stall recovery");
      expect(yield* sweep(stalled as never), "cut by the stall job").toHaveLength(1);
    }).pipe(Effect.provide(storeLayer)),
  );

  it.effect("is asked again when only a script wrote since (AI-891)", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      yield* hold("script").pipe(Effect.provide(T4PlanBriefGate.layer));
      const script = planSession("script", [cutByLimit, { ...answeredSibling, from: "script" }]);
      expect(yield* sweep(script as never)).toHaveLength(1);
    }).pipe(Effect.provide(storeLayer)),
  );

  it.effect("waits for the background turn that asked it, and for a check still running", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const held = yield* hold("wake").pipe(Effect.provide(T4PlanBriefGate.layer));
      const holdLayer = Layer.succeed(T4PlanBriefGate.T4PlanBriefHold, held);
      const quiet = planSession("wake", turns) as never;
      const sweepHeld = sweep(quiet, { holdLayer: holdLayer as never });
      expect(yield* sweepHeld).toEqual([]);
      yield* Effect.gen(function* () {
        yield* held.take(ThreadId.make("t4-wake"), RunId.make("run:wake:1"));
        expect(yield* sweepHeld, "the check is running").toEqual([]);
      }).pipe(Effect.scoped);
      expect(yield* sweepHeld, "the check came to nothing").toHaveLength(1);
    }).pipe(Effect.provide(storeLayer)),
  );
});
