import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import { RUN_STOPPED_BY_USER_REASON, RunId, ThreadId } from "@t3tools/contracts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4PlanBriefGate from "./planBriefGate.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Stalls from "./T4Stalls.ts";
import * as T4Store from "./T4Store.ts";
import {
  SUPERSEDED_COMMAND_SILENCE_MINUTES,
  isStallEligible,
  silentTurn,
  stallDecision,
  stallNote,
  type StallTurnItem,
} from "./T4Stalls.ts";

const MINUTE = 60_000;
const NOW = 1_000 * MINUTE;
const utcAt = (minutesAgo: number) => DateTime.makeUnsafe(NOW - minutesAgo * MINUTE);
const item = (
  ordinal: number,
  type: string,
  status: string,
  minutesAgo: number,
  extra?: Partial<Pick<StallTurnItem, "title" | "monitor" | "toolName">>,
): StallTurnItem => ({
  ordinal,
  type,
  status,
  updatedAt: utcAt(minutesAgo),
  ...extra,
});
const decide = (
  recordSilentMinutes: number,
  activity?: { readonly receivedMinutesAgo: number; readonly lastFrameType?: string },
) =>
  stallDecision({
    now: NOW,
    recordSilentMinutes,
    silenceMinutes: 15,
    activity:
      activity === undefined
        ? undefined
        : {
            received: NOW - activity.receivedMinutesAgo * MINUTE,
            ...(activity.lastFrameType === undefined
              ? {}
              : { lastFrameType: activity.lastFrameType }),
          },
  });

describe("stallDecision (AI-165)", () => {
  it("leaves a turn whose provider still sends frames", () => {
    // usa-rs USA-3617 run 1: Claude worked on while the record sat 16 minutes behind.
    expect(decide(16, { receivedMinutesAgo: 0.1, lastFrameType: "assistant" })).toBe(
      "provider-active",
    );
  });

  it("closes, as no stall, a finished turn whose end the record missed", () => {
    // Run 2: recording stopped at 1:30 PM PT, Claude ended its turn at 1:36 PM PT.
    expect(decide(22, { receivedMinutesAgo: 16, lastFrameType: "result" })).toBe(
      "finished-unrecorded",
    );
  });

  it("names a record that fell behind a provider now quiet without a result", () => {
    expect(decide(30, { receivedMinutesAgo: 16, lastFrameType: "assistant" })).toBe(
      "record-behind",
    );
  });

  it("is a stall when nothing came from the provider since the record's last update", () => {
    expect(decide(16, { receivedMinutesAgo: 16.5, lastFrameType: "assistant" })).toBe("stalled");
  });

  it("is a stall when the provider's activity is unknown (Codex, or before a restart)", () => {
    expect(decide(16)).toBe("stalled");
  });
});

describe("silentTurn (AI-424)", () => {
  const silent = (
    items: ReadonlyArray<StallTurnItem>,
    runStartedAtMinutesAgo = 60,
    silenceMinutes = 15,
  ) =>
    silentTurn({
      items,
      runStartedAt: utcAt(runStartedAtMinutesAgo),
      now: NOW,
      silenceMinutes,
    })?.minutes;

  it("recovers a PER-130-style run with old running commands superseded by later replies", () => {
    // PER-130 run 5: three backgrounded commands stayed `running` while the agent moved on,
    // finished its reply at 2:42 AM PT, and went silent for 5.5 hours.
    const items = [
      item(0, "user_message", "completed", 526),
      item(3, "command_execution", "running", 525),
      item(14, "command_execution", "running", 524),
      item(47, "command_execution", "running", 490),
      item(91, "command_execution", "completed", 330),
      item(93, "assistant_message", "running", 330),
    ];
    expect(silent(items, 526)).toBe(330);
  });

  it("gives superseded background commands 30 minutes of quiet before recovering", () => {
    const items = [
      item(0, "user_message", "completed", 25),
      item(1, "command_execution", "running", 24),
      item(2, "assistant_message", "running", 20),
    ];
    expect(silent(items, 25)).toBeUndefined();
    const quietEnough = [
      item(0, "user_message", "completed", 40),
      item(1, "command_execution", "running", 35),
      item(2, "assistant_message", "running", SUPERSEDED_COMMAND_SILENCE_MINUTES),
    ];
    expect(silent(quietEnough, 40)).toBe(SUPERSEDED_COMMAND_SILENCE_MINUTES);
  });

  it("leaves a live foreground command alone even when silent past 30 minutes", () => {
    const items = [
      item(0, "user_message", "completed", 50),
      item(1, "reasoning", "completed", 46),
      item(2, "command_execution", "running", 45),
    ];
    expect(silent(items, 50)).toBeUndefined();
  });

  it("leaves a parallel tool batch alone when one sibling completed and another still runs", () => {
    const items = [
      item(0, "user_message", "completed", 50),
      item(1, "reasoning", "completed", 46),
      item(2, "command_execution", "running", 45),
      item(3, "command_execution", "completed", 44),
    ];
    expect(silent(items, 50)).toBeUndefined();
  });

  it("leaves the run alone if a later foreground command is active after an earlier superseded one", () => {
    const items = [
      item(0, "user_message", "completed", 90),
      item(1, "command_execution", "running", 88),
      item(2, "reasoning", "completed", 46),
      item(3, "command_execution", "running", 45),
    ];
    expect(silent(items, 90)).toBeUndefined();
  });

  it("recovers at normal silenceMinutes when a superseded non-command tool stayed running", () => {
    const items = [
      item(0, "user_message", "completed", 20),
      item(1, "dynamic_tool", "running", 19, { title: "Read file" }),
      item(2, "assistant_message", "running", 16),
    ];
    expect(silent(items, 20)).toBe(16);
  });

  it("protects running subagents, native schedules, and monitors even after later replies", () => {
    expect(
      silent([
        item(0, "user_message", "completed", 50),
        item(1, "subagent", "running", 45),
        item(2, "assistant_message", "completed", 40),
      ]),
    ).toBeUndefined();
    expect(
      silent([
        item(0, "user_message", "completed", 50),
        item(1, "dynamic_tool", "running", 45, { title: "Running schedule" }),
        item(2, "assistant_message", "completed", 40),
      ]),
    ).toBeUndefined();
    expect(
      silent([
        item(0, "user_message", "completed", 50),
        item(1, "command_execution", "running", 45, { monitor: true }),
        item(2, "assistant_message", "completed", 40),
      ]),
    ).toBeUndefined();
  });

  it("uses runStartedAt when the run has no items yet", () => {
    expect(silent([], 16)).toBe(16);
    expect(silent([], 10)).toBeUndefined();
  });

  it("keeps stall recovery active when a running thread only has a non-blocking secret or message card (AI-500)", () => {
    const base = {
      activeRunId: "run:1" as never,
      status: "running" as const,
    };
    expect(
      isStallEligible({
        ...base,
        pendingRuntimeRequest: {
          id: "secret-1" as never,
          kind: "user_input",
          createdAt: utcAt(60),
          blocking: true,
          userOnly: true,
        },
      }),
    ).toBe(true);
    expect(
      isStallEligible({
        ...base,
        pendingRuntimeRequest: {
          id: "msg-card" as never,
          kind: "user_input",
          createdAt: utcAt(5),
          blocking: false,
        },
      }),
    ).toBe(true);
    expect(
      isStallEligible({
        ...base,
        pendingRuntimeRequest: {
          id: "approval-1" as never,
          kind: "command",
          createdAt: utcAt(5),
          blocking: true,
        },
      }),
    ).toBe(false);
  });
});

describe("silentTurn with a hung T3 tool (AI-865)", () => {
  const hung = (items: ReadonlyArray<StallTurnItem>, reportsCommands = true) =>
    silentTurn({ items, runStartedAt: utcAt(70), now: NOW, silenceMinutes: 15, reportsCommands });
  const tool = (ordinal: number, toolName: string, minutesAgo = 55) =>
    item(ordinal, "dynamic_tool", "running", minutesAgo, { toolName });

  it.each([
    ["Claude", "mcp__t3-code__pull_request_create"],
    ["Codex", "t3-code.pull_request_create"],
    ["Antigravity", "mcp_t3-code_pull_request_create"],
    ["OpenCode", "t3-code_pull_request_create"],
  ])("recovers %s's turn and names the tool", (_, toolName) => {
    expect(hung([item(1, "reasoning", "completed", 56), tool(2, toolName)])).toEqual({
      minutes: 55,
      hungT3Tools: ["pull_request_create"],
    });
  });

  it("recovers a whole batch: later T3 tools, and what Claude never started behind them", () => {
    const batch = [
      tool(2, "mcp__t3-code__pull_request_create"),
      tool(3, "mcp__t3-code__schedule_task"),
      item(4, "command_execution", "running", 55),
      tool(5, "Read"),
    ];
    const silent = hung(batch);
    expect(silent?.hungT3Tools).toEqual(["pull_request_create", "schedule_task"]);
    expect(stallNote(silent!, { question: false, secret: false })).toContain(
      "pull_request_create, schedule_task",
    );
    // Codex runs them side by side and does not say that its command still runs.
    expect(hung(batch, false)).toBeUndefined();
  });

  it.each([
    ["a turn silent for less than the limit", [tool(2, "mcp__t3-code__schedule_task", 14)]],
    [
      "a command that ran before the T3 tool",
      [item(2, "command_execution", "running", 55), tool(3, "mcp__t3-code__schedule_task")],
    ],
    ["a subagent", [tool(2, "mcp__t3-code__schedule_task"), item(3, "subagent", "running", 55)]],
    [
      "a monitor",
      [
        tool(2, "mcp__t3-code__schedule_task"),
        item(3, "command_execution", "running", 55, { monitor: true }),
      ],
    ],
    ["another MCP server's tool", [tool(2, "mcp__t3-code__schedule_task"), tool(3, "mcp__db__q")]],
    ["a question", [tool(2, "mcp__t3-code__schedule_task"), tool(3, "AskUserQuestion")]],
    ["a T3 tool that waits for a person", [tool(2, "mcp__t3-code__request_secret")]],
    ["a T3 tool that builds", [tool(2, "mcp__t3-code__device_open")]],
  ])("leaves %s alone", (_, items) => {
    expect(hung(items)).toBeUndefined();
  });
});

const sweepLayer = (
  threads: Partial<ThreadManagementService.ThreadManagementServiceShape>,
  delivery: Partial<T4Delivery.T4DeliveryShape> = {},
) =>
  Layer.mergeAll(
    Layer.succeed(T4Config.T4ServerConfig, {
      ...T4Config.defaultT4ServerConfig,
      stallRecovery: { ...T4Config.defaultT4ServerConfig.stallRecovery, enabled: true },
    }),
    T4Store.layer.pipe(Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer))),
    Layer.succeed(T4Delivery.T4Delivery, delivery as T4Delivery.T4DeliveryShape),
    Layer.succeed(
      ThreadManagementService.ThreadManagementService,
      threads as ThreadManagementService.ThreadManagementServiceShape,
    ),
    NodeCrypto.layer,
  );

describe("T4Stalls.sweep scoping (AI-770)", () => {
  it.effect("queries only active activityCandidatesOnly threads", () => {
    const calls: Array<unknown> = [];
    const layer = sweepLayer({
      getShellSnapshot: (options: unknown) =>
        Effect.sync(() => {
          calls.push(options);
          return { threads: [], archivedThreads: [] } as never;
        }),
    });
    return T4Stalls.sweep.pipe(
      Effect.provide(Layer.merge(layer, T4PlanBriefGate.layer)),
      Effect.map(() => {
        expect(calls).toEqual([{ location: "active", activityCandidatesOnly: true }]);
      }),
    );
  });
});

const runId = RunId.make("run:stalled");
const stalled = McpToolAccessTestkit.liveThreadShell(ThreadId.make("t4-stalled"), {
  activeRunId: runId,
});
const stopItem = (ordinal: number, message: string, minutesAgo: number, status = "completed") => ({
  ...item(ordinal, "run_interrupt_request", status, minutesAgo),
  message,
});

/** One sweep over a turn silent for 20 minutes: its cuts, and the notes its agent got. */
const sweepStalledTurn = Effect.fn(function* (input: {
  readonly items: ReadonlyArray<StallTurnItem>;
  readonly onCut?: Effect.Effect<void>;
  readonly cutResult?: "interrupt_requested" | "already_terminal";
  /** Somebody else's Stop, pressed while the cut turn was still ending. */
  readonly stopAfterCut?: string;
}) {
  yield* TestClock.setTime(NOW);
  const notes: Array<string> = [];
  const cuts: Array<{ readonly runId: unknown; readonly reason: unknown }> = [];
  // As the orchestrator keeps it: one stop per run, the last one.
  let stop = input.items.find((entry) => entry.type === "run_interrupt_request");
  const others = input.items.filter((entry) => entry.type !== "run_interrupt_request");
  const layer = sweepLayer(
    {
      getShellSnapshot: () => Effect.succeed({ threads: [stalled], archivedThreads: [] } as never),
      getProjectThreadRecords: () =>
        Effect.sync(
          () =>
            ({
              runs: [{ id: runId, startedAt: utcAt(40) }],
              turnItems: [...others, ...(stop === undefined ? [] : [stop])].map((entry) => ({
                ...entry,
                runId,
              })),
            }) as never,
        ),
      interruptThread: (request) =>
        Effect.gen(function* () {
          cuts.push({ runId: request.runId, reason: request.reason });
          stop = stopItem(99, input.stopAfterCut ?? request.reason!, 0);
          yield* input.onCut ?? Effect.void;
          return { type: input.cutResult ?? "interrupt_requested" } as never;
        }),
      getThreadShell: () =>
        Effect.succeed({ ...stalled, activeRunId: null, status: "interrupted" }),
    },
    {
      deliver: (message) =>
        Effect.sync(() => {
          notes.push(message.text);
          return {} as never;
        }),
    },
  );
  return yield* Effect.gen(function* () {
    const sweep = yield* Effect.forkChild(T4Stalls.sweep);
    yield* TestClock.adjust("2 seconds");
    yield* Fiber.join(sweep);
    const store = yield* T4Store.T4Store;
    const stalls = yield* store.recentStalls(stalled.id, "1970-01-01T00:00:00.000Z");
    return { notes, cuts, stalls: stalls.length };
  }).pipe(Effect.provide(layer));
});

describe("T4Stalls.sweep's note about a question (AI-875)", () => {
  it.effect.each([
    ["a card still held until the turn ends is lost: ask it again", "held"],
    ["a secret card of the turn is cancelled: ask for it again", "secret"],
    // The thread shows no open question here: T3 can save a posted card minutes after the restart.
    ["any other card is open, also when T3 has not saved it yet", "other"],
  ] as const)("%s", ([, card]) =>
    Effect.gen(function* () {
      const held = yield* T4PlanBriefGate.T4PlanBriefHold;
      if (card === "held") yield* held.hold({ threadId: stalled.id, runId } as never);
      const { notes } = yield* sweepStalledTurn({
        items: [
          item(1, "assistant_message", "completed", 20),
          ...(card === "secret" ? [item(2, "secret_request", "waiting", 20)] : []),
        ],
        // As when the real run ends: its held card goes with it.
        onCut: held.discard(stalled.id, runId),
      });
      expect(notes).toHaveLength(1);
      expect(notes[0]!.includes("was lost with that turn")).toBe(card === "held");
      expect(notes[0]!.includes("it is still open: don't ask again")).toBe(card !== "held");
      expect(notes[0]!.includes("request for a secret was cancelled")).toBe(card === "secret");
    }).pipe(Effect.provide(T4PlanBriefGate.layer)),
  );
});

describe("who stopped the turn (AI-902)", () => {
  const everyLoss = [
    { question: false, secret: false },
    { question: true, secret: false },
    { question: false, secret: true },
    { question: true, secret: true },
  ];
  const hungCall = item(2, "dynamic_tool", "running", 20, {
    toolName: "mcp__t3-code__pull_request_create",
  });

  it("says T3 stopped the hung T3 calls, for those alone, and keeps every other instruction", () => {
    for (const lost of everyLoss) {
      const ordinary = stallNote({ minutes: 20, hungT3Tools: [] }, lost);
      const note = stallNote({ minutes: 20, hungT3Tools: ["pull_request_create"] }, lost);
      expect(note.startsWith(ordinary.slice(0, -1))).toBe(true);
      const added = note.slice(ordinary.length - 1);
      expect(added).toContain("These T3 tools never answered: pull_request_create.");
      expect(added).toContain("check for its effect before you call it again");
      expect(added).toMatch(
        /T3 itself stopped the unanswered calls named here\..*"User rejected".*for those calls alone.*not the user/,
      );
      expect(added).toContain("Anything the user did stop or decline still stands.");
    }
  });

  it("says nothing about a rejection when no T3 tool hung", () => {
    for (const lost of everyLoss) {
      expect(stallNote({ minutes: 20, hungT3Tools: [] }, lost)).not.toMatch(
        /reject|stopped the calls|not the user|go-ahead/i,
      );
    }
  });

  it.effect("cuts a hung T3 call under its own name and tells the agent", () =>
    Effect.gen(function* () {
      const { notes, cuts, stalls } = yield* sweepStalledTurn({
        // A Stop taken back is no Stop.
        items: [hungCall, stopItem(3, RUN_STOPPED_BY_USER_REASON, 20, "cancelled")],
      });
      expect(cuts).toEqual([{ runId, reason: T4Stalls.STALL_RECOVERY_REASON }]);
      expect(notes).toHaveLength(1);
      expect(notes[0]).toContain("T3 itself stopped the unanswered calls named here");
      expect(stalls).toBe(1);
    }).pipe(Effect.provide(T4PlanBriefGate.layer)),
  );

  it.effect.each([
    ["the user's", RUN_STOPPED_BY_USER_REASON],
    ["another agent's", "Stopped by an agent: the plan changed"],
  ] as const)("repeats %s Stop its provider did not act on, and does not restart", ([, reason]) =>
    Effect.gen(function* () {
      const { notes, cuts, stalls } = yield* sweepStalledTurn({
        items: [hungCall, stopItem(3, reason, 20)],
      });
      expect(cuts).toEqual([{ runId, reason }]);
      expect(notes).toEqual([]);
      expect(stalls).toBe(0);
    }).pipe(Effect.provide(T4PlanBriefGate.layer)),
  );

  it.effect("does not restart a turn the user stopped while T3 was cutting it", () =>
    Effect.gen(function* () {
      const { notes } = yield* sweepStalledTurn({
        items: [hungCall],
        stopAfterCut: RUN_STOPPED_BY_USER_REASON,
      });
      expect(notes).toEqual([]);
    }).pipe(Effect.provide(T4PlanBriefGate.layer)),
  );

  it.effect("does not restart a turn that ended before the cut", () =>
    Effect.gen(function* () {
      const { notes, stalls } = yield* sweepStalledTurn({
        items: [hungCall],
        cutResult: "already_terminal",
      });
      expect(notes).toEqual([]);
      expect(stalls).toBe(0);
    }).pipe(Effect.provide(T4PlanBriefGate.layer)),
  );
});
