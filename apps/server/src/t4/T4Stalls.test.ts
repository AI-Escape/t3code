import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import { RunId, ThreadId } from "@t3tools/contracts";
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

const storeLayer = T4Store.layer.pipe(
  Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer)),
);
const holdLayer = T4PlanBriefGate.layer.pipe(Layer.provide(storeLayer));

const sweepLayer = (
  threads: Partial<ThreadManagementService.ThreadManagementServiceShape>,
  delivery: Partial<T4Delivery.T4DeliveryShape> = {},
) =>
  Layer.mergeAll(
    Layer.succeed(T4Config.T4ServerConfig, {
      ...T4Config.defaultT4ServerConfig,
      stallRecovery: { ...T4Config.defaultT4ServerConfig.stallRecovery, enabled: true },
    }),
    storeLayer,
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
      Effect.provide(Layer.merge(layer, holdLayer)),
      Effect.map(() => {
        expect(calls).toEqual([{ location: "active", activityCandidatesOnly: true }]);
      }),
    );
  });
});

describe("T4Stalls.sweep's note about a question (AI-875)", () => {
  const runId = RunId.make("run:stalled");
  const stalled = McpToolAccessTestkit.liveThreadShell(ThreadId.make("t4-stalled"), {
    activeRunId: runId,
  });

  it.effect.each([
    ["a card still held until the turn ends is lost: ask it again", "held"],
    ["a secret card of the turn is cancelled: ask for it again", "secret"],
    // The thread shows no open question here: T3 can save a posted card minutes after the restart.
    ["any other card is open, also when T3 has not saved it yet", "other"],
  ] as const)("%s", ([, card]) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const held = yield* T4PlanBriefGate.T4PlanBriefHold;
      if (card === "held")
        yield* held.hold({
          threadId: stalled.id,
          runId,
          runtimeRequest: { id: "req-held", createdAt: utcAt(20) },
        } as never);
      const notes: Array<string> = [];
      const layer = sweepLayer(
        {
          getShellSnapshot: () =>
            Effect.succeed({ threads: [stalled], archivedThreads: [] } as never),
          getProjectThreadRecords: () =>
            Effect.succeed({
              runs: [{ id: runId, startedAt: utcAt(40) }],
              turnItems: [
                { ...item(1, "assistant_message", "completed", 20), runId },
                ...(card === "secret"
                  ? [{ ...item(2, "secret_request", "waiting", 20), runId }]
                  : []),
              ],
            } as never),
          // As when the real run ends: its held card goes with it.
          interruptThread: () => held.discard(stalled.id, runId).pipe(Effect.as({} as never)),
          getThreadShell: () =>
            Effect.succeed({ ...stalled, activeRunId: null, status: "interrupted" }),
        },
        {
          deliver: (input) =>
            Effect.sync(() => {
              notes.push(input.text);
              return {} as never;
            }),
        },
      );
      const sweep = yield* Effect.forkChild(T4Stalls.sweep.pipe(Effect.provide(layer)));
      yield* TestClock.adjust("2 seconds");
      yield* Fiber.join(sweep);
      expect(notes).toHaveLength(1);
      expect(notes[0]!.includes("was lost with that turn")).toBe(card === "held");
      expect(notes[0]!.includes("it is still open: don't ask again")).toBe(card !== "held");
      expect(notes[0]!.includes("request for a secret was cancelled")).toBe(card === "secret");
    }).pipe(Effect.provide(holdLayer)),
  );
});
