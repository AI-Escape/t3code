import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import type * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  CommandId,
  EnvironmentId,
  MessageId,
  type OrchestrationV2DomainEvent,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderTurnId,
  RUN_STOPPED_BY_PROVIDER_REASON,
  RUN_STOPPED_BY_USER_REASON,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadIssueService from "../orchestration-v2/ThreadIssueService.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as WorkflowAgentThreads from "../workflows/WorkflowAgentThreads.ts";
import { WorkflowAgents } from "../workflows/WorkflowAgents.ts";
import { unavailable as unavailableForge, WorkflowForge } from "../workflows/WorkflowForge.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4PlanBriefGate from "./planBriefGate.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Stalls from "./T4Stalls.ts";
import * as T4Store from "./T4Store.ts";
import * as T4UnreadSteerReactor from "./T4UnreadSteerReactor.ts";
import {
  SUPERSEDED_COMMAND_SILENCE_MINUTES,
  isStallEligible,
  silentTurn,
  stallDecision,
  stallNote,
  type StallTurnItem,
} from "./T4Stalls.ts";
import {
  decidedStop,
  FORCE_STOP_REASON,
  STALL_RECOVERY_REASON,
  stallNoteCutRunId,
} from "./t4Notes.ts";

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
}) {
  yield* TestClock.setTime(NOW);
  const notes: Array<string> = [];
  const cuts: Array<{ readonly runId: unknown; readonly reason: unknown }> = [];
  const layer = sweepLayer(
    {
      getShellSnapshot: () => Effect.succeed({ threads: [stalled], archivedThreads: [] } as never),
      getProjectThreadRecords: () =>
        Effect.sync(
          () =>
            ({
              runs: [{ id: runId, startedAt: utcAt(40) }],
              turnItems: input.items.map((entry) => ({ ...entry, runId })),
            }) as never,
        ),
      interruptThread: (request) =>
        Effect.gen(function* () {
          cuts.push({ runId: request.runId, reason: request.reason });
          yield* input.onCut ?? Effect.void;
          return {
            type: input.cutResult ?? "interrupt_requested",
            dispatch: {
              storedEvents: [
                { event: { type: "turn-item.updated", payload: stopItem(99, request.reason!, 0) } },
              ],
            },
          } as never;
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

  it("counts no Stop that was taken back, and no end its provider chose", () => {
    const stop = (status: string) =>
      decidedStop([stopItem(3, RUN_STOPPED_BY_USER_REASON, 20, status) as never]);
    expect(stop("completed")).toBe(RUN_STOPPED_BY_USER_REASON);
    expect(stop("cancelled")).toBeUndefined();
    const end = (message: string) =>
      decidedStop([{ ...item(3, "run_interrupt_result", "interrupted", 20), message } as never]);
    expect(end(FORCE_STOP_REASON)).toBe(FORCE_STOP_REASON);
    expect(end(RUN_STOPPED_BY_PROVIDER_REASON)).toBeUndefined();
  });

  it.effect("cuts a hung T3 call under its own name and tells the agent", () =>
    Effect.gen(function* () {
      const { notes, cuts, stalls } = yield* sweepStalledTurn({
        items: [hungCall],
      });
      expect(cuts).toEqual([{ runId, reason: STALL_RECOVERY_REASON }]);
      expect(notes).toHaveLength(1);
      expect(notes[0]).toContain("T3 itself stopped the unanswered calls named here");
      expect(stalls).toBe(1);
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

type Moment = "before its silence" | "before the cut" | "before the note";
interface StalledTurn {
  readonly orchestrator: Orchestrator.OrchestratorV2["Service"];
  readonly threads: ThreadManagementService.ThreadManagementServiceShape;
  readonly worker: EffectWorker.OrchestrationEffectWorkerV2["Service"];
  readonly threadId: ThreadId;
  readonly parentId: ThreadId;
  /** Its latest turn ends by itself. */
  readonly ends: (status: "completed" | "failed") => Effect.Effect<void>;
  /** The workflow step whose agent works in this turn. */
  readonly step: { readonly threadId: ThreadId; readonly turnId: RunId };
  readonly agents: WorkflowAgents["Service"];
  readonly mcp: OrchestratorMcpService.OrchestratorMcpService["Service"];
  /** What `starts` sets going runs. */
  readonly untilRunning: (starts?: Effect.Effect<unknown>) => Effect.Effect<void>;
  /** Its latest turn answers this and ends. */
  readonly finish: (text: string) => Effect.Effect<void>;
  /** Its latest turn asks the user something they can answer later. */
  readonly ask: Effect.Effect<void>;
  /** That question is closed. */
  readonly questionCloses: Effect.Effect<void>;
  /** The helper's task at its parent ends so. */
  readonly taskEnds: Effect.Effect<{ readonly status: string; readonly result: string | null }>;
}
const stop = (reason?: string) => (turn: StalledTurn) =>
  turn.orchestrator
    .dispatch({
      type: "thread.stop",
      commandId: CommandId.make("somebodys-stop"),
      threadId: turn.threadId,
      ...(reason === undefined ? {} : { reason }),
    })
    .pipe(Effect.orDie);
const forceStop = ({ threads, threadId }: StalledTurn) =>
  threads.forceStopThread({ threadId }).pipe(Effect.orDie);
/** As `t3_thread_interrupt` does without a turn's id. */
const interrupt = (reason: string) => (turn: StalledTurn) =>
  turn.threads
    .interruptThread({
      projectId: ProjectId.make("project:stall"),
      commandId: CommandId.make("agents-interrupt"),
      threadId: turn.threadId,
      reason,
    })
    .pipe(Effect.orDie);
const stopParent = (turn: StalledTurn) =>
  stop()({ ...turn, threadId: turn.parentId }).pipe(
    Effect.andThen(Effect.orDie(turn.worker.drain())),
  );
/** The part of a parent's Stop that reaches its helpers, before the worker does anything else. */
const stopHelpers = ({ threads, parentId }: StalledTurn) =>
  threads
    .stopDelegatedTasks({ threadId: parentId, commandId: CommandId.make("parents-stop") })
    .pipe(Effect.orDie);
const afterItEnded =
  (act: (turn: StalledTurn) => Effect.Effect<unknown>) =>
  (turn: StalledTurn): Effect.Effect<unknown> =>
    turn.ends("completed").pipe(Effect.andThen(act(turn)));
const endsByTheKill = (turn: StalledTurn) => turn.ends("failed");

/** One sweep over a silent turn of the real orchestrator, with somebody acting at one moment. */
const recoverTurn = Effect.fn(function* (input: {
  readonly at?: Partial<Record<Moment, (turn: StalledTurn) => Effect.Effect<unknown>>>;
  /** The turn is a helper's, whose parent runs. `done`: its task has ended, and T3 had more for it. */
  readonly helper?: "working" | "done" | "with a follow-up task";
  /** What the turn was asked to return. */
  readonly outputSchema?: Readonly<Record<string, Schema.Json>>;
  /** A workflow step waits for the turn from the start. */
  readonly awaited?: true;
  /** The next message waits, so it runs as soon as the cut turn ends. */
  readonly nextMessage?: true;
  /** The provider has not acted on the cut when the note goes out, so the note waits its turn. */
  readonly cutStaysOpen?: true;
  /** The running turn takes the note in but has not read it: Claude's command still runs. */
  readonly noteUnread?: true;
  /** Its second stall within hours, which the guard cuts without a restart. */
  readonly stalledBefore?: true;
  readonly failedSends?: number;
  readonly afterwards?: (turn: StalledTurn) => Effect.Effect<unknown>;
  readonly onKill?: (turn: StalledTurn) => Effect.Effect<unknown>;
}) {
  const instanceId = ProviderInstanceId.make("codex");
  const modelSelection = { instanceId, model: "gpt-5.4" };
  const parentId = ThreadId.make("thread:stall");
  const cwd = yield* checkpointWorkspace("t4-stall");
  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  const driver = ProviderDriverKind.make("codex");
  let turn: StalledTurn | undefined;
  const at = (moment: Moment) => input.at?.[moment]?.(turn!) ?? Effect.void;
  const layer = McpToolkitSupport.makeMcpTestBaseLayer({
    name: "t4-stall",
    adapterRegistry: ProviderAdapterRegistry.layerFromAdapters([
      McpToolkitSupport.makeScriptedProviderAdapter({
        instanceId,
        driver,
        model: modelSelection.model,
        cwd,
        capabilities: CodexProviderCapabilities,
        turns,
        onInterrupt: ({ providerThread, providerTurnId }) => {
          const { turn, events } = turns.findLast(
            (started) => started.turn.providerThread.id === providerThread.id,
          )!;
          return Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: providerThread.id,
            providerTurnId,
            runOrdinal: turn.runOrdinal,
            status: "interrupted",
            failure: null,
            threadDisposition: "reusable",
          }).pipe(Effect.asVoid);
        },
        onSteer: ({ threadId, runId, message }) =>
          Queue.offer(turns.findLast(({ turn }) => turn.threadId === threadId)!.events, {
            type: "steer.updated",
            driver,
            threadId,
            runId,
            messageId: message.messageId,
            status: "pending",
          }).pipe(Effect.asVoid),
      }),
    ]),
  }).pipe(
    Layer.provide(
      Layer.succeed(AgentScope, {
        ...AgentScope.defaultValue(),
        kill: () => (input.onKill?.(turn!) ?? Effect.void).pipe(Effect.as(true)),
      }),
    ),
  );
  return yield* Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    const heard = (matches: (event: OrchestrationV2DomainEvent) => boolean) =>
      orchestrator.streamDomainEvents.pipe(
        Stream.filter(matches),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped({ startImmediately: true }),
      );
    const isStart = (event: OrchestrationV2DomainEvent) =>
      event.type === "provider-turn.updated" && event.payload.status === "running";
    const isRunning = heard(isStart);
    const startsRunning = <A, EA, R>(starts: Effect.Effect<A, EA, R>) =>
      Effect.gen(function* () {
        // Drains at every event: T3 asks for a waiting turn's start once the turn before it ended.
        const running = yield* orchestrator.streamDomainEvents.pipe(
          Stream.tap(() => worker.drain()),
          Stream.filter(isStart),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* starts;
        yield* worker.drain();
        yield* Fiber.join(running);
      });
    let threadId = parentId;
    const say = (
      text: string,
      type: "start_immediately" | "queue_after_active",
      createdBy: "user" | "system" = "user",
    ) =>
      orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`say:${text}`),
        threadId,
        messageId: MessageId.make(`message:${text}`),
        text,
        attachments: [],
        dispatchMode: { type },
        ...(text === "work" && input.outputSchema !== undefined
          ? { outputSchema: input.outputSchema }
          : {}),
        createdBy,
        creationSource: "web",
      });
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId: parentId,
      projectId: ProjectId.make("project:stall"),
      title: "Stalled",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: cwd,
      createdBy: "user",
      creationSource: "web",
    });
    yield* startsRunning(say("work", "start_immediately"));
    const ends = (status: "completed" | "failed", ofThread = threadId) =>
      Effect.gen(function* () {
        yield* worker.drain();
        const ended = yield* heard(
          (event) =>
            event.type === "run.updated" &&
            event.threadId === ofThread &&
            event.payload.status === status,
        );
        const { turn, events } = turns.findLast((started) => started.turn.threadId === ofThread)!;
        const end = {
          type: "turn.terminal" as const,
          driver,
          providerThreadId: turn.providerThread.id,
          providerTurnId: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
          runOrdinal: turn.runOrdinal,
          threadDisposition: "reusable" as const,
        };
        yield* Queue.offer(
          events,
          status === "completed"
            ? { ...end, status, failure: null }
            : {
                ...end,
                status,
                failure: makeProviderFailure({ class: "transport_error" }),
                failureItemOrdinal: turn.runOrdinal * 100 + 90,
              },
        );
        yield* Fiber.join(ended);
      }).pipe(Effect.scoped, Effect.orDie);
    const agents = yield* Layer.build(
      WorkflowAgentThreads.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            // Waiting for a step's turn and cancelling it use none of these three.
            Layer.succeed(ThreadIssueService.ThreadIssueService, {} as never),
            Layer.succeed(ThreadLaunchService.ThreadLaunchService, {} as never),
            Layer.succeed(ProjectService.ProjectService, {} as never),
            ProviderRegistry.layerEmpty,
            Layer.succeed(WorkflowForge, unavailableForge),
          ),
        ),
      ),
    ).pipe(Effect.map(Context.get(WorkflowAgents)));
    const mcp = yield* Layer.build(
      OrchestratorMcpService.layer.pipe(Layer.provide(ProviderRegistry.layerEmpty)),
    ).pipe(Effect.map(Context.get(OrchestratorMcpService.OrchestratorMcpService)));
    const finish = (text: string) =>
      Effect.gen(function* () {
        const { turn: started, events } = turns.findLast(({ turn }) => turn.threadId === threadId)!;
        const now = yield* DateTime.now;
        const messageId = MessageId.make(`reply:${started.runId}`);
        yield* Queue.offer(events, {
          type: "message.updated",
          driver,
          message: {
            id: messageId,
            threadId: started.threadId,
            runId: started.runId,
            nodeId: started.rootNodeId,
            role: "assistant",
            text,
            attachments: [],
            streaming: false,
            createdBy: "agent",
            creationSource: "provider",
            createdAt: now,
            updatedAt: now,
          },
        });
        yield* Queue.offer(events, {
          type: "turn_item.updated",
          driver,
          turnItem: {
            id: TurnItemId.make(`reply-item:${started.runId}`),
            threadId: started.threadId,
            runId: started.runId,
            nodeId: started.rootNodeId,
            providerThreadId: started.providerThread.id,
            providerTurnId: ProviderTurnId.make(`provider-turn:${started.attemptId}`),
            nativeItemRef: null,
            parentItemId: null,
            ordinal: started.runOrdinal * 100 + 50,
            status: "completed",
            title: null,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "assistant_message",
            messageId,
            text,
            streaming: false,
          },
        });
        yield* ends("completed");
      });
    const question = (status: "pending" | "resolved") =>
      heard((event) => event.type === "runtime-request.updated" && event.payload.status === status);
    const ask = Effect.gen(function* () {
      const { turn: started, events } = turns.findLast(({ turn }) => turn.threadId === threadId)!;
      const asked = yield* question("pending");
      yield* Queue.offer(events, {
        type: "runtime_request.updated",
        driver,
        threadId: started.threadId,
        runtimeRequest: {
          id: RuntimeRequestId.make("question"),
          nodeId: started.rootNodeId,
          providerTurnId: ProviderTurnId.make(`provider-turn:${started.attemptId}`),
          nativeRequestRef: null,
          kind: "user_input",
          status: "pending",
          responseCapability: { type: "message" },
          createdAt: yield* DateTime.now,
          resolvedAt: null,
        },
      });
      yield* Fiber.join(asked);
    }).pipe(Effect.orDie, Effect.scoped);
    const questionCloses = question("resolved").pipe(
      Effect.flatMap(Fiber.join),
      Effect.orDie,
      Effect.scoped,
    );
    const taskEnds = Effect.gen(function* () {
      const ended = yield* orchestrator.streamDomainEvents.pipe(
        Stream.filterMap((event) =>
          event.type === "subagent.updated" && event.payload.completedAt !== null
            ? Result.succeed(event.payload)
            : Result.failVoid,
        ),
        Stream.runHead,
      );
      const { status, result } = Option.getOrThrow(ended);
      return { status, result };
    }).pipe(Effect.orDie);
    if (input.helper !== undefined) {
      const run = (yield* orchestrator.getThreadProjection(parentId)).runs[0]!;
      yield* startsRunning(
        orchestrator.dispatch({
          type: "delegated_task.request",
          commandId: CommandId.make("delegate"),
          parentThreadId: parentId,
          parentRunId: run.id,
          parentNodeId: run.rootNodeId!,
          task: "help",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          completionWake: input.helper === "done" ? "settled_only" : "always",
          createdBy: "agent",
          creationSource: "mcp",
        }),
      );
      threadId = (yield* orchestrator.getThreadProjection(parentId)).subagents[0]!.childThreadId!;
      if (input.helper === "done") {
        yield* ends("completed");
        yield* ends("completed", parentId);
        yield* worker.drain();
        yield* startsRunning(say("more", "start_immediately", "system"));
      }
      if (input.helper === "with a follow-up task") {
        const firstEnds = yield* taskEnds.pipe(Effect.forkScoped({ startImmediately: true }));
        yield* finish("the first help");
        yield* Fiber.join(firstEnds);
        yield* startsRunning(
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("follow-up"),
            threadId,
            messageId: MessageId.make("message:follow-up"),
            senderThreadId: parentId,
            text: "help more",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "agent",
            creationSource: "mcp",
          }),
        );
      }
    }
    // The user's own message would reopen the helper's task, which a parent's Stop reaches anyway.
    const nextBy = input.helper === "done" ? "system" : "user";
    if (input.nextMessage === true) yield* say("next", "queue_after_active", nextBy);
    const cutRun = (yield* orchestrator.getThreadProjection(threadId)).runs.findLast(
      (run) => run.status === "running",
    )!;
    const step = { threadId, turnId: cutRun.id };
    const untilRunning: StalledTurn["untilRunning"] = (starts = Effect.void) =>
      startsRunning(starts).pipe(Effect.orDie, Effect.scoped);
    turn = {
      orchestrator,
      threads,
      worker,
      threadId,
      parentId,
      step,
      agents,
      mcp,
      untilRunning,
      ends,
      finish,
      ask,
      questionCloses,
      taskEnds,
    };
    const stepEnds =
      input.awaited === true
        ? yield* agents.result(step).pipe(Effect.forkScoped({ startImmediately: true }))
        : undefined;

    const clock = yield* Clock.Clock;
    let sends = 0;
    const layerThreads = Layer.succeed(ThreadManagementService.ThreadManagementService, {
      ...threads,
      interruptThread: (request) =>
        Effect.gen(function* () {
          const ended = yield* heard(
            (event) => event.type === "run.updated" && event.payload.status === "interrupted",
          );
          const nextRuns = yield* isRunning;
          yield* at("before the cut");
          const cut = yield* threads.interruptThread(request);
          if (input.cutStaysOpen !== true) {
            yield* Effect.orDie(worker.drain());
            yield* Fiber.join(ended);
          }
          if (input.nextMessage === true && input.cutStaysOpen !== true) {
            yield* Effect.orDie(worker.drain());
            yield* Fiber.join(nextRuns);
          }
          return cut;
        }).pipe(Effect.orDie, Effect.scoped, Effect.provideService(Clock.Clock, clock)),
      sendToThread: (request) =>
        Effect.gen(function* () {
          sends += 1;
          if (sends <= (input.failedSends ?? 0)) {
            return yield* new ThreadManagementService.ThreadManagementThreadNotFoundError(request);
          }
          yield* at("before the note");
          return yield* threads.sendToThread(request);
        }).pipe(Effect.provideService(Clock.Clock, clock)),
    });
    const noteDecided = yield* heard(
      (event) =>
        event.type === "run.updated" &&
        stallNoteCutRunId(event.payload.userMessageId) !== undefined &&
        event.payload.status !== "queued",
    );
    yield* at("before its silence");
    yield* TestClock.adjust("20 minutes");
    const stalls = yield* Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      if (input.stalledBefore === true) {
        yield* store.addStall(threadId, DateTime.formatIso(yield* DateTime.now));
      }
      // Its own waits pass at once: what happens in between is placed by `at`.
      yield* T4Stalls.sweep.pipe(
        Effect.provideService(Clock.Clock, { ...clock, sleep: () => Effect.void }),
      );
      return (yield* store.recentStalls(threadId, "1970-01-01T00:00:00.000Z")).length;
    }).pipe(
      Effect.provide(
        T4Delivery.layer.pipe(
          Layer.provideMerge(T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory))),
          Layer.provideMerge(
            Layer.mergeAll(
              layerThreads,
              T4PlanBriefGate.layer,
              NodeCrypto.layer,
              Layer.succeed(T4Config.T4ServerConfig, {
                ...T4Config.defaultT4ServerConfig,
                stallRecovery: { ...T4Config.defaultT4ServerConfig.stallRecovery, enabled: true },
              }),
            ),
          ),
        ),
      ),
    );
    if (input.noteUnread === true) {
      const noteItem = orchestrator
        .getThreadProjection(threadId)
        .pipe(
          Effect.map(({ turnItems }) =>
            turnItems.find(
              (item) => item.type === "user_message" && item.messageId.startsWith("t4:stall-note:"),
            )!,
          ),
        );
      const isUnread = yield* heard(
        (event) =>
          event.type === "turn-item.updated" &&
          event.payload.type === "user_message" &&
          event.payload.messageId.startsWith("t4:stall-note:") &&
          event.payload.status === "pending",
      );
      yield* worker.drain();
      yield* Fiber.join(isUnread);
      const ended = yield* heard(
        (event) => event.type === "run.updated" && event.payload.completedAt !== null,
      );
      yield* input.afterwards!(turn);
      yield* worker.drain();
      yield* Fiber.join(ended);
      // The user goes on before T3 sends again what the Stop dropped unread.
      yield* say("something else", "queue_after_active");
      const dropped = yield* noteItem;
      expect(dropped.status).toBe("cancelled");
      // Nobody has to resend it: nobody wrote it.
      const shown = yield* orchestrator.getThreadProjection(threadId);
      expect(shown.turnItems.filter((item) => item.type === "system_notice")).toEqual([]);
      const reactor = yield* T4UnreadSteerReactor.T4UnreadSteerReactor.pipe(
        Effect.provide(T4UnreadSteerReactor.layer),
      );
      yield* reactor.handle({ type: "turn-item.updated", threadId, payload: dropped } as never);
    } else if (input.afterwards !== undefined) {
      // The cut turn ends now, so the next message runs while the note still waits behind it.
      if (input.nextMessage === true && input.cutStaysOpen === true) {
        yield* startsRunning(Effect.void);
      }
      yield* input.afterwards(turn);
      if (input.cutStaysOpen === true) yield* Fiber.join(noteDecided);
    }
    const { runs, turnItems } = yield* orchestrator.getThreadProjection(threadId);
    return {
      stops: turnItems.flatMap((item) =>
        item.type === "run_interrupt_request" ? [item.message] : [],
      ),
      restarts: runs.flatMap((run) =>
        run.userMessageId.includes("t4:stall-note:") ? [run.status] : [],
      ),
      stalls,
      ...(stepEnds === undefined ? {} : { step: yield* Fiber.join(stepEnds) }),
    };
  }).pipe(Effect.provide(layer));
});

describe("a Stop T3 accepted outlives stall recovery (AI-902)", () => {
  it.effect("restarts a turn nobody stopped, also when the note's first send fails", () =>
    Effect.gen(function* () {
      const { stops, restarts } = yield* recoverTurn({ failedSends: 1 });
      expect(stops).toEqual([STALL_RECOVERY_REASON]);
      expect(restarts).toHaveLength(1);
      expect(restarts[0]).not.toBe("cancelled");
    }),
  );

  const byAgent = "Stopped by an agent: the plan changed";
  it.effect.each([
    [
      "the user's Stop its provider has not acted on",
      { at: { "before its silence": stop() } },
      { stops: [RUN_STOPPED_BY_USER_REASON], stalls: 0 },
    ],
    [
      "another agent's Stop its provider has not acted on",
      { at: { "before its silence": stop(byAgent) } },
      { stops: [byAgent], stalls: 0 },
    ],
    [
      "a Stop between the guard's read and its cut",
      { at: { "before the cut": stop() } },
      { stops: [RUN_STOPPED_BY_USER_REASON], stalls: 0 },
    ],
    [
      "a Stop while the cut turn is still ending",
      { cutStaysOpen: true, at: { "before the note": stop() } },
      { stops: [RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "a Stop once the cut turn has ended",
      { at: { "before the note": stop() } },
      { stops: [RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "another agent's interrupt once the cut turn has ended",
      { at: { "before the note": interrupt(byAgent) } },
      { stops: [byAgent], stalls: 1 },
    ],
    [
      "a Force stop once the cut turn has ended",
      { at: { "before the note": forceStop } },
      { stops: [FORCE_STOP_REASON], stalls: 1 },
    ],
    [
      "a Stop of the message that ran after the cut",
      { nextMessage: true, at: { "before the note": stop() } },
      { stops: [STALL_RECOVERY_REASON, RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "a Force stop of the message that ran after the cut",
      { nextMessage: true, at: { "before the note": forceStop } },
      { stops: [STALL_RECOVERY_REASON], stalls: 1 },
    ],
    [
      "a Stop of the parent whose helper was cut",
      {
        helper: "working",
        at: {
          "before the note": stopParent,
        },
      },
      { stops: [RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "a Stop of the message that holds the note unread",
      { nextMessage: true, noteUnread: true, afterwards: stop() },
      { stops: [STALL_RECOVERY_REASON, RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "a Force stop of the message that holds the note unread",
      { nextMessage: true, noteUnread: true, afterwards: forceStop },
      { stops: [STALL_RECOVERY_REASON], stalls: 1 },
    ],
    [
      "a Stop after the message that ran since the cut has ended",
      { nextMessage: true, at: { "before the note": afterItEnded(stop()) } },
      { stops: [STALL_RECOVERY_REASON, RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "a Force stop after the message that ran since the cut has ended",
      { nextMessage: true, at: { "before the note": afterItEnded(forceStop) } },
      { stops: [FORCE_STOP_REASON], stalls: 1 },
    ],
    [
      "a Stop of the parent after the message its helper ran since the cut has ended",
      {
        helper: "working",
        nextMessage: true,
        at: { "before the note": afterItEnded(stopParent) },
      },
      { stops: [STALL_RECOVERY_REASON, RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "a Stop of the parent before T3 sends its helper the note again",
      {
        helper: "done",
        nextMessage: true,
        noteUnread: true,
        afterwards: afterItEnded(stopHelpers),
      },
      { stops: [STALL_RECOVERY_REASON, RUN_STOPPED_BY_USER_REASON], stalls: 1 },
    ],
    [
      "a Force stop whose kill ends the turn before T3 does",
      { nextMessage: true, onKill: endsByTheKill, at: { "before the note": forceStop } },
      { stops: [FORCE_STOP_REASON], stalls: 1 },
    ],
    [
      "a Force stop whose kill ends the turn that holds the note unread",
      { nextMessage: true, noteUnread: true, onKill: endsByTheKill, afterwards: forceStop },
      { stops: [FORCE_STOP_REASON], stalls: 1 },
    ],
  ] as const)("keeps %s", ([, input, expected]) =>
    Effect.gen(function* () {
      expect(yield* recoverTurn(input)).toEqual({ ...expected, restarts: [] });
    }),
  );

  it.effect("drops a note that still waits behind the turn a Force stop ends", () =>
    Effect.gen(function* () {
      const { stops, restarts } = yield* recoverTurn({
        cutStaysOpen: true,
        afterwards: forceStop,
      });
      expect(stops).toEqual([FORCE_STOP_REASON]);
      expect(restarts).toEqual(["cancelled"]);
    }),
  );

  it.effect(
    "drops a note that waits behind the next message when a Force stop's kill ends it",
    () =>
      Effect.gen(function* () {
        const { stops, restarts } = yield* recoverTurn({
          nextMessage: true,
          cutStaysOpen: true,
          onKill: endsByTheKill,
          afterwards: forceStop,
        });
        expect(stops).toEqual([FORCE_STOP_REASON]);
        expect(restarts).toEqual(["cancelled"]);
      }),
  );

  it.effect.each([
    ["a Force stop once the restarted agent has finished", { afterwards: afterItEnded(forceStop) }],
    [
      "a Stop of the parent whose helper was cut for good",
      { helper: "working", stalledBefore: true, afterwards: stopParent },
    ],
  ] as const)("lets %s change nothing about the cut", ([, input]) =>
    Effect.gen(function* () {
      const { stops } = yield* recoverTurn(input);
      expect(stops).toEqual([STALL_RECOVERY_REASON]);
    }),
  );

  it.effect("lets no cut in between a Force stop's kill and its end of the turn", () =>
    Effect.gen(function* () {
      // The guard's own cut, first in line for the thread while the kill holds it.
      let cut: Fiber.Fiber<unknown, unknown> | undefined;
      const { stops, restarts } = yield* recoverTurn({
        onKill: ({ orchestrator, threadId }) =>
          orchestrator.getThreadProjection(threadId).pipe(
            Effect.orDie,
            Effect.flatMap(({ runs }) =>
              orchestrator
                .dispatch({
                  type: "run.interrupt",
                  commandId: CommandId.make("waiting-cut"),
                  threadId,
                  runId: runs[0]!.id,
                  reason: STALL_RECOVERY_REASON,
                })
                .pipe(Effect.forkDetach({ startImmediately: true })),
            ),
            Effect.tap((fiber) => Effect.sync(() => (cut = fiber))),
          ),
        at: {
          "before the cut": (turn) =>
            forceStop(turn).pipe(Effect.andThen(Effect.suspend(() => Fiber.await(cut!)))),
        },
      });
      expect(stops).toEqual([]);
      expect(restarts).toEqual([]);
    }),
  );
});

describe("whoever waits for a cut turn follows its restart (AI-908)", () => {
  const finished = (reply: string) => ({ ending: "completed", detail: "", reply });
  const stopped = { ending: "stopped", detail: "interrupted", reply: "" };

  it.effect("a workflow step takes the restarted turn's reply", () =>
    Effect.gen(function* () {
      const { step } = yield* recoverTurn({
        awaited: true,
        afterwards: (turn) => turn.untilRunning().pipe(Effect.andThen(turn.finish("done"))),
      });
      expect(step).toEqual(finished("done"));
    }),
  );

  it.effect("a step's note that another turn took in unread is answered by the turn after it", () =>
    Effect.gen(function* () {
      const { step } = yield* recoverTurn({
        awaited: true,
        nextMessage: true,
        afterwards: (turn) =>
          Effect.orDie(turn.worker.drain()).pipe(
            Effect.andThen(turn.untilRunning(turn.finish("about the next message"))),
            Effect.andThen(turn.finish("done")),
          ),
      });
      expect(step).toEqual(finished("done"));
    }),
  );

  it.effect("the restarted turn can return what the step asked for, in a turn of its own", () =>
    Effect.gen(function* () {
      const { step } = yield* recoverTurn({
        awaited: true,
        nextMessage: true,
        outputSchema: {
          type: "object",
          properties: { merged: { type: "boolean" } },
          required: ["merged"],
          additionalProperties: false,
        },
        afterwards: (turn) =>
          Effect.gen(function* () {
            const { runs } = yield* Effect.orDie(
              turn.orchestrator.getThreadProjection(turn.threadId),
            );
            expect(runs.map(({ status }) => status)).toEqual(["interrupted", "running", "queued"]);
            yield* turn.untilRunning(turn.finish("about the next message"));
            yield* turn.threads
              .submitRunOutput({
                threadId: turn.threadId,
                commandId: CommandId.make("submit"),
                json: '{"merged":true}',
              })
              .pipe(Effect.orDie);
            yield* turn.finish("done");
          }),
      });
      expect(step).toEqual({ ...finished("done"), output: { merged: true } });
    }),
  );

  it.effect.each([
    ["its restart cannot be sent", { failedSends: 9 }],
    ["it stalled before", { stalledBefore: true }],
  ] as const)("a step ends as stopped when no restart comes: %s", ([, input]) =>
    Effect.gen(function* () {
      expect((yield* recoverTurn({ awaited: true, ...input })).step).toEqual(stopped);
    }),
  );

  it.effect("a step whose agent somebody stopped ends as stopped", () =>
    Effect.gen(function* () {
      const { step } = yield* recoverTurn({ awaited: true, at: { "before the note": stop() } });
      expect(step).toEqual(stopped);
    }),
  );

  const cancelled = "Its workflow run was cancelled";
  it.effect.each([
    ["while the cut turn is ending", "before", { cutStaysOpen: true }, [cancelled], []],
    ["once the cut turn has ended", "before", {}, [cancelled], []],
    [
      "once the cut turn has ended, and leaves the next message's turn alone",
      "before",
      { nextMessage: true },
      [cancelled],
      [],
    ],
    ["in the restarted turn", "after", {}, [STALL_RECOVERY_REASON, cancelled], ["interrupted"]],
    [
      "in the turn that took the note in",
      "after",
      { nextMessage: true },
      [STALL_RECOVERY_REASON, cancelled],
      [],
    ],
  ] as const)("cancelling a workflow stops its agent %s", ([, when, input, stops, restarts]) =>
    Effect.gen(function* () {
      let answer: string | undefined;
      const cancel = (turn: StalledTurn) =>
        turn.agents.interrupt(turn.step).pipe(
          Effect.orDie,
          Effect.tap((ended) => Effect.sync(() => (answer = ended))),
        );
      const ended = yield* recoverTurn(
        when === "before"
          ? { ...input, at: { "before the note": cancel } }
          : {
              ...input,
              afterwards: (turn) =>
                Effect.gen(function* () {
                  if (!("nextMessage" in input)) yield* turn.untilRunning();
                  const ends = yield* turn.agents
                    .result(turn.step)
                    .pipe(Effect.forkScoped({ startImmediately: true }));
                  yield* cancel(turn);
                  yield* Effect.orDie(turn.worker.drain());
                  expect(yield* Effect.orDie(Fiber.join(ends))).toEqual(stopped);
                }).pipe(Effect.scoped),
            },
      );
      expect(answer).toBe("stopped");
      expect(ended).toMatchObject({ stops, restarts });
    }),
  );

  it.effect.each(["working", "with a follow-up task"] as const)(
    "a helper's parent gets the restarted turn's result (helper: %s)",
    (helper) =>
      recoverTurn({
        helper,
        afterwards: (turn) =>
          Effect.gen(function* () {
            const ends = yield* turn.taskEnds.pipe(Effect.forkScoped({ startImmediately: true }));
            yield* turn.untilRunning();
            const { runs } = yield* Effect.orDie(
              turn.orchestrator.getThreadProjection(turn.threadId),
            );
            expect(runs.at(-1)!.delegatedTaskId).toBe(runs.at(-2)!.delegatedTaskId);
            yield* turn.finish("the help");
            expect(yield* Fiber.join(ends)).toEqual({ status: "completed", result: "the help" });
          }).pipe(Effect.scoped),
      }),
  );

  const byParent = ({ parentId }: StalledTurn): McpInvocationScope => ({
    environmentId: EnvironmentId.make("environment:stall"),
    requestNamespace: "provider-session:stall",
    thread: {
      threadId: parentId,
      providerSessionId: "provider-session:stall",
      providerInstanceId: ProviderInstanceId.make("codex"),
    },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  });
  it.effect.each([
    [
      "task_cancel",
      (turn: StalledTurn) =>
        Effect.gen(function* () {
          const task = turn.orchestrator
            .getThreadProjection(turn.parentId)
            .pipe(Effect.map(({ subagents }) => subagents[0]!));
          const { status } = yield* turn.mcp.cancelTask(byParent(turn), {
            taskId: (yield* task).id,
          });
          expect((yield* task).cancelledRunId).toBe(turn.step.turnId);
          return status as string;
        }).pipe(Effect.orDie),
      "cancel_requested",
    ],
    [
      "t3_thread_interrupt",
      (turn: StalledTurn) =>
        turn.mcp
          .interruptThread(byParent(turn), { threadId: turn.threadId, runId: turn.step.turnId })
          .pipe(
            Effect.map(({ status }): string => status),
            Effect.orDie,
          ),
      "interrupt_requested",
    ],
  ] as const)("%s reaches a helper whose restart is still to come", ([, act, expected]) =>
    Effect.gen(function* () {
      let answer: string | undefined;
      const { stops, restarts } = yield* recoverTurn({
        helper: "working",
        at: {
          "before the note": (turn) =>
            act(turn).pipe(Effect.tap((status) => Effect.sync(() => (answer = status)))),
        },
      });
      expect(answer).toBe(expected);
      expect(stops).toEqual(["Stopped by an agent"]);
      expect(restarts).toEqual([]);
    }),
  );

  it.effect("stopping a helper's restarted turn closes the question its cut turn asked", () =>
    recoverTurn({
      helper: "working",
      at: { "before its silence": ({ ask }) => ask },
      afterwards: (turn) =>
        Effect.gen(function* () {
          yield* turn.untilRunning();
          const closes = yield* turn.questionCloses.pipe(
            Effect.forkScoped({ startImmediately: true }),
          );
          const { runtimeRequests } = yield* turn.orchestrator.getThreadProjection(turn.threadId);
          expect(runtimeRequests.map(({ status }) => status)).toEqual(["pending"]);
          yield* stop()(turn);
          yield* turn.worker.drain();
          yield* Fiber.join(closes);
        }).pipe(Effect.orDie, Effect.scoped),
    }),
  );

  it.effect("a helper's parent is told when the restart is refused", () =>
    Effect.gen(function* () {
      let ends: Fiber.Fiber<{ readonly status: string }> | undefined;
      const { restarts } = yield* recoverTurn({
        helper: "working",
        at: {
          "before the note": (turn) =>
            turn.taskEnds.pipe(
              Effect.forkDetach({ startImmediately: true }),
              Effect.tap((fiber) => Effect.sync(() => (ends = fiber))),
              Effect.andThen(stop()(turn)),
            ),
        },
        afterwards: () =>
          Effect.suspend(() => Fiber.join(ends!)).pipe(
            Effect.tap(({ status }) => Effect.sync(() => expect(status).toBe("interrupted"))),
          ),
      });
      expect(restarts).toEqual([]);
    }),
  );
});
