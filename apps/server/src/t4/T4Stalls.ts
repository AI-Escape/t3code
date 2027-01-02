// oxlint-disable effecttsgo/process-env-in-effect -- t4 settings come from the client container's env.
/**
 * t4 fork: recover hung turns, like t4's `tick_stalled_turns`. A running turn silent for
 * `silenceMinutes` (no run item updated, not waiting on the user, no tool call still executing but
 * T3's own, which end long before that) is interrupted and restarted with a note; one that stalls
 * again within `repeatHours` is stopped and pushed to the user instead of looped.
 */
import { CommandId, type OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import { HttpClient, HttpClientRequest } from "effect/http";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4ProviderActivity from "./providerActivity.ts";
import * as T4PlanBriefGate from "./planBriefGate.ts";
import * as T4Store from "./T4Store.ts";
import { hasBlockingRuntimeRequest, isRunning, shortId } from "./T4Threads.ts";
import {
  decidedStop,
  STALL_NOTE_STOPPED,
  STALL_OPENING,
  STALL_RECOVERY_REASON,
  stallNoteId,
} from "./t4Notes.ts";
import * as StallRestarts from "./stallRestarts.ts";
import { limitedT3Tool } from "./t3ToolTime.ts";

const TOOL_ITEM_TYPES = new Set([
  "command_execution",
  "file_change",
  "dynamic_tool",
  "web_search",
  "file_search",
  "subagent",
]);

/** Model output items proving the model regained control after earlier tool calls. */
const MODEL_OUTPUT_ITEM_TYPES = new Set(["reasoning", "assistant_message"]);

/** Antigravity keeps native `schedule` calls running until the timer fires. */
const SCHEDULE_TOOL_TITLES = new Set(["Run schedule", "Running schedule"]);

/**
 * Matches AntigravityAdapterV2's 30-minute postSettleCommandHold so real background
 * commands still have room after later model output (PER-130 / AI-424).
 */
export const SUPERSEDED_COMMAND_SILENCE_MINUTES = 30;

export interface StallTurnItem {
  readonly type: string;
  readonly status: string;
  readonly ordinal: number;
  readonly updatedAt: DateTime.Utc;
  readonly title?: string | null | undefined;
  readonly monitor?: boolean | undefined;
  /** A `dynamic_tool`'s name as its provider spells it. */
  readonly toolName?: string | null | undefined;
}

export interface SilentTurn {
  readonly minutes: number;
  /** The T3 tools that never answered, in call order. */
  readonly hungT3Tools: ReadonlyArray<string>;
}

const isUnfinishedTool = (item: StallTurnItem) =>
  TOOL_ITEM_TYPES.has(item.type) && (item.status === "running" || item.status === "pending");

/** Claude's tools that wait for the user, and another MCP server's, which may run as they like. */
const mayRunUnheard = (item: StallTurnItem) =>
  item.type === "dynamic_tool" &&
  (item.toolName == null || /^(?:mcp__|AskUserQuestion$|ExitPlanMode$)/.test(item.toolName));

/**
 * How long a running turn was silent, or undefined while an active tool blocks it. AI-424: tools
 * before later model output are superseded. AI-865: a T3 tool running this long hangs. Claude
 * starts a batch's calls one by one and sends frames while a command runs, so with
 * `reportsCommands` the calls after a hung one never started.
 */
export function silentTurn(input: {
  readonly items: ReadonlyArray<StallTurnItem>;
  readonly runStartedAt: DateTime.Utc | null | undefined;
  readonly now: number;
  readonly silenceMinutes: number;
  readonly reportsCommands?: boolean;
}): SilentTurn | undefined {
  let latestModelOutputOrdinal = -1;
  for (const item of input.items) {
    if (MODEL_OUTPUT_ITEM_TYPES.has(item.type) && item.ordinal > latestModelOutputOrdinal) {
      latestModelOutputOrdinal = item.ordinal;
    }
  }
  const hung = input.items
    .filter((item) => isUnfinishedTool(item) && item.type === "dynamic_tool")
    .flatMap((item) => {
      const tool = limitedT3Tool(item.toolName);
      return tool === null ? [] : [{ tool, ordinal: item.ordinal }];
    })
    .sort((left, right) => left.ordinal - right.ordinal);
  const waitsBehindHungTool = (item: StallTurnItem) =>
    input.reportsCommands === true &&
    hung[0] !== undefined &&
    item.ordinal > hung[0].ordinal &&
    !mayRunUnheard(item);
  let hasSupersededCommand = false;
  for (const item of input.items) {
    if (!isUnfinishedTool(item)) continue;
    if (item.type === "subagent") return undefined;
    if (item.type === "command_execution" && item.monitor === true) return undefined;
    if (item.title != null && SCHEDULE_TOOL_TITLES.has(item.title)) return undefined;
    if (item.type === "dynamic_tool" && limitedT3Tool(item.toolName) !== null) continue;
    if (waitsBehindHungTool(item)) continue;
    if (item.ordinal >= latestModelOutputOrdinal) return undefined;
    if (item.type === "command_execution") {
      hasSupersededCommand = true;
    }
  }
  const stamps = [
    ...input.items.map((item) => DateTime.toEpochMillis(item.updatedAt)),
    ...(input.runStartedAt == null ? [] : [DateTime.toEpochMillis(input.runStartedAt)]),
  ];
  if (stamps.length === 0) return undefined;
  const minutes = (input.now - Math.max(...stamps)) / 60_000;
  const threshold = hasSupersededCommand
    ? Math.max(input.silenceMinutes, SUPERSEDED_COMMAND_SILENCE_MINUTES)
    : input.silenceMinutes;
  return minutes >= threshold
    ? { minutes: Math.round(minutes), hungT3Tools: [...new Set(hung.map(({ tool }) => tool))] }
    : undefined;
}

export const stallNote = (
  { minutes, hungT3Tools }: SilentTurn,
  lost: { readonly question: boolean; readonly secret: boolean },
) =>
  `${STALL_OPENING} ${minutes} minutes - and was restarted. Any ` +
  "messages that arrived meanwhile are above in the conversation. Pick up where you were. " +
  (lost.question
    ? "The question you asked the user was lost with that turn, they never saw it: ask it again."
    : "If you had asked the user a question, it is still open: don't ask again, the answer comes " +
      "as a message.") +
  (lost.secret
    ? " Your request for a secret was cancelled with that turn: make it again, with a new " +
      "`clientRequestId`."
    : "") +
  (hungT3Tools.length === 0
    ? ""
    : ` These T3 tools never answered: ${hungT3Tools.join(", ")}. Each may still have done its ` +
      "work, so check for its effect before you call it again. Other calls of that step may not " +
      "have run at all. T3 itself stopped the unanswered calls named here. Claude Code may mark " +
      'them "User rejected" and say to stop and wait: for those calls alone, that was this restart ' +
      "and not the user, so don't wait or ask for a go-ahead because of it. Anything the user did " +
      "stop or decline still stands.") +
  ")";

/** A phone push (Pushover; keys from the environment) linking the t4 dashboard. */
const pushUser = Effect.fn("t4.T4Stalls.pushUser")(function* (title: string, message: string) {
  const token = process.env.PUSHOVER_APP_TOKEN;
  const user = process.env.PUSHOVER_USER_KEY;
  if (!token || !user) return;
  const client = yield* Effect.serviceOption(HttpClient.HttpClient);
  if (Option.isNone(client)) return;
  const form = new URLSearchParams({
    token,
    user,
    title: title.slice(0, 250),
    message: message.slice(0, 1000),
  });
  if (process.env.T4_UI_URL) {
    form.set("url", process.env.T4_UI_URL);
    form.set("url_title", "Open t4");
  }
  yield* client.value
    .execute(
      HttpClientRequest.post("https://api.pushover.net/1/messages.json").pipe(
        HttpClientRequest.bodyUrlParams(form),
      ),
    )
    .pipe(Effect.timeout(Duration.seconds(10)), Effect.ignore);
});

/** Minutes the thread's running turn has been silent, or undefined if it isn't stalled. */
export const isStallEligible = (
  thread: Pick<OrchestrationV2ThreadShell, "activeRunId" | "status" | "pendingRuntimeRequest">,
): boolean =>
  isRunning(thread) && !hasBlockingRuntimeRequest(thread) && thread.activeRunId !== null;

const readSilentTurn = Effect.fn("t4.readSilentTurn")(function* (
  thread: OrchestrationV2ThreadShell,
  silenceMinutes: number,
) {
  if (!isStallEligible(thread) || thread.activeRunId === null) return undefined;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const records = yield* threads
    .getProjectThreadRecords(
      { projectId: thread.projectId, threadId: thread.id },
      ["turnItems", "runs"],
      // The running turn's items only: this runs every minute for every running thread.
      { turnItemRunId: thread.activeRunId },
    )
    .pipe(Effect.orElseSucceed(() => null));
  if (records === null) return undefined;
  const run = records.runs.find((candidate) => candidate.id === thread.activeRunId);
  const items = records.turnItems.filter((item) => item.runId === thread.activeRunId);
  const silent = silentTurn({
    items,
    runStartedAt: run?.startedAt,
    now: yield* Clock.currentTimeMillis,
    silenceMinutes,
    reportsCommands: T4ProviderActivity.of(thread.id)?.received !== undefined,
  });
  return silent === undefined
    ? undefined
    : {
        ...silent,
        runId: thread.activeRunId,
        asksForSecret: items.some(
          (item) => item.type === "secret_request" && item.status === "waiting",
        ),
      };
});

/** T3 refused the note: somebody stopped the thread since the cut, and that stands (AI-902). */
const refusedByStop = (error: T4Delivery.T4DeliveryError) =>
  Predicate.hasProperty(error.cause, "cause") && error.cause.cause === STALL_NOTE_STOPPED;

/**
 * AI-165: a silent record with recent provider frames is `provider-active` (leave it); frames after
 * the record ending in a `result` are `finished-unrecorded` (close it quietly); frames after it
 * without one are `record-behind`; none, or unknown (Codex), is a real `stalled` agent.
 */
export function stallDecision(input: {
  readonly now: number;
  readonly recordSilentMinutes: number;
  readonly silenceMinutes: number;
  readonly activity: T4ProviderActivity.ProviderActivity | undefined;
}): "provider-active" | "finished-unrecorded" | "record-behind" | "stalled" {
  const received = input.activity?.received;
  if (received === undefined) return "stalled";
  if (input.now - received < input.silenceMinutes * 60_000) return "provider-active";
  // A minute's slack: the record's own last write and the frame behind it can be seconds apart.
  const recordedAt = input.now - input.recordSilentMinutes * 60_000;
  if (received <= recordedAt + 60_000) return "stalled";
  return input.activity?.lastFrameType === "result" ? "finished-unrecorded" : "record-behind";
}

/** Threads whose "record behind" warning was logged, so it repeats at most every 10 minutes. */
const behindWarnedAt = new Map<string, number>();

export const sweep = Effect.gen(function* () {
  const config = yield* T4Config.T4ServerConfig;
  if (!config.stallRecovery.enabled) return;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const held = yield* T4PlanBriefGate.T4PlanBriefHold;
  const crypto = yield* SecureRandom.SecureRandom;
  const snapshot = yield* threads.getShellSnapshot({
    location: "active",
    activityCandidatesOnly: true,
  });
  for (const thread of snapshot.threads.filter((t) => t.deletedAt === null && isRunning(t))) {
    const silent = yield* readSilentTurn(thread, config.stallRecovery.silenceMinutes);
    if (silent === undefined) continue;
    const { minutes, hungT3Tools } = silent;
    const now = yield* Clock.currentTimeMillis;
    // AI-165: a silent record is not a silent agent. While the provider still sends frames,
    // T3's record of the turn is behind, not the agent stuck: interrupting cut working turns.
    const activity = T4ProviderActivity.of(thread.id);
    const agoSeconds = (at: number | undefined) =>
      at === undefined ? null : Math.round((now - at) / 1000);
    const stages = {
      threadId: thread.id,
      recordSilentMinutes: minutes,
      receivedSecondsAgo: agoSeconds(activity?.received),
      pumpedSecondsAgo: agoSeconds(activity?.pumped),
      readSecondsAgo: agoSeconds(activity?.read),
      lastFrameType: activity?.lastFrameType ?? null,
    };
    const decision = stallDecision({
      now,
      recordSilentMinutes: minutes,
      silenceMinutes: config.stallRecovery.silenceMinutes,
      activity,
    });
    if (decision === "provider-active") {
      if ((behindWarnedAt.get(thread.id) ?? 0) < now - 10 * 60_000) {
        behindWarnedAt.set(thread.id, now);
        yield* Effect.logWarning("t4: turn record behind its provider - left running", stages);
      }
      continue;
    }
    const finishedUnrecorded = decision === "finished-unrecorded";
    if (decision !== "stalled") {
      yield* Effect.logWarning("t4: turn record stopped while its provider worked", stages);
    }
    const since = DateTime.formatIso(
      DateTime.makeUnsafe(now - config.stallRecovery.repeatHours * 3600_000),
    );
    const previous = yield* store.recentStalls(thread.id, since);
    const uuid = yield* crypto.uuidV4().pipe(Effect.orDie);
    // AI-875: what the cut takes with it is read before it: a held card, and a secret card of this
    // turn. Every other card stays open.
    const heldCard = yield* held.peek(thread.id, silent.runId);
    const recovery = Effect.gen(function* () {
      const cut = yield* threads
        .interruptThread({
          projectId: thread.projectId,
          commandId: CommandId.make(`t4:stall:${uuid}`),
          threadId: thread.id,
          runId: silent.runId,
          reason: STALL_RECOVERY_REASON,
        })
        .pipe(Effect.orElseSucceed(() => undefined));
      if (cut?.type !== "interrupt_requested") return;
      // AI-902: a Stop its provider did not act on is only repeated. A restart would undo it. Read
      // from what the cut itself wrote, as a Stop can land after the turn was read.
      const written = cut.dispatch.storedEvents.flatMap(({ event }) =>
        event.type === "turn-item.updated" ? [event.payload] : [],
      );
      if (decidedStop(written) !== undefined) {
        yield* Effect.logInfo("t4: repeated a stop its provider had not acted on", {
          threadId: shortId(thread.id),
          minutes,
        });
        return;
      }
      if (finishedUnrecorded) {
        yield* Effect.logInfo("t4: closed a finished turn its record had missed", {
          threadId: shortId(thread.id),
          minutes,
        });
        return;
      }
      yield* store.addStall(thread.id, DateTime.formatIso(DateTime.makeUnsafe(now)));
      if (previous.length > 0) {
        yield* Effect.logInfo("t4: stalled again - interrupted, left for the user", {
          threadId: thread.id,
          minutes,
          hungT3Tools,
        });
        yield* pushUser(
          `${process.env.T4_LABEL ?? "t4"} · ${thread.title.slice(0, 80)}`,
          `This thread's turn stalled twice within ${config.stallRecovery.repeatHours}h (no output for ${minutes} min). It was stopped, not restarted - it needs a look.`,
        );
        return;
      }
      yield* Effect.sleep(Duration.seconds(2));
      const fresh =
        (yield* threads.getThreadShell(thread.id).pipe(Effect.orElseSucceed(() => null))) ?? thread;
      const sent = yield* delivery
        .deliver({
          target: fresh,
          text: stallNote(silent, {
            question: heldCard !== undefined,
            secret: silent.asksForSecret,
          }),
          force: true,
          createdBy: "system",
          creationSource: "server",
          messageId: stallNoteId(silent.runId, uuid),
          idempotencyKey: uuid,
        })
        .pipe(
          // Without this note the agent stays cut, so one failed write is not the end of it.
          Effect.retry({
            while: (error) => !refusedByStop(error),
            times: 3,
            schedule: Schedule.spaced("1 second"),
          }),
          Effect.result,
        );
      if (Result.isSuccess(sent)) {
        yield* Effect.logInfo("t4: stalled turn interrupted and restarted", {
          threadId: shortId(thread.id),
          minutes,
          hungT3Tools,
        });
      } else if (refusedByStop(sent.failure)) {
        yield* Effect.logInfo("t4: stalled turn interrupted, and left stopped as somebody asked", {
          threadId: shortId(thread.id),
          minutes,
        });
      } else {
        yield* Effect.logWarning("t4: stalled turn interrupted, its restart could not be sent", {
          threadId: shortId(thread.id),
          minutes,
          error: sent.failure,
        });
      }
    });
    const restarts = !finishedUnrecorded && previous.length === 0;
    yield* restarts ? StallRestarts.during(thread.id, silent.runId, recovery) : recovery;
  }
}).pipe(Effect.ignoreCause({ log: true }));
