/** t4 fork: reads a thread's open question card with the brief it shows (`questionBrief.ts`). */
import type {
  OrchestrationV2RuntimeRequest,
  OrchestrationV2ThreadShell,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import type * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import {
  ACTIVE_RUN_STATUSES,
  assembleQuestionBrief,
  briefContinuationRuns,
  endedBeforeCut,
  postedQuestionCall,
} from "./questionBrief.ts";

type Shell = OrchestrationV2ThreadShell;

export const isNonBlockingMessageQuestion = (req: Shell["pendingRuntimeRequest"]): boolean =>
  req !== null && req.kind === "user_input" && req.blocking === false;

export const readOpenQuestionBrief = Effect.fn("t4.readOpenQuestionBrief")(function* (input: {
  readonly threads: ThreadManagementService.ThreadManagementServiceShape;
  readonly thread: Shell;
  readonly open: OrchestrationV2RuntimeRequest;
  readonly item: Extract<OrchestrationV2TurnItem, { readonly type: "user_input_request" }>;
  readonly requestItems: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly runtimeRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>;
}) {
  const { threads, thread, open, item, requestItems, runtimeRequests } = input;
  let allRead = true;
  const unread = () => {
    allRead = false;
    return [];
  };
  const askedAt = DateTime.toEpochMillis(open.createdAt);
  const runs =
    item.runId === null
      ? []
      : yield* threads
          .getProjectThreadRecords({ projectId: thread.projectId, threadId: thread.id }, ["runs"])
          .pipe(
            Effect.map((r) => r.runs),
            Effect.orElseSucceed(unread),
          );
  const asked = runs.find((run) => run.id === item.runId);
  // AI-850: the question call itself, in whichever turn recorded it.
  const callRef = open.nativeRequestRef;
  const callId = callRef?.nativeId ?? null;
  const callItems =
    callRef === null || callId === null
      ? []
      : yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["turnItems"],
            {
              turnItemTypes: ["dynamic_tool"],
              turnItemNodeIds: [
                IdAllocator.derive.nodeFromProviderItem({
                  driver: callRef.driver,
                  nativeItemId: callId,
                }),
              ],
            },
          )
          .pipe(
            Effect.map((r) => r.turnItems),
            Effect.orElseSucceed(unread),
          );
  const continuationRuns = briefContinuationRuns({
    runs,
    askedRunId: item.runId,
    openRequestId: open.id,
    askedAt,
    requestItems,
    runtimeRequests,
    dynamicTools: callItems,
  });
  const recentRunIds =
    asked === undefined
      ? item.runId === null
        ? []
        : [item.runId]
      : runs
          .filter((run) => run.ordinal >= asked.ordinal)
          .sort((a, b) => a.ordinal - b.ordinal)
          .slice(0, 6)
          .map((run) => run.id);
  const briefRunIds = [
    ...new Set([...continuationRuns.map((run) => run.id), ...recentRunIds]),
  ].slice(0, 8);
  // Until the call's result is recorded, a waiting wake can still bring it, however far back it queues.
  const waitingRunIds =
    callId === null || postedQuestionCall(callItems, callId) !== undefined
      ? []
      : runs.filter((run) => ACTIVE_RUN_STATUSES.has(run.status)).map((run) => run.id);
  const runIds = [...new Set([...briefRunIds, ...waitingRunIds])];
  const messages =
    runIds.length === 0
      ? []
      : yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["messages"],
            {
              messageRunIds: runIds,
            },
          )
          .pipe(
            Effect.map((r) => r.messages),
            Effect.orElseSucceed(unread),
          );
  // AI-154 / AI-561: read send_to_user tool calls and provider error items for the asking + continuation runs.
  // AI-850: and the reply items, for their order.
  const runItems =
    runIds.length === 0
      ? []
      : yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["turnItems"],
            {
              turnItemTypes: ["dynamic_tool", "error", "assistant_message"],
              turnItemRunIds: runIds,
            },
          )
          .pipe(
            Effect.map((r) => r.turnItems),
            Effect.orElseSucceed(unread),
          );
  // AI-878: whether a cut turn had ended needs all it did. Few turns are cut after a finished reply,
  // so only those are read in full.
  const cutRunIds = continuationRuns
    .filter((run) => endedBeforeCut(run, runItems))
    .map((run) => run.id);
  const cutRunItems =
    cutRunIds.length === 0
      ? []
      : yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["turnItems"],
            { turnItemRunIds: cutRunIds },
          )
          .pipe(
            Effect.map((r) => r.turnItems),
            Effect.orElseSucceed(unread),
          );
  const assembled = assembleQuestionBrief({
    messages,
    dynamicTools: runItems,
    errorItems: runItems,
    cutRunItems,
    requestItems,
    runtimeRequests,
    askedAt,
    askedRunId: item.runId,
    openRequestId: open.id,
    runs,
    responseMode: open.responseCapability.type,
    questions: item.questions,
  });
  return { ...assembled, runs, allRead };
});

/** The message-mode question `thread` waits on and its brief, if it has one and it can be read. */
export const readOpenCard = Effect.fn("t4.readOpenCard")(function* (
  threads: ThreadManagementService.ThreadManagementServiceShape,
  thread: Shell,
) {
  const pending = thread.pendingRuntimeRequest;
  if (pending === null || !isNonBlockingMessageQuestion(pending)) return undefined;
  const records = yield* threads
    .getProjectThreadRecords(
      { projectId: thread.projectId, threadId: thread.id },
      ["turnItems", "runtimeRequests"],
      { turnItemTypes: ["user_input_request"] },
    )
    .pipe(Effect.orElseSucceed(() => null));
  const open = records?.runtimeRequests.find(
    (candidate) => candidate.status === "pending" && candidate.id === pending.id,
  );
  const item = records?.turnItems.find(
    (candidate) => candidate.type === "user_input_request" && candidate.requestId === pending.id,
  );
  if (
    records === null ||
    open?.responseCapability.type !== "message" ||
    item?.type !== "user_input_request"
  ) {
    return undefined;
  }
  const { briefStatus, runs, allRead } = yield* readOpenQuestionBrief({
    threads,
    thread,
    open,
    item,
    requestItems: records.turnItems,
    runtimeRequests: records.runtimeRequests,
  });
  // A brief that could not be read would look like a missing one.
  return allRead ? { requestId: open.id, briefStatus, runs } : undefined;
});
