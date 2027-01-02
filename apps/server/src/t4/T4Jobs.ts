/**
 * t4 fork: t4's background jobs on T3's shared scheduler (it ticks every 5 s
 * after startup recovery; each job throttles itself). Replaces the old
 * thread tools' 1-minute `tick`.
 */
import { ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as FyiDigest from "./fyiDigest.ts";
import * as T4ArchivedHandoffs from "./T4ArchivedHandoffs.ts";
import * as T4LegacyImport from "./T4LegacyImport.ts";
import * as T4AutoArchive from "./T4AutoArchive.ts";
import * as T4ColdArchive from "./T4ColdArchive.ts";
import * as T4Comms from "./T4Comms.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4MissingBriefs from "./T4MissingBriefs.ts";
import * as T4OwedGuard from "./T4OwedGuard.ts";
import * as T4ReleaseGuard from "./T4ReleaseGuard.ts";
import * as T4ReleaseWatch from "./T4ReleaseWatch.ts";
import * as T4Roles from "./T4Roles.ts";
import * as T4Schedules from "./T4Schedules.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Settle from "./T4Settle.ts";
import * as T4Stalls from "./T4Stalls.ts";
import { isSessionBoxThreadActive } from "./T4Threads.ts";
import { readHelperConversations } from "./remote/sessionBoxConversations.ts";
import { readSetupCommand } from "./remote/sessionBoxSetup.ts";
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

/** Runs `job` at most once per `everyMs`. */
const throttled = Effect.fn("t4.T4Jobs.throttled")(function* <E, R>(
  everyMs: number,
  job: Effect.Effect<void, E, R>,
) {
  const last = yield* Ref.make(0);
  return Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    if (now - (yield* Ref.get(last)) < everyMs) return;
    yield* Ref.set(last, now);
    yield* job;
  });
});

/**
 * Tells the boxes whether a thread still works, how to close an idle agent, which conversation a
 * helper goes on with, and how a project sets its worktrees up. All services are required: without
 * one of them a box would stop under a save, never stop early (AI-844), or come back without its
 * helpers' conversations (AI-914) or its project's setup (AI-940).
 */
export const connectSessionBoxes = Effect.fn("t4.T4Jobs.connectSessionBoxes")(function* (
  boxes: T4SessionBoxManager.T4SessionBoxManager["Service"],
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const reads = yield* Effect.context<
    | ThreadManagementService.ThreadManagementService
    | ProjectionStore.ProjectionStoreV2
    | ProjectService.ProjectService
    | ServerSettings.ServerSettingsService
  >();
  const readThreadActive = (threadId: string) =>
    threads
      .getThreadShell(ThreadId.make(threadId))
      .pipe(Effect.map((thread) => isSessionBoxThreadActive(thread)));
  // A save at the end of a turn does not start a stopped box, so the box waits for it.
  const isThreadActive = (threadId: string) =>
    readThreadActive(threadId).pipe(
      Effect.flatMap((active) =>
        active
          ? Effect.succeed(true)
          : threads.hasUnsettledCheckpointCapture(ThreadId.make(threadId)),
      ),
      Effect.orElseSucceed(() => true),
    );
  boxes.setThreadActivityChecker(isThreadActive);
  boxes.setIdleAgentCloser(providerSessions.releaseIdleOnBox);
  boxes.setConversationReader((box) =>
    readHelperConversations(box).pipe(
      Effect.provideContext(reads),
      Effect.catchCause((cause) =>
        Effect.logWarning(
          "t4 session box copy leaves out its helpers",
          { boxId: box.boxId },
          cause,
        ).pipe(Effect.as([])),
      ),
    ),
  );
  boxes.setSetupCommandReader((threadId) =>
    readSetupCommand(threadId).pipe(
      Effect.provideContext(reads),
      Effect.catchCause((cause) =>
        Effect.logWarning(
          "t4 session box setup leaves out the project's own",
          { threadId },
          cause,
        ).pipe(Effect.as(null)),
      ),
    ),
  );
  return { readThreadActive, isThreadActive };
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const scheduler = yield* Scheduler.Scheduler;
    const settle = yield* T4Settle.T4Settle;
    // Once, after V2's own legacy import has created the thread shells.
    yield* scheduler.register("t4-legacy-import", yield* throttled(3600_000, T4LegacyImport.run));
    yield* scheduler.register("t4-settle-requests", yield* throttled(60_000, settle.sweep));
    yield* scheduler.register("t4-stall-recovery", yield* throttled(60_000, T4Stalls.sweep));
    yield* scheduler.register("t4-missing-briefs", yield* throttled(60_000, T4MissingBriefs.sweep));
    const runWatch = yield* T4RunWatch.T4RunWatch;
    yield* scheduler.register("t4-workflow-runs", yield* throttled(60_000, runWatch.sweep));
    // Each watch keeps its own interval (a minute at the least); the job only looks.
    const replyWatch = yield* T4ReplyWatch.T4ReplyWatch;
    yield* scheduler.register("t4-reply-watches", yield* throttled(30_000, replyWatch.sweep));
    yield* scheduler.register("t4-fyi-digests", yield* throttled(60_000, FyiDigest.sweep));
    yield* scheduler.register("t4-release-guard", yield* throttled(120_000, T4ReleaseGuard.sweep));
    yield* scheduler.register("t4-owed-guard", yield* throttled(300_000, T4OwedGuard.sweep));
    // AI-177: owners no longer hear "still queued / still on staging"; the release watch tells
    // them when their PR is live and tells the release manager about one stuck 24 h after merge.
    yield* scheduler.register("t4-release-watch", yield* throttled(120_000, T4ReleaseWatch.sweep));
    yield* scheduler.register("t4-comms-guard", yield* throttled(120_000, T4Comms.sweep));
    yield* scheduler.register("t4-auto-archive", yield* throttled(600_000, T4AutoArchive.sweep));
    const coldArchiveOpt = yield* Effect.serviceOption(T4ColdArchive.T4ColdArchive);
    if (Option.isSome(coldArchiveOpt)) {
      // Who waits must be known: without that list no thread is archived this round.
      const coldArchiveSweep = Effect.gen(function* () {
        const [activeRunWatches, activeReplyWatches] = yield* Effect.all([
          runWatch.watches,
          replyWatch.watches,
        ]);
        const extraBlockedThreadIds = new Set<string>([
          ...activeRunWatches.map((w) => w.threadId),
          ...activeReplyWatches.map((w) => w.threadId),
        ]);
        yield* coldArchiveOpt.value.sweep({ extraBlockedThreadIds });
      }).pipe(Effect.ignoreCause({ log: true }));
      yield* scheduler.register("t4-cold-archive", yield* throttled(3_600_000, coldArchiveSweep));
    }
    yield* T4ArchivedHandoffs.start();
    yield* scheduler.register(
      "t4-archived-handoffs",
      yield* throttled(60_000, T4ArchivedHandoffs.sweep),
    );
    yield* T4Roles.syncRoleState;
    yield* scheduler.register("t4-role-models", yield* throttled(60_000, T4Roles.sweepModels));
    yield* scheduler.register("t4-roles", yield* throttled(60_000, T4Roles.sweep));
    yield* scheduler.register(
      "t4-schedule-models",
      yield* throttled(60_000, T4Schedules.syncDefaultModels),
    );
    // t4 fork (AI-770, AI-771): Session Box 4-state lifecycle reaper, live credential broadcast,
    // and automatic Spot-reclaim turn recovery.
    const sessionBoxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
    if (Option.isSome(sessionBoxesOpt)) {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const threadLaunchOpt = yield* Effect.serviceOption(ThreadLaunchService.ThreadLaunchService);
      const delivery = yield* T4Delivery.T4Delivery;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const { readThreadActive, isThreadActive } = yield* connectSessionBoxes(
        sessionBoxesOpt.value,
      );
      // AI-825: apart from the reaper, whose sweep waits minutes for each box it stops. A failed
      // read must not start a new idle window, so here it means not working.
      yield* scheduler.register(
        "t4-session-box-working",
        yield* throttled(
          60_000,
          sessionBoxesOpt.value
            .markWorkingBoxes((threadId) =>
              readThreadActive(threadId).pipe(Effect.orElseSucceed(() => false)),
            )
            .pipe(Effect.ignoreCause({ log: true })),
        ),
      );
      yield* scheduler.register(
        "t4-session-box-reap",
        yield* throttled(
          60_000,
          sessionBoxesOpt.value
            .reap({ isThreadActive })
            .pipe(Effect.asVoid, Effect.ignoreCause({ log: true })),
        ),
      );
      yield* scheduler.register(
        "t4-session-box-cred-sync",
        yield* throttled(
          15_000,
          sessionBoxesOpt.value
            .pollCredentialChangesAndBroadcast()
            .pipe(Effect.asVoid, Effect.ignoreCause({ log: true })),
        ),
      );
      yield* scheduler.register(
        "t4-session-box-defaults-sync",
        yield* throttled(
          60_000,
          sessionBoxesOpt.value
            .syncDefaultsToRunningBoxes()
            .pipe(Effect.asVoid, Effect.ignoreCause({ log: true })),
        ),
      );
      // AI-845: a relay restart drops every preview route, and a box may start while no ports are free.
      yield* scheduler.register(
        "t4-session-box-preview-ports",
        yield* throttled(
          30_000,
          sessionBoxesOpt.value
            .syncPreviewPorts()
            .pipe(Effect.asVoid, Effect.ignoreCause({ log: true })),
        ),
      );
      yield* scheduler.register(
        "t4-session-box-silent",
        yield* throttled(
          30_000,
          sessionBoxesOpt.value.checkTroubledBoxes().pipe(Effect.ignoreCause({ log: true })),
        ),
      );
      yield* scheduler.register(
        "t4-session-box-spot-resume",
        yield* throttled(
          15_000,
          sessionBoxesOpt.value
            .sweepSpotReclaimResumes({
              getThreadShell: (threadId) =>
                threads
                  .getThreadShell(threadId as Parameters<typeof threads.getThreadShell>[0])
                  .pipe(
                    Effect.mapError(
                      (cause) =>
                        new T4SessionBoxManager.T4SessionBoxError({
                          operation: "spot-resume-lookup",
                          threadId,
                          reason: "failed to read thread shell",
                          cause,
                        }),
                    ),
                  ),
              deliver: (input) =>
                delivery.deliver(input).pipe(
                  Effect.asVoid,
                  Effect.mapError(
                    (cause) =>
                      new T4SessionBoxManager.T4SessionBoxError({
                        operation: "spot-resume-deliver",
                        threadId: input.target.id,
                        reason: "failed to deliver spot-reclaim recovery message",
                        cause,
                      }),
                  ),
                ),
            })
            .pipe(Effect.asVoid, Effect.ignoreCause({ log: true })),
        ),
      );
      yield* scheduler.register(
        "t4-session-box-infra-recovery",
        yield* throttled(
          30_000,
          sessionBoxesOpt.value
            .sweepSessionBoxInfraFailures({
              findFailedThreads: (threadIds) =>
                projections.listFailedThreadIds(threadIds.map((id) => ThreadId.make(id))).pipe(
                  Effect.mapError(
                    (cause) =>
                      new T4SessionBoxManager.T4SessionBoxError({
                        operation: "infra-recovery-failed-threads",
                        reason: "failed to read which threads failed",
                        cause,
                      }),
                  ),
                ),
              getThreadShell: (threadId) =>
                threads
                  .getThreadShell(threadId as Parameters<typeof threads.getThreadShell>[0])
                  .pipe(
                    Effect.mapError(
                      (cause) =>
                        new T4SessionBoxManager.T4SessionBoxError({
                          operation: "infra-recovery-lookup",
                          threadId,
                          reason: "failed to read thread shell",
                          cause,
                        }),
                    ),
                  ),
              getLatestFailureInfo: Effect.fn("t4.T4Jobs.getLatestFailureInfo")(function* (thread) {
                const parts: Array<string> = [];
                if (typeof thread.lastError === "string" && thread.lastError.trim().length > 0) {
                  parts.push(thread.lastError.trim());
                }
                let latestCode: string | null = null;
                if (thread.latestRunId !== null) {
                  const records = yield* threads
                    .getProjectThreadRecords(
                      { projectId: thread.projectId, threadId: thread.id },
                      ["turnItems"],
                      {
                        turnItemTypes: ["error"],
                        turnItemRunIds: [thread.latestRunId],
                      },
                    )
                    .pipe(Effect.orElseSucceed(() => ({ turnItems: [] })));
                  let latestErrorMsg: string | null = null;
                  let latestOrdinal = -1;
                  let latestIsFailed = false;
                  for (const item of records.turnItems) {
                    if (item.type !== "error") continue;
                    const isFailed = item.status === "failed";
                    // Prefer failed error items over cancelled ones from earlier retried setup attempts.
                    if (
                      (isFailed && !latestIsFailed) ||
                      (isFailed === latestIsFailed && item.ordinal >= latestOrdinal)
                    ) {
                      latestIsFailed = isFailed;
                      latestOrdinal = item.ordinal;
                      latestCode = item.failure.code ?? null;
                      latestErrorMsg =
                        item.failure.message.trim().length > 0 ? item.failure.message.trim() : null;
                    }
                  }
                  if (latestErrorMsg !== null && !parts.includes(latestErrorMsg)) {
                    parts.push(latestErrorMsg);
                  }
                }
                return {
                  message: parts.length > 0 ? parts.join("\n") : null,
                  code: latestCode,
                };
              }),
              ...(Option.isSome(threadLaunchOpt)
                ? {
                    retryPreparation: (input) =>
                      threadLaunchOpt.value.retryPreparation(input).pipe(
                        Effect.asVoid,
                        Effect.mapError(
                          (cause) =>
                            new T4SessionBoxManager.T4SessionBoxError({
                              operation: "infra-recovery-retry-preparation",
                              threadId: input.threadId,
                              reason: "failed to retry workspace preparation",
                              cause,
                            }),
                        ),
                      ),
                  }
                : {}),
              deliver: (input) =>
                delivery.deliver(input).pipe(
                  Effect.asVoid,
                  Effect.mapError(
                    (cause) =>
                      new T4SessionBoxManager.T4SessionBoxError({
                        operation: "infra-recovery-deliver",
                        threadId: input.target.id,
                        reason: "failed to deliver session box infra recovery message",
                        cause,
                      }),
                  ),
                ),
            })
            .pipe(Effect.asVoid, Effect.ignoreCause({ log: true })),
        ),
      );
    }
  }),
);
