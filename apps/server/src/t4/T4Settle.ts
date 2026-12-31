/**
 * t4 fork: settling refused for release managers, standing roles, user-kept threads, live owed
 * handoffs, and pending release-manager handoffs; retires dev footprint and settles at turn end.
 */
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import { CommandId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import { isRunning, isSettled, shortId } from "./T4Threads.ts";
// t4 fork (AI-770, AI-771): Session Box retire script execution & State 4 termination on settle.
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

type Shell = OrchestrationV2ThreadShell;

const SETTLE_CANCELLED_NOTE =
  "Note from the thread tools: your settle was cancelled because a message arrived after it. " +
  "Handle that message; if your work is still fully closed afterwards (nothing owed, nothing " +
  "awaiting the user), settle again as the last act of this turn.";

/** AI-167: the user said to keep this thread open; only they close it. */
export const keepOpenRefusal = (kept: T4Store.T4KeepOpen) =>
  `the user asked to keep this thread open (${kept.by === "user" ? "from the dashboard" : "in chat"}, ${kept.at}) - don't settle or archive it; end your turn in one line. Only the user lifts it: the dashboard row menu, or \`t3_thread_organize\` \`allow_settle\` when they say so`;

export interface T4SettleShape {
  /** Why this thread may not settle, or undefined. */
  readonly refusal: (thread: Shell) => Effect.Effect<string | undefined>;
  /** Retires the dev footprint, records the request; returns notes for the agent. */
  readonly request: (thread: Shell) => Effect.Effect<ReadonlyArray<string>>;
  /** `tick_settles()`: carry out or drop pending requests. */
  readonly sweep: Effect.Effect<void>;
}

export class T4Settle extends Context.Service<T4Settle, T4SettleShape>()("t3/t4/T4Settle") {}

const make = Effect.gen(function* () {
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const config = yield* T4Config.T4ServerConfig;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const processes = yield* ProcessRunner.ProcessRunner;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const crypto = yield* SecureRandom.SecureRandom;

  const refusal: T4SettleShape["refusal"] = Effect.fn("t4.T4Settle.refusal")(
    function* (thread: Parameters<T4SettleShape["refusal"]>[0]) {
      const world = yield* ledger.world([thread]);
      if (ledger.isReleaseManager(world, thread)) {
        return "release managers never settle - say 'nothing queued, nothing in flight' in one line and stop";
      }
      const kept = (yield* store.keepOpen()).get(thread.id);
      if (kept !== undefined) {
        return keepOpenRefusal(kept);
      }
      const role = T4Ledger.standingRoleOf(world, thread.id);
      if (role !== undefined) {
        return `this thread is the standing role "${role.title}" and never settles - end your turn in one line; the user turns roles off in the dashboard (Settings -> Roles)`;
      }
      const releaseManagers = new Set((yield* store.releaseManagers()).values());
      const owing = world.live.filter((entry) => entry.toThreadId === thread.id);
      if (owing.length > 0) {
        const names = owing
          .slice(0, 5)
          .map((entry) => `"${entry.fromTitle}" (${shortId(entry.fromThreadId)})`)
          .join("; ");
        const owesRm = owing.some((entry) => {
          const from = world.byId.get(entry.fromThreadId);
          return (
            releaseManagers.has(entry.fromThreadId) ||
            (from !== undefined && ledger.isReleaseManager(world, from))
          );
        });
        return owesRm
          ? `you still owe an answer to: ${names} - answer with \`t3_handoff\` (omit \`to\` with \`done: true\` to hand off a PR to the release manager; otherwise pass \`to\` and \`done: true\`) first (\`t3_owed\`)`
          : `you still owe an answer to: ${names} - answer with \`t3_handoff\` (to that thread, done) first (\`t3_owed\`)`;
      }
      // Its `shipped:` would reopen this thread, and done means verified in
      // production: 5 of 12 reopened threads on 2026-10-30 had settled first.
      const release = world.live.find((entry) => {
        if (entry.fromThreadId !== thread.id) return false;
        const target = world.byId.get(entry.toThreadId);
        return (
          target !== undefined &&
          (releaseManagers.has(entry.toThreadId) || ledger.isReleaseManager(world, target))
        );
      });
      if (release !== undefined) {
        return "the release manager still owes you `shipped:` (or `release failed`) for your handoff - settle after it arrives and you have checked production; if the release is no longer wanted, tell the release manager with `t3_handoff` (`to` the release manager, `ask: true`) and wait for its answer";
      }
      return undefined;
    },
    Effect.orElseSucceed(() => undefined),
  );

  const exists = (p: string) => fileSystem.exists(p).pipe(Effect.orElseSucceed(() => false));

  /** `dev_footprint()`: why the worktree has a dev environment to retire, or undefined. */
  const devFootprint = Effect.fn("t4.T4Settle.devFootprint")(function* (top: string) {
    if (yield* exists(path.join(top, ".env"))) return "port allocation";
    if (yield* exists(path.join(top, "backend", ".dev-neon-branch.json"))) return "database fork";
    const out = yield* processes
      .run({
        command: "docker",
        args: ["ps", "-a", "--format", '{{.Label "com.docker.compose.project.working_dir"}}'],
        timeout: "30 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.orElseSucceed(() => undefined));
    if (out === undefined) return "compose stack (unknown - docker unreachable)";
    return out.stdout.split(/\s+/).some((dir) => dir === top) ? "compose stack" : undefined;
  });

  /** The repo's retire script (e.g. `scripts/*dev-retire`), if it has one. */
  const retireScript = Effect.fn("t4.T4Settle.retireScript")(function* (top: string) {
    const glob = config.devRetireGlob;
    if (glob === null) return undefined;
    const dir = path.join(top, path.dirname(glob));
    const pattern = path.basename(glob);
    const suffix = pattern.startsWith("*") ? pattern.slice(1) : pattern;
    const entries = yield* fileSystem.readDirectory(dir).pipe(Effect.orElseSucceed(() => []));
    const match = entries.toSorted().find((entry) => entry.endsWith(suffix));
    return match === undefined ? undefined : path.join(dir, match);
  });

  const request: T4SettleShape["request"] = Effect.fn("t4.T4Settle.request")(function* (
    thread: Parameters<T4SettleShape["request"]>[0],
  ) {
    const notes: Array<string> = [];
    const at = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
    yield* store.setSettleRequest(thread.id, at).pipe(Effect.orDie);
    // A closed thread keeps nothing reserved: wind down its worktree's dev
    // footprint (ports, DB fork, compose stack). Best-effort - the reaper
    // covers any failure.
    if (thread.worktreePath !== null) {
      // t4 fork (AI-770, AI-771): recognize Session Box threads instead of misreading a missing local dir.
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      const remoteBox = Option.isSome(boxesOpt)
        ? ((yield* boxesOpt.value.getBoxForThread(thread.id)) ??
          (yield* boxesOpt.value.getBoxForPath(thread.worktreePath)))
        : null;
      if (Option.isSome(boxesOpt) && remoteBox !== null && remoteBox.state !== "terminated") {
        const manager = boxesOpt.value;
        if (remoteBox.threadId !== thread.id) {
          // Shared-worktree child: detach refcount only, never retire parent's Session Box.
          yield* manager.detachThread(thread.id);
        } else if (remoteBox.state === "hibernated") {
          yield* manager.releasePreviewPorts(remoteBox.boxId).pipe(Effect.ignore);
          notes.push("session box hibernated; preview ports released");
        } else {
          const glob = config.devRetireGlob;
          if (glob === null) {
            yield* manager.releasePreviewPorts(remoteBox.boxId).pipe(Effect.ignore);
            notes.push("no remote dev retire script found; preview ports released");
          } else {
            const ready =
              remoteBox.state === "running"
                ? { box: remoteBox }
                : yield* manager
                    .ensureBoxReady(remoteBox.boxId)
                    .pipe(Effect.orElseSucceed(() => null));
            if (ready === null) {
              yield* manager.releasePreviewPorts(remoteBox.boxId).pipe(Effect.ignore);
              notes.push(
                "settle: could not wake session box for retire - preview ports released; the reaper will clean up later",
              );
            } else {
              const dir = path.join(thread.worktreePath, path.dirname(glob));
              const pattern = path.basename(glob);
              const suffix = pattern.startsWith("*") ? pattern.slice(1) : pattern;
              const entries = yield* manager
                .fsList(ready.box, dir, { wakeIfStopped: false })
                .pipe(Effect.orElseSucceed(() => null));
              const match = entries
                ?.map((e) => e.name)
                .toSorted()
                .find((entry) => entry.endsWith(suffix));
              const remoteRetireScript = match !== undefined ? path.join(dir, match) : undefined;
              if (remoteRetireScript !== undefined) {
                const result = yield* manager
                  .runCommand(ready.box.boxId, {
                    command: remoteRetireScript,
                    args: [],
                    cwd: thread.worktreePath,
                    cgroup: "work",
                    timeoutMs: 300_000,
                    wakeIfStopped: false,
                  })
                  .pipe(Effect.orElseSucceed(() => null));
                notes.push(
                  result === null
                    ? "settle: remote retire failed - the reaper will clean up later"
                    : result.timedOut
                      ? "settle: remote retire timed out - the reaper will clean up later"
                      : result.code === 0
                        ? "remote dev footprint retired"
                        : "settle: remote retire failed - the reaper will clean up later",
                );
              } else {
                yield* manager.releasePreviewPorts(ready.box.boxId).pipe(Effect.ignore);
                notes.push("no remote dev retire script found; preview ports released");
              }
            }
          }
        }
      } else {
        const script = yield* retireScript(thread.worktreePath);
        if (script !== undefined) {
          if ((yield* devFootprint(thread.worktreePath)) === undefined) {
            notes.push("no dev environment to retire");
          } else {
            const result = yield* processes
              .run({
                command: script,
                args: [],
                cwd: thread.worktreePath,
                timeout: "300 seconds",
                timeoutBehavior: "timedOutResult",
              })
              .pipe(Effect.orElseSucceed(() => undefined));
            notes.push(
              result === undefined
                ? "settle: retire failed - the reaper will clean up later"
                : result.timedOut
                  ? "settle: retire timed out - the reaper will clean up later"
                  : result.code === 0
                    ? "dev footprint retired"
                    : "settle: retire failed - the reaper will clean up later",
            );
          }
        }
      }
    }
    // Wakes are scheduled tasks posted into this thread.
    const scheduledTasks = yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService);
    const wakes =
      scheduledTasks._tag === "Some"
        ? (yield* scheduledTasks.value
            .list()
            .pipe(Effect.orElseSucceed(() => ({ tasks: [] })))).tasks.filter(
            (task) => task.threadId === thread.id && task.enabled && task.nextRunAt !== null,
          )
        : [];
    if (wakes.length > 0) {
      notes.push(
        `note: wake ${wakes.map((w) => `"${w.title}" (${w.id})`).join(", ")} still pending - cancel it (\`delete_scheduled_task\`) unless you mean to come back`,
      );
    }
    notes.push(
      `settling "${thread.title}" - it closes when this turn ends; do not start new work here`,
    );
    return notes;
  });

  const sweep: T4SettleShape["sweep"] = Effect.gen(function* () {
    const requests = yield* store.settleRequests();
    if (requests.size === 0) return;
    const kept = yield* store.keepOpen();
    for (const [threadId, requestedAt] of requests) {
      if (kept.has(threadId)) {
        yield* store.clearSettleRequest(threadId);
        continue;
      }
      const thread = yield* threads
        .getThreadShell(threadId as Shell["id"])
        .pipe(Effect.orElseSucceed(() => null));
      if (
        thread === null ||
        thread.deletedAt !== null ||
        thread.archivedAt !== null ||
        isSettled(thread)
      ) {
        yield* store.clearSettleRequest(threadId);
        continue;
      }
      const askedMs = Date.parse(requestedAt);
      const latestUserMs =
        thread.latestUserMessageAt === null
          ? null
          : DateTime.toEpochMillis(thread.latestUserMessageAt);
      if (latestUserMs !== null && latestUserMs > askedMs) {
        const records = yield* threads
          .getProjectThreadRecords({ projectId: thread.projectId, threadId: thread.id }, [
            "messages",
          ])
          .pipe(Effect.orElseSucceed(() => null));
        const later = (records?.messages ?? []).filter(
          (message) =>
            message.role === "user" && DateTime.toEpochMillis(message.createdAt) > askedMs,
        );
        const notices = yield* store.noticeIds(later.map((message) => message.id));
        const onlyNotices = later.length > 0 && later.every((message) => notices.has(message.id));
        if (!onlyNotices) {
          yield* store.clearSettleRequest(threadId);
          yield* Effect.logInfo("t4 settle dropped: new message after the request", { threadId });
          yield* delivery
            .deliver({
              target: thread,
              text: SETTLE_CANCELLED_NOTE,
              force: true,
              createdBy: "system",
              creationSource: "server",
            })
            .pipe(Effect.ignore);
          continue;
        }
      }
      if (isRunning(thread) || thread.pendingRuntimeRequest !== null) continue;
      const uuid = yield* crypto.uuidV4().pipe(Effect.orDie);
      const settled = yield* threads
        .dispatch({
          type: "thread.settle",
          commandId: CommandId.make(`t4:settle:${uuid}`),
          threadId: thread.id,
        })
        .pipe(
          Effect.as(true),
          Effect.orElseSucceed(() => false),
        );
      if (settled) {
        yield* store.clearSettleRequest(threadId);
        // t4 fork (AI-771): when a worktree is bound, ThreadSettlementService checks shared
        // worktree ownership, runs settle scripts, and terminates the Session Box without racing.
        if (thread.worktreePath === null) {
          const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
          if (Option.isSome(boxesOpt)) {
            const box = yield* boxesOpt.value.getBoxForThread(thread.id);
            if (box !== null && box.state !== "terminated") {
              if (box.threadId === thread.id) {
                yield* boxesOpt.value.terminateBox(box.boxId).pipe(Effect.ignore);
              } else {
                yield* boxesOpt.value.detachThread(thread.id);
              }
            }
          }
        }
        yield* Effect.logInfo("t4 settled", { threadId });
      }
    }
  }).pipe(Effect.ignoreCause({ log: true }));

  return T4Settle.of({ refusal, request, sweep });
});

export const layer = Layer.effect(T4Settle, make);
