/**
 * t4 fork: handlers for the session-tooling tools (tools.ts).
 * Each mirrors its `t3agents.py` command; messages to the agent keep the
 * CLI's wording where it carried a rule.
 */
import {
  CommandId,
  MessageId,
  OrchestratorMcpFailure,
  type OrchestrationV2ThreadShell,
  type Project as ProjectRow,
  ProjectId,
  ThreadId,
  type ThreadPullRequestLink,
} from "@t3tools/contracts";
import { isLongLivedBranchName } from "@t3tools/shared/git";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import type { Tool } from "effect/ai";
import * as SqlClient from "effect/sql/SqlClient";

import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as Project from "../../../project/ProjectService.ts";
import * as ScheduledTasks from "../../../scheduledTasks/ScheduledTaskService.ts";
import { threadPullRequestsOf } from "../../../sourceControl/threadPullRequests.ts";
import * as T4Comms from "../../../t4/T4Comms.ts";
import * as T4Config from "../../../t4/T4Config.ts";
import * as T4Decisions from "../../../t4/T4Decisions.ts";
import * as T4Delivery from "../../../t4/T4Delivery.ts";
import * as T4Facts from "../../../t4/T4Facts.ts";
import * as FyiDigest from "../../../t4/fyiDigest.ts";
import * as T4Ledger from "../../../t4/T4Ledger.ts";
import { releaseManagerBriefFor } from "../../../t4/rmBrief.ts";
import * as T4Releases from "../../../t4/T4Releases.ts";
import * as T4ReplyWatch from "../../../t4/T4ReplyWatch.ts";
import * as T4RunWatch from "../../../t4/T4RunWatch.ts";
import * as T4Spawn from "../../../t4/T4Spawn.ts";
import * as T4Store from "../../../t4/T4Store.ts";
import { handoffGuard } from "../../../t4/handoffGuard.ts";
// t4 fork (AI-770): resolve Session Box watch cwd to main checkout on mserv.
import * as T4SessionBoxManager from "../../../t4/remote/T4SessionBoxManager.ts";
import {
  registerActiveThreadRole,
  unregisterActiveThreadRole,
} from "../../../t4/roleInstructions.ts";
import * as ToolCallLog from "../../../t4/toolCallLog.ts";
import {
  ago,
  issueIdIn,
  isRetired,
  lastActivityMs,
  resolveThreadRef,
  shortId,
  stateOf,
  whereOf,
} from "../../../t4/T4Threads.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { canReadToolOutputFile } from "../../largeToolOutput.ts";
import { readCaller, unavailable } from "../../threadAccess.ts";
import { HandoffTool, T4Toolkit } from "./tools.ts";

type Shell = OrchestrationV2ThreadShell;

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });

const ledgerUnavailable = () => unavailable();

const summaryOf = (thread: Shell, nowMs: number) => ({
  threadId: thread.id,
  shortId: shortId(thread.id),
  title: thread.title,
  state: stateOf(thread, nowMs),
});

/** A thread by reference, with t4's ambiguity message. */
const resolveRef = (ref: string, world: T4Ledger.T4World) => {
  const found = resolveThreadRef(ref, world.threads);
  switch (found.type) {
    case "found":
      return Effect.succeed(found.thread);
    case "none":
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "thread_not_found",
          message: `no thread matches '${ref}' (see \`t3_thread_list\`)`,
        }),
      );
    case "ambiguous":
      return Effect.fail(
        invalid(
          `'${ref}' matches several threads - use an id:\n` +
            found.matches
              .slice(0, 8)
              .map((thread) => `  ${shortId(thread.id)}  ${thread.title}`)
              .join("\n"),
        ),
      );
  }
};

/** The calling thread; these tools act as a thread. */
const callerThread = Effect.gen(function* () {
  const { caller } = yield* readCaller();
  if (caller === undefined) {
    return yield* invalid("This tool acts as a T3 thread; call it from inside one.");
  }
  return caller;
});

const probeWorldFor = (thread: Shell, rms: ReadonlyMap<string, string>): T4Ledger.T4World => ({
  threads: [thread],
  byId: new Map([[thread.id, thread]]),
  releaseManagers: new Set(rms.values()),
  open: [],
  live: [],
});

/** Resolves a thread reference without scanning full archived snapshots. */
const resolveTargetThread = Effect.fn("t4.resolveTargetThread")(function* (
  ref: string | undefined,
) {
  if (ref === undefined) return yield* callerThread;
  const wanted = ref.trim();
  const { threads } = yield* readCaller();
  if (wanted.length > 0) {
    const exact = yield* threads
      .getThreadShell(ThreadId.make(wanted))
      .pipe(Effect.orElseSucceed(() => null));
    if (exact !== null && exact.deletedAt === null) return exact;
  }
  const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
  if (Option.isSome(sqlOpt)) {
    const rows = yield* sqlOpt.value<{
      readonly thread_id: string;
      readonly title: string;
      readonly archived_at: string | null;
    }>`
      SELECT thread_id, title, archived_at
      FROM orchestration_v2_projection_threads
      WHERE deleted_at IS NULL
    `.pipe(NodeSqliteClient.readOnly, Effect.option);
    if (Option.isSome(rows)) {
      const found = resolveThreadRef(
        ref,
        rows.value.map((row) => ({
          id: ThreadId.make(row.thread_id),
          title: row.title,
          archivedAt:
            row.archived_at === null
              ? null
              : Option.getOrElse(DateTime.make(row.archived_at), () => DateTime.makeUnsafe(0)),
        })),
      );
      switch (found.type) {
        case "found": {
          const shell = yield* threads
            .getThreadShell(found.thread.id)
            .pipe(Effect.mapError(unavailable));
          if (shell !== null && shell.deletedAt === null) return shell;
          return yield* new OrchestratorMcpFailure({
            code: "thread_not_found",
            message: `no thread matches '${ref}' (see \`t3_thread_list\`)`,
          });
        }
        case "none":
          return yield* new OrchestratorMcpFailure({
            code: "thread_not_found",
            message: `no thread matches '${ref}' (see \`t3_thread_list\`)`,
          });
        case "ambiguous":
          return yield* invalid(
            `'${ref}' matches several threads - use an id:\n` +
              found.matches
                .slice(0, 8)
                .map((thread) => `  ${shortId(thread.id)}  ${thread.title}`)
                .join("\n"),
          );
      }
    }
  }
  const ledger = yield* T4Ledger.T4Ledger;
  const activeWorld = yield* ledger
    .world({ location: "active" })
    .pipe(Effect.mapError(ledgerUnavailable));
  const activeFound = resolveThreadRef(ref, activeWorld.threads);
  if (activeFound.type === "found") return activeFound.thread;
  if (activeFound.type === "ambiguous") return yield* resolveRef(ref, activeWorld);
  const allWorld = yield* ledger
    .world({ includeArchived: true })
    .pipe(Effect.mapError(ledgerUnavailable));
  return yield* resolveRef(ref, allWorld);
});

/** Finds a project's release manager via direct lookup, falling back to a title-prefix scan. */
const findProjectReleaseManager = Effect.fn("t4.findProjectReleaseManager")(function* (
  projectId: ProjectId,
  includeRetired: boolean,
) {
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const config = yield* T4Config.T4ServerConfig;
  const { threads } = yield* readCaller();
  const recorded = (yield* store.releaseManagers().pipe(Effect.mapError(ledgerUnavailable))).get(
    projectId,
  );
  if (recorded !== undefined) {
    const known = yield* threads
      .getThreadShell(ThreadId.make(recorded))
      .pipe(Effect.orElseSucceed(() => null));
    if (known !== null && known.deletedAt === null && (includeRetired || !isRetired(known))) {
      return known;
    }
  }
  const rmWorld = yield* ledger
    .world({
      ...(includeRetired ? { includeArchived: true } : { location: "active" }),
      projectId,
      titlePrefix: config.releaseManagerTitlePrefix,
      excludeSubagents: true,
    })
    .pipe(Effect.mapError(ledgerUnavailable));
  return yield* ledger
    .findReleaseManager(rmWorld, projectId, includeRetired)
    .pipe(Effect.mapError(ledgerUnavailable));
});

const nowMs = Clock.currentTimeMillis;

/**
 * t4 fork: owners schedule a check for `shipped:`; 31 of 59 such wakes fired
 * after it had arrived (usa-rs, 2026-10-30). Name them so the owner deletes
 * the ones that were only for this release.
 */
const pendingWakesNote = Effect.fn("t4.pendingWakesNote")(function* (
  threadId: string,
  now: number,
) {
  const scheduled = yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService);
  if (Option.isNone(scheduled)) return "";
  const { tasks } = yield* scheduled.value
    .list()
    .pipe(Effect.orElseSucceed(() => ({ tasks: [] as ReadonlyArray<never> })));
  const pending = tasks.filter(
    (task) =>
      task.threadId === threadId &&
      task.enabled &&
      task.schedule.type === "once" &&
      task.nextRunAt !== null &&
      Date.parse(String(task.nextRunAt)) > now,
  );
  if (pending.length === 0) return "";
  return (
    `\n\n---\nYour pending wake${pending.length === 1 ? "" : "s"}: ` +
    pending
      .slice(0, 5)
      .map((task) => `"${task.title}" (${task.id}, ${String(task.nextRunAt)})`)
      .join("; ") +
    ". Delete any that was only to check for this release (`delete_scheduled_task`)."
  );
});

const handoffHeader = (me: Shell, labels: ReadonlyArray<string>) =>
  `HANDOFF from "${me.title}" (${shortId(me.id)}, ${whereOf(me)}), ${labels.join(" · ")}:\n\n`;

export const prOfHandoff = T4Releases.prOfHandoff;

export const releaseNotice = T4Releases.releaseNotice;

/** When each thread last read release_queue, for its rows' `changed` flag. */
const lastReads = new Map<string, string>();

/** A project by id or title (case-insensitive, unique partial), default the caller's. */
const projectOf = Effect.fn("t4.projectOf")(function* (ref: string | undefined, fallback: string) {
  const projects = yield* Project.ProjectService;
  if (ref === undefined || ref.trim() === "") {
    const own = Option.getOrUndefined(
      yield* projects.getById(fallback as never).pipe(Effect.mapError(unavailable)),
    );
    if (own === undefined) return yield* invalid("Your thread's project was not found.");
    return { id: own.id as string, title: own.title };
  }
  const shells = yield* projects.listShells().pipe(Effect.mapError(unavailable));
  const needle = ref.trim().toLowerCase();
  const exact = shells.filter(
    (shell) => shell.id === ref.trim() || shell.title.toLowerCase() === needle,
  );
  const matches =
    exact.length > 0 ? exact : shells.filter((shell) => shell.title.toLowerCase().includes(needle));
  if (matches.length === 1) return { id: matches[0]!.id as string, title: matches[0]!.title };
  return yield* invalid(
    matches.length === 0
      ? `no project matches '${ref}'`
      : `'${ref}' matches several projects: ${matches.map((shell) => shell.title).join(", ")}`,
  );
});

const releaseEntryOf = (row: T4Store.T4ReleaseRow, world: T4Ledger.T4World, now: number) => {
  const owner = row.ownerThreadId === null ? undefined : world.byId.get(row.ownerThreadId);
  return {
    ...T4Releases.dependencyFields(row),
    pr: row.pr,
    state: row.state,
    title: row.title,
    issue: row.issue,
    owner:
      owner !== undefined
        ? summaryOf(owner, now)
        : row.ownerThreadId === null
          ? null
          : {
              threadId: ThreadId.make(row.ownerThreadId),
              shortId: shortId(row.ownerThreadId),
              title: row.ownerTitle ?? row.ownerThreadId,
              state: "deleted",
            },
    commit: row.commitSha,
    note: row.note,
    queuedAt: row.queuedAt,
    mergedAt: row.mergedAt,
    stagedAt: row.stagedAt,
    shippedAt: row.shippedAt,
  };
};

const parseIssue = (input: {
  readonly identifier?: string | undefined;
  readonly url?: string | undefined;
}) => {
  const fromUrl = input.url === undefined ? null : issueIdIn(input.url.split("/issue/")[1] ?? "");
  const identifier = (input.identifier?.trim().toUpperCase() || fromUrl) ?? null;
  if (identifier === null || !/^[A-Z][A-Z0-9]{0,9}-\d+$/.test(identifier)) {
    return Effect.fail(invalid("Pass the issue identifier (e.g. USA-1234) or its URL."));
  }
  return Effect.succeed({ provider: "linear", identifier, url: input.url ?? null });
};

/** The thread's PRs, without the ones the user took off its stack. */
const linkedPrsOf = (thread: Shell) =>
  threadPullRequestsOf(thread).filter((link) => link.source !== "stack-dismissed");

interface ReleaseRoute {
  /** Whose release manager gets it, and whose queue. */
  readonly project: ProjectRow;
  readonly pr?: number | undefined;
  /** Set when the PR is not one of the sender's own project. */
  readonly elsewhere?: string | undefined;
  /** The sender's linked PRs this hands over. */
  readonly links: ReadonlyArray<ThreadPullRequestLink>;
}

/** A release handoff goes to the project whose repository holds the PR it names (AI-924). */
const releaseRouteOf = Effect.fn("t4.releaseRouteOf")(function* (
  me: Shell,
  own: ProjectRow,
  body: string,
) {
  const links = linkedPrsOf(me);
  const named = T4Releases.handedOffPr(body, links);
  if (named === undefined) {
    return { project: own, links: T4Releases.linksIn(own, links) } satisfies ReleaseRoute;
  }
  const { pr } = named;
  if ("sameNumber" in named) {
    return yield* invalid(
      `Nothing was sent: this thread has a PR #${pr} in ${named.sameNumber.map((link) => link.repository).join(" and in ")}. Name the one you hand off by its URL or as \`${named.sameNumber[0]!.repository}#${pr}\`.`,
    );
  }
  const handedOver = named.link === undefined ? [] : [named.link];
  if (named.repository === undefined) {
    return { project: own, pr, links: handedOver } satisfies ReleaseRoute;
  }
  const { repository } = named.repository;
  const holding = yield* T4Releases.projectsHolding(own, named.repository).pipe(
    Effect.mapError(unavailable),
  );
  const project = holding[0];
  if (project === undefined || holding.length > 1) {
    return yield* invalid(
      `Nothing was sent: ${
        project === undefined
          ? `no project here has the repository ${repository}, so PR #${pr} has no release manager`
          : `${holding.map(({ title }) => `"${title}"`).join(" and ")} each have the repository ${repository} of PR #${pr}`
      }. To ask a release manager yourself, pass \`to\` and \`ask\`.`,
    );
  }
  return {
    project,
    pr,
    links: handedOver,
    ...(project.id === own.id ? {} : { elsewhere: repository }),
  } satisfies ReleaseRoute;
});

/** An owner's handoff to the release manager queues the PR it names (AI-71, AI-558). */
const queueHandedOffPr = Effect.fn("t4.queueHandedOffPr")(function* (
  me: Shell,
  { project, pr, elsewhere }: ReleaseRoute,
) {
  if (pr === undefined) return undefined;
  const store = yield* T4Store.T4Store;
  yield* store
    .queueRelease({
      projectId: project.id,
      pr,
      ownerThreadId: me.id,
      ownerTitle: me.title,
      title: me.title,
      issue: issueIdIn(me.title) ?? undefined,
    })
    .pipe(Effect.ignoreCause({ log: true }));
  return elsewhere === undefined
    ? `PR #${pr} is in the release manager's queue`
    : `PR #${pr} of ${elsewhere} is in the queue of ${project.title}'s release manager`;
});

type HandoffInput = Tool.Parameters<typeof HandoffTool>;
const HandoffResultJson = Schema.fromJsonString(HandoffTool.successSchema);
const decodeHandoffResult = Schema.decodeUnknownOption(HandoffResultJson);
const encodeHandoffResult = Schema.encodeSync(HandoffResultJson);

/** A short stable hash for a handoff's retry key. */
const fnv1a = (text: string) => {
  let hash = 0x811c9dc5;
  for (let index = 0; index < text.length; index += 1) {
    hash ^= text.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0).toString(16);
};

const SAME_MESSAGE_WINDOW_MS = 60 * 60_000;

const claimHandoffLock = Semaphore.makeUnsafe(1);

/**
 * t4 fork: a handoff runs once per retry key (AI-93). A T3 restart cut handoffs mid-call and the
 * agent could not tell whether it had gone out; repeating it now returns the first result.
 */
const handoffOnce = Effect.fn("t4.handoffOnce")(function* (input: HandoffInput) {
  const body = input.message?.trim() ?? "";
  if (input.check === true || body.length === 0) return yield* handoff(input);
  const store = yield* T4Store.T4Store;
  const me = yield* callerThread;
  const now = yield* nowMs;
  const explicit = input.clientRequestId?.trim() || undefined;
  const key = `handoff:${me.id}:${
    explicit ??
    `m${fnv1a([input.to ?? "", input.done, input.ask, input.fyi, input.interrupt, body].join("\u0000"))}`
  }`;
  // Looked up and claimed in one step, or two of the same at once would both go out.
  const claim = Effect.gen(function* () {
    const earlier = yield* store.toolCall(key).pipe(Effect.orElseSucceed(() => undefined));
    const recent =
      earlier !== undefined &&
      (explicit !== undefined || now - Date.parse(earlier.startedAt) < SAME_MESSAGE_WINDOW_MS);
    if (recent && earlier.finishedAt === null && earlier.current) {
      return yield* invalid("this same handoff is being sent right now - don't send it again");
    }
    const first =
      recent && earlier.result !== null
        ? Option.getOrUndefined(decodeHandoffResult(earlier.result))
        : undefined;
    if (first !== undefined && earlier !== undefined) {
      return {
        ...first,
        notes: [
          `already handed over ${ago(Date.parse(earlier.startedAt), now)} ago with this same ${explicit === undefined ? "message" : "clientRequestId"} - not sent again`,
          ...first.notes,
        ],
      };
    }
    yield* store
      .startToolCall({
        id: key,
        threadId: me.id,
        tool: "t3_handoff",
        summary: ToolCallLog.callSummary("t3_handoff", input),
      })
      .pipe(Effect.ignoreCause({ log: true }));
    return undefined;
  }).pipe(claimHandoffLock.withPermit);
  // A claim that was never closed would refuse every later try of this handoff.
  return yield* Effect.uninterruptibleMask((restore) =>
    Effect.gen(function* () {
      const sent = yield* claim;
      if (sent !== undefined) return sent;
      return yield* restore(handoff(input)).pipe(
        Effect.onExit((exit) =>
          store
            .finishToolCall(
              key,
              exit._tag === "Success" ? encodeHandoffResult(exit.value) : "failed",
            )
            .pipe(Effect.ignoreCause({ log: true })),
        ),
      );
    }),
  );
});

/**
 * A handoff to the release manager ends the sender's PR watches: the release manager rides the PR
 * from here, and 405 unwatches a week came right before such a handoff (AI-125).
 * When a specific PR was queued, unwatch only that PR so sibling PRs stay watched (AI-806).
 */
const dropPrWatches = Effect.fn("t4.dropPrWatches")(function* (me: Shell, { links }: ReleaseRoute) {
  const watched = links.filter((link) => link.watch !== undefined);
  if (watched.length === 0) return undefined;
  const { threads } = yield* readCaller();
  const crypto = yield* SecureRandom.SecureRandom;
  for (const link of watched) {
    yield* threads
      .dispatch({
        type: "thread.pull-request.watch",
        commandId: CommandId.make(
          `t4:handoff-unwatch:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
        ),
        threadId: me.id,
        host: link.host,
        repository: link.repository,
        number: link.number,
        watching: false,
      })
      .pipe(Effect.ignore);
  }
  return `stopped watching ${watched.map((link) => `#${link.number}`).join(", ")} - the release manager rides ${watched.length === 1 ? "it" : "them"} now; no need to unwatch`;
});

const handoff = Effect.fn("t4.handoff")(function* (input: HandoffInput) {
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const config = yield* T4Config.T4ServerConfig;
  const projects = yield* Project.ProjectService;
  const now = yield* nowMs;
  const me = yield* callerThread;
  const project = Option.getOrUndefined(
    yield* projects.getById(me.projectId).pipe(Effect.mapError(unavailable)),
  );
  if (project === undefined) return yield* invalid("Your thread's project was not found.");
  const includeRetired = input.includeRetired === true;
  const body = input.message?.trim() ?? "";

  if (input.check === true) {
    const { project: releasing } = yield* releaseRouteOf(me, project, body);
    const rm = yield* findProjectReleaseManager(releasing.id, includeRetired);
    return {
      to: rm === undefined ? null : summaryOf(rm, now),
      isReleaseManager: rm !== undefined,
      createdReleaseManager: false,
      delivery: null,
      settled: 0,
      nowOwesYou: false,
      youStillOweThem: false,
      notes: [
        rm === undefined
          ? `no release manager for ${releasing.id === project.id ? "this project" : releasing.title}`
          : `release manager: ${rm.title}`,
      ],
    };
  }

  const done = input.done === true;
  let ask = input.ask === true;
  const fyi = input.fyi === true;
  if (fyi && ask)
    return yield* invalid("`fyi` asks for nothing; `ask` asks for a reply - pick one");
  if (input.to !== undefined && !(done || ask || fyi)) {
    return yield* invalid(
      "say what this handoff does to the ledger:\n" +
        "  done   it answers what you owe them (settles their handoff to you)\n" +
        "  ask    they owe you a reply (`t3_owed` shows it on their side)\n" +
        "  fyi    neither - nothing settled, nothing asked\n" +
        "`done` combines with `ask` (finished, and now asking something new) or `fyi` (finished, nothing more).",
    );
  }
  if (input.to === undefined && fyi) {
    return yield* invalid(
      "a handoff to the release manager without `to` asks it to release - for information only, pass `to` with `fyi: true` or use `t3_thread_send`",
    );
  }
  if (body.length === 0) return yield* invalid("empty handoff: pass `message`");

  const notes: Array<string> = [];
  const rms = yield* store.releaseManagers().pipe(Effect.mapError(ledgerUnavailable));
  const meIsRm = ledger.isReleaseManager(probeWorldFor(me, rms), me);
  let target: Shell | undefined;
  let route: ReleaseRoute = { project, links: [] };
  if (input.to !== undefined) {
    target = yield* resolveTargetThread(input.to);
    if (target.id === me.id) return yield* invalid("that is this thread");
  } else {
    if (meIsRm) {
      return yield* invalid(
        "you are the release manager - answer owners with `t3_handoff` and `to`",
      );
    }
    route = yield* releaseRouteOf(me, project, body);
    target = yield* findProjectReleaseManager(route.project.id, includeRetired);
    ask = true;
  }

  const world = yield* ledger
    .world(target === undefined ? [me] : [me, target])
    .pipe(Effect.mapError(ledgerUnavailable));
  const targetIsRm = !meIsRm && (target === undefined || ledger.isReleaseManager(world, target));
  const isReleaseHandoff = !meIsRm && input.to === undefined;
  const directToRm = targetIsRm && !isReleaseHandoff;

  const labels = [
    ...(directToRm ? ["direct message (not a release handoff; no PR queued)"] : []),
    ...(done ? ["answers your handoff"] : []),
    ask ? "reply expected" : "no reply needed",
  ];
  if (isReleaseHandoff) {
    const refused = yield* handoffGuard({
      threadId: me.id,
      cwd: me.worktreePath ?? project.workspaceRoot,
      message: body,
      toReleaseManager: true,
      done,
      ask,
      ...(route.pr === undefined || route.elsewhere === undefined
        ? {}
        : {
            pullRequest: {
              repository: route.elsewhere,
              number: route.pr,
              checkout: route.project.workspaceRoot,
            },
          }),
    });
    if (refused !== undefined) return yield* invalid(refused);
  }
  const userWord = isReleaseHandoff ? yield* T4Releases.latestUserWordFor(me, world, now) : "";
  // t4 fork: a release manager's queue and debts ride on the handoff, and it answers through
  // release_queue, so it gets no footer (AI-93: 984 queue reads and 514 t3_owed in 98 h).
  // Queued first, so the brief the release manager reads already lists it.
  if (isReleaseHandoff && target !== undefined) {
    const queued = yield* queueHandedOffPr(me, route);
    if (queued !== undefined) notes.push(queued);
  }
  if (directToRm) {
    const named = T4Releases.handedOffPr(body, linkedPrsOf(me).filter(T4Releases.isOpenLink));
    if (named !== undefined) {
      const targetPr = named.pr;
      const links =
        "sameNumber" in named ? named.sameNumber : named.link === undefined ? [] : [named.link];
      const queues =
        links.length === 0
          ? [(target ?? me).projectId]
          : yield* Effect.forEach(links, (link) =>
              T4Releases.projectsHolding(project, link).pipe(
                Effect.map((holding) => (holding[0] ?? project).id),
                Effect.orElseSucceed(() => project.id),
              ),
            );
      const states = yield* Effect.forEach(queues, (projectId) =>
        store.releaseStates(projectId, [targetPr]).pipe(
          Effect.map((found) => found.get(targetPr)),
          Effect.orElseSucceed(() => undefined),
        ),
      );
      if (states.every((state) => state === undefined || state === "failed")) {
        notes.push(
          links.length > 0
            ? `PR #${targetPr} was NOT queued or handed off for release (explicit \`to\` sends a direct message); to hand off PR #${targetPr} for release, call \`t3_handoff\` without \`to\`.`
            : `PR #${targetPr} was NOT queued (explicit \`to\` sends a direct message, and PR #${targetPr} is not linked to this thread); to release a PR, link it and call \`t3_handoff\` without \`to\`.`,
        );
      }
    } else if (ask) {
      notes.push(
        "Sent as a direct ask to the release manager (no PR queued); omit `to` to hand off a PR for release.",
      );
    }
  }
  const rmBrief =
    targetIsRm && target !== undefined
      ? yield* releaseManagerBriefFor(target, world, ask ? me : undefined)
      : "";
  const header = rmBrief + handoffHeader(me, labels) + userWord;
  // done + ask replaces the inbound entry. Keep the owner's PR when the reply omits it, mentions
  // another PR earlier in prose, or places it past the 160-character summary cap.
  const replyTo =
    meIsRm && ask && target !== undefined
      ? ((done
          ? world.live.find(
              (entry) => entry.fromThreadId === target.id && entry.toThreadId === me.id,
            )
          : undefined) ??
        world.live.find((entry) => entry.fromThreadId === me.id && entry.toThreadId === target.id))
      : undefined;
  const targetLinks =
    meIsRm && ask && target !== undefined ? T4Releases.linksIn(project, linkedPrsOf(target)) : [];
  const targetRows =
    meIsRm && ask && target !== undefined
      ? (yield* store
          .releaseQueue({ projectId: project.id, ownerThreadId: target.id })
          .pipe(Effect.orElseSucceed(() => []))).filter((row) => row.state !== "shipped")
      : [];
  const targetOwnedPrs = new Set<number>([
    ...targetRows.map((row) => row.pr),
    ...targetLinks.map((link) => link.number),
  ]);
  const releasePr =
    meIsRm && ask ? T4Releases.releasePrForOwner(body, targetOwnedPrs, replyTo?.summary) : route.pr;
  const firstLine = (body.split("\n")[0] ?? "").slice(0, 160);
  const summary =
    releasePr && prOfHandoff(firstLine) !== releasePr
      ? `PR #${releasePr} ${firstLine}`.slice(0, 160)
      : firstLine;
  const unwatchedPr = targetLinks.find(
    (link) =>
      link.watch === undefined &&
      T4Releases.isOpenLink(link) &&
      (releasePr === undefined || link.number === releasePr),
  );
  const unwatchedNote =
    unwatchedPr === undefined
      ? ""
      : `\nNote: PR #${unwatchedPr.number} is not currently watched (t4 stopped watching it when you handed off). Call \`watch_pull_request\` after you push so CI wakes you.`;
  // A thread of another project gets back here only by naming a PR of this one's repository.
  const releasesHere =
    target?.projectId === me.projectId ||
    targetRows.length > 0 ||
    targetLinks.some((link) => T4Releases.holdsRepository(project, link));
  const footer =
    ask && !targetIsRm
      ? meIsRm && target !== undefined && !ledger.isReleaseManager(world, target) && releasesHere
        ? `\n\n---\nWhen ready to hand off a PR for release, call \`t3_handoff\` without \`to\`${target.projectId === me.projectId ? "" : " and name the PR by its URL"} (pass \`done: true\` to settle this request). To reply or ask a question without releasing, call \`t3_handoff\` with \`to: "${shortId(me.id)}"\` (\`done: true\`; add \`fyi: true\` if you ask nothing back). \`t3_owed\` lists what you still owe.${unwatchedNote}`
        : `\n\n---\nAnswer with \`t3_handoff\` (to: "${shortId(me.id)}", done: true; add fyi: true if you ask nothing back). \`t3_owed\` lists what you still owe.${unwatchedNote}`
      : "";

  if (target === undefined) {
    const { project } = route;
    // No release manager yet: start one with this handoff as its first turn.
    const crypto = yield* SecureRandom.SecureRandom;
    const launches = yield* ThreadLaunch.ThreadLaunchService;
    const id = yield* crypto.uuidV4().pipe(Effect.orDie);
    const title = `${config.releaseManagerTitlePrefix}: ${project.title}`;
    const repo = project.workspaceRoot.split("/").filter(Boolean).at(-1) ?? project.title;
    const intro =
      `You are the release manager for ${project.title}: this project's one persistent release thread. ` +
      `Load the \`release-manager\` skill, and the repo's \`${repo}-release-manager\` skill if there is one, and ` +
      `follow them. You run in the main checkout and never archive or settle this thread.\n\n`;
    const modelSelection =
      config.releaseManagerModel ?? project.defaultModelSelection ?? me.modelSelection;
    const rmThreadId = ThreadId.make(`t4-rm-${id}`);
    registerActiveThreadRole(rmThreadId, {
      id: `role-rm-${project.id}`,
      kind: "release-manager",
      title,
      brief: "",
    });
    const launched = yield* launches
      .launch({
        commandId: CommandId.make(`t4:rm:${id}`),
        threadId: rmThreadId,
        projectId: project.id,
        title,
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        workspaceStrategy: { type: "root" },
        initialMessage: {
          messageId: MessageId.make(`t4:rm:${id}`),
          senderThreadId: me.id,
          text: intro + header + body + footer,
          attachments: [],
        },
        createdBy: "agent",
        creationSource: "mcp",
      })
      .pipe(
        Effect.onError(() => Effect.sync(() => unregisterActiveThreadRole(rmThreadId))),
        Effect.mapError(unavailable),
      );
    const rmId = launched.projection.thread.id;
    const threads = (yield* readCaller()).threads;
    yield* threads
      .dispatch({
        type: "thread.pin",
        commandId: CommandId.make(`t4:rm-pin:${id}`),
        threadId: rmId,
      })
      .pipe(Effect.ignore);
    yield* store.setReleaseManager(project.id, rmId).pipe(Effect.mapError(ledgerUnavailable));
    yield* store
      .recordHandoff({
        kind: "handoff",
        fromThreadId: me.id,
        fromTitle: me.title,
        toThreadId: rmId,
        projectId: project.id,
        summary,
      })
      .pipe(Effect.mapError(ledgerUnavailable));
    const queued = yield* queueHandedOffPr(me, route);
    if (queued !== undefined) notes.push(queued);
    notes.push(
      `no release manager for ${project.title} - started "${title}", pinned, and handed it this`,
    );
    const unwatched = yield* dropPrWatches(me, route);
    if (unwatched !== undefined) notes.push(unwatched);
    const rmShell = yield* threads.getThreadShell(rmId).pipe(Effect.mapError(unavailable));
    return {
      to:
        rmShell === null
          ? { threadId: rmId, shortId: shortId(rmId), title, state: "running" }
          : summaryOf(rmShell, now),
      isReleaseManager: true,
      createdReleaseManager: true,
      delivery: "started",
      settled: 0,
      nowOwesYou: true,
      youStillOweThem: false,
      notes,
    };
  }

  const settleOwed = store.settleHandoffs({
    fromThreadId: target.id,
    toThreadId: me.id,
    askedBy: DateTime.formatIso(yield* DateTime.now),
  });
  // An answer to a thread whose work is closed has no one to read it: the debt is void.
  if (done && !ask && isRetired(target)) {
    const settled = yield* settleOwed.pipe(Effect.mapError(ledgerUnavailable));
    return {
      to: summaryOf(target, now),
      isReleaseManager: ledger.isReleaseManager(world, target),
      createdReleaseManager: false,
      delivery: null,
      settled,
      nowOwesYou: false,
      youStillOweThem: false,
      notes: [
        `"${target.title}" is ${target.archivedAt === null ? "settled" : "archived"} - its work is closed, so nothing was delivered and anything you owed it is void`,
        ...notes,
      ],
    };
  }
  // t4 fork: a pure fyi soon after the last one to this thread is bundled (fyiDigest).
  const pureFyi = !done && !ask && input.interrupt !== true;
  if (
    pureFyi &&
    (yield* FyiDigest.queueIfRecent({
      from: me.id,
      fromTitle: me.title,
      to: target.id,
      body,
    }))
  ) {
    return {
      to: summaryOf(target, now),
      isReleaseManager: ledger.isReleaseManager(world, target),
      createdReleaseManager: false,
      delivery: "bundled",
      settled: 0,
      nowOwesYou: false,
      youStillOweThem: false,
      notes: [
        `bundled: "${target.title}" gets your no-reply-needed updates at most every 10 minutes, as one message - send fyi only for changes it acts on`,
        ...notes,
      ],
    };
  }
  // t4 fork: owners schedule a check for `shipped:`; 31 of 59 such wakes
  // fired after it had arrived (usa-rs, 2026-10-30). Name them so the owner
  // deletes the ones that were only for this release.
  const wakesNote =
    meIsRm && done && !ledger.isReleaseManager(world, target)
      ? yield* pendingWakesNote(target.id, now)
      : "";
  const delivered = yield* delivery
    .deliver({
      target,
      text: header + body + footer + wakesNote,
      senderThreadId: me.id,
      interrupt: input.interrupt === true,
      // Asking nothing, a done waits for the turn to end like an fyi (AI-125: ~360 steers a week).
      patient: !ask,
      notice: !ask,
    })
    .pipe(Effect.mapError((error) => invalid(error.message)));
  // AI-837: cleared only once the answer is there. Null: it is, but the debt could not be cleared.
  const settled = done ? yield* settleOwed.pipe(Effect.orElseSucceed(() => null)) : 0;
  if (pureFyi) yield* FyiDigest.noteDelivered(me.id, target.id);
  if (isReleaseHandoff) {
    const unwatched = yield* dropPrWatches(me, route);
    if (unwatched !== undefined) notes.push(unwatched);
  } else if (ask) {
    const watched = threadPullRequestsOf(me).filter(
      (link) => link.watch !== undefined && link.source !== "stack-dismissed",
    );
    if (watched.length > 0) {
      const prs = watched.map((link) => `#${link.number}`).join(", ");
      notes.push(
        `still watching ${watched.length === 1 ? "PR" : "PRs"} ${prs} - if this handoff blocks ${watched.length === 1 ? "the PR" : "them"}, call unwatch_pull_request so conflicts/checks don't wake you while blocked; call watch_pull_request again when you push`,
      );
    }
  }
  if (ask) {
    yield* store
      .recordHandoff({
        kind: "handoff",
        fromThreadId: me.id,
        fromTitle: me.title,
        toThreadId: target.id,
        // T4ReleaseGuard looks for who works on a queued PR among its own project's entries.
        projectId:
          releasePr !== undefined && targetOwnedPrs.has(releasePr) ? project.id : target.projectId,
        summary,
      })
      .pipe(Effect.mapError(ledgerUnavailable));
  }
  const isTargetReleaseManager = ledger.isReleaseManager(world, target);
  if (done) {
    notes.push(
      settled === null
        ? `"${target.title}" has your message, but what you owe it could not be cleared just now - see \`t3_owed\``
        : settled > 0
          ? `settled ${settled} open handoff(s) from "${target.title}"`
          : `"${target.title}" had no open handoff to you - done settled nothing`,
    );
  }
  if (ask) notes.push(`"${target.title}" now owes you a reply (\`t3_owed\` with all)`);
  const youStillOweThem =
    !done &&
    world.live.some((entry) => entry.fromThreadId === target.id && entry.toThreadId === me.id);
  if (youStillOweThem) {
    notes.push(
      `you still owe "${target.title}" an answer - pass done on the handoff that finishes it`,
    );
  }
  return {
    to: summaryOf(target, now),
    isReleaseManager: isTargetReleaseManager,
    createdReleaseManager: false,
    delivery: delivered.how,
    settled: settled ?? 0,
    nowOwesYou: ask,
    youStillOweThem,
    notes,
  };
});

export const layer = McpToolAccess.toLayer(T4Toolkit, {
  t3_handoff: McpToolAccess.actsAsCaller(handoffOnce),

  t3_owed: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const ledger = yield* T4Ledger.T4Ledger;
      const now = yield* nowMs;
      const { caller } = yield* readCaller();
      const scopeProjectId =
        input.all === true || caller === undefined
          ? (input.projectId ?? caller?.projectId)
          : undefined;
      const world = yield* (
        input.all === true || caller === undefined
          ? ledger.worldForOpenHandoffs(
              scopeProjectId === undefined
                ? undefined
                : { projectId: ProjectId.make(scopeProjectId) },
            )
          : ledger.world([caller])
      ).pipe(Effect.mapError(ledgerUnavailable));
      let entries = world.live;
      if (input.all === true || caller === undefined) {
        entries =
          scopeProjectId === undefined
            ? entries
            : entries.filter((e) => e.projectId === scopeProjectId);
      } else {
        entries = entries.filter((entry) => entry.toThreadId === caller.id);
      }
      const describe = (id: string, title: string) => {
        const thread = world.byId.get(id);
        return thread === undefined
          ? { threadId: ThreadId.make(id), shortId: shortId(id), title, state: "deleted" }
          : summaryOf(thread, now);
      };
      return {
        entries: entries
          .toSorted((left, right) => left.createdAt.localeCompare(right.createdAt))
          .map((entry) => ({
            id: entry.id,
            kind: entry.kind,
            from: describe(entry.fromThreadId, entry.fromTitle),
            to: describe(
              entry.toThreadId,
              world.byId.get(entry.toThreadId)?.title ?? entry.toThreadId,
            ),
            summary: entry.summary,
            createdAt: entry.createdAt,
            age: ago(Date.parse(entry.createdAt), now),
          })),
      };
    }),
  ),

  t3_decisions: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const ledger = yield* T4Ledger.T4Ledger;
      const now = yield* nowMs;
      const { caller, scope: invocation } = yield* readCaller();
      const canSpill = canReadToolOutputFile(invocation);
      const days = input.days ?? 14;
      const cutoffMs = now - days * 86_400_000;
      const cutoffIso = DateTime.formatIso(DateTime.makeUnsafe(cutoffMs));
      const projectId = input.all === true || caller === undefined ? undefined : caller.projectId;
      const candidateIdsOpt = yield* T4Decisions.candidateThreadIds(cutoffIso, projectId).pipe(
        Effect.option,
      );
      if (Option.isSome(candidateIdsOpt) && candidateIdsOpt.value.length === 0) {
        return { decisions: [], omittedPicks: 0, truncated: false };
      }
      const world = yield* (
        Option.isSome(candidateIdsOpt)
          ? ledger.world({ includeArchived: true, threadIds: candidateIdsOpt.value })
          : ledger.world({
              includeArchived: true,
              ...(projectId === undefined ? {} : { projectId }),
            })
      ).pipe(Effect.mapError(ledgerUnavailable));
      const scope = world.threads.filter(
        (thread) =>
          (input.all === true || caller === undefined || thread.projectId === caller.projectId) &&
          lastActivityMs(thread) >= cutoffMs,
      );
      const decisions: Array<{
        answeredAt: string;
        threadId: ThreadId;
        threadTitle: string;
        question: string;
        answer: string;
        isNote: boolean;
        isMultiSelect: boolean;
      }> = [];
      const extractDecisionPicks = (value: unknown): ReadonlyArray<string> => {
        if (value === null || value === undefined) return [];
        if (typeof value === "string") {
          const trimmed = value.trim();
          return trimmed.length === 0 ? [] : [trimmed];
        }
        if (Array.isArray(value)) return value.flatMap(extractDecisionPicks);
        if (typeof value === "object" && "answers" in value) {
          return extractDecisionPicks((value as { answers?: unknown }).answers);
        }
        const text = String(value).trim();
        return text.length === 0 ? [] : [text];
      };
      // Two indexed queries over every thread in scope (T4Decisions.ts). Read
      // thread by thread, ~190 threads held T3's one reader ~30 s a call and
      // stalled everything behind it (usa-rs, 2026-11-02).
      const byId = new Map(scope.map((thread) => [thread.id as string, thread]));
      const answered = yield* T4Decisions.answeredQuestions(
        [...byId.keys()],
        DateTime.formatIso(DateTime.makeUnsafe(cutoffMs)),
      ).pipe(Effect.orElseSucceed(() => []));
      for (const entry of answered) {
        const thread = byId.get(entry.threadId);
        if (thread === undefined) continue;
        const question = entry.question;
        const raw = entry.answer;
        const isStructuredList =
          Array.isArray(raw) || (typeof raw === "object" && raw !== null && "answers" in raw);
        const picks = extractDecisionPicks(raw);
        const answer = picks.join(", ");
        const labels = new Set((question?.options ?? []).map((option) => option.label));
        const isMultiSelect =
          question?.multiSelect === true || (isStructuredList && picks.length > 1);
        const isNote = isStructuredList
          ? picks.length === 0 || !picks.every((pick) => labels.has(pick))
          : !(
              labels.has(answer) ||
              (answer.includes(",") &&
                answer
                  .split(",")
                  .map((part) => part.trim())
                  .every((part) => labels.has(part)))
            );
        const questionText = question?.question ?? question?.header ?? entry.questionId;
        decisions.push({
          answeredAt: entry.resolvedAt,
          threadId: thread.id,
          threadTitle: thread.title,
          question: questionText,
          answer,
          isNote,
          isMultiSelect,
        });
      }
      // Notes (and multi-select picks) unless asked: every new thread calls this, and with every
      // single-click "Approve + merge when green" pick it returned ~160 KB (usa-rs,
      // 2026-10-30, 341 of 503 entries were picks).
      const terms = [...new Set(input.search?.trim().toLowerCase().split(/\s+/u).filter(Boolean))];
      const ranked = decisions
        .map((entry) => {
          if (terms.length === 0) return { entry, matches: 0 };
          const fields = [entry.question, entry.answer, entry.threadTitle].map((text) =>
            text.toLowerCase(),
          );
          const matches = terms.filter((term) => fields.some((text) => text.includes(term))).length;
          return { entry, matches };
        })
        .filter(({ matches }) => terms.length === 0 || matches > 0)
        .sort(
          (left, right) =>
            right.matches - left.matches ||
            right.entry.answeredAt.localeCompare(left.entry.answeredAt),
        );
      const seen = new Set<string>();
      const kept: Array<{
        answeredAt: string;
        threadId: ThreadId;
        threadTitle: string;
        question: string;
        answer: string;
        isNote: boolean;
      }> = [];
      let omittedPicks = 0;
      let size = 0;
      let truncated = false;
      for (const { entry } of ranked) {
        if (!entry.isNote && !entry.isMultiSelect && input.picks !== true) {
          omittedPicks += 1;
          continue;
        }
        const key = `${entry.question}\u0000${entry.answer}`;
        if (seen.has(key)) continue;
        seen.add(key);
        if (input.limit !== undefined && kept.length >= input.limit) {
          truncated = true;
          continue;
        }
        const question =
          input.full === true
            ? entry.question
            : entry.question.replaceAll(/\s+/g, " ").slice(0, 160).toWellFormed();
        const answer =
          canSpill || input.full === true
            ? entry.answer
            : entry.answer.replaceAll(/\s+/g, " ").slice(0, 800).toWellFormed();
        const { isMultiSelect: _isMultiSelect, ...publicEntry } = entry;
        const short = { ...publicEntry, question, answer };
        if (question.length < entry.question.length || answer.length < entry.answer.length) {
          truncated = true;
        }
        if (!canSpill) {
          size += question.length + answer.length + entry.threadTitle.length + 120;
          if (size > 20_000) {
            truncated = true;
            break;
          }
        }
        kept.push(short);
      }
      return { decisions: kept, omittedPicks, truncated };
    }),
  ),

  link_issue: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const ledger = yield* T4Ledger.T4Ledger;
      const store = yield* T4Store.T4Store;
      const t4Spawn = yield* Effect.serviceOption(T4Spawn.T4Spawn);
      const issue = yield* parseIssue(input);
      const runLink = Effect.gen(function* () {
        const now = yield* nowMs;
        const thread = yield* resolveTargetThread(input.thread);
        const existingLinks = yield* store
          .issueLinksFor(issue.provider, issue.identifier)
          .pipe(Effect.mapError(ledgerUnavailable));
        const otherHolderIds = [
          ...new Set(
            existingLinks.map((link) => link.threadId).filter((threadId) => threadId !== thread.id),
          ),
        ].map((threadId) => ThreadId.make(threadId));
        const holderWorld =
          otherHolderIds.length === 0
            ? undefined
            : yield* ledger
                .world({ location: "active", threadIds: otherHolderIds })
                .pipe(Effect.mapError(ledgerUnavailable));
        const holders =
          holderWorld === undefined
            ? []
            : existingLinks
                .map((link) => holderWorld.byId.get(link.threadId))
                .filter(
                  (holder): holder is Shell =>
                    holder !== undefined && holder.id !== thread.id && !isRetired(holder),
                );
        const owner = holders[0];
        if (owner !== undefined && input.force !== true) {
          return yield* invalid(
            `${issue.identifier} is owned by "${owner.title}" (${shortId(owner.id)}) - message that thread, or pass force to take it over`,
          );
        }
        const linkedAt = DateTime.formatIso(DateTime.makeUnsafe(now));
        const linked = yield* store
          .linkIssue({
            threadId: thread.id,
            provider: issue.provider,
            identifier: issue.identifier,
            url: issue.url,
            title: input.title ?? null,
            linkedAt,
          })
          .pipe(Effect.mapError(ledgerUnavailable));
        return {
          linked,
          alreadyLinked: !linked,
          issue: {
            provider: issue.provider,
            identifier: issue.identifier,
            url: issue.url,
            title: input.title ?? null,
            linkedAt,
          },
          previousOwner: owner === undefined ? null : summaryOf(owner, now),
        };
      });
      return Option.isSome(t4Spawn)
        ? yield* t4Spawn.value.withLaunchLock({ issues: [issue.identifier] }, runLink)
        : yield* runLink;
    }),
  ),

  set_thread_role: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const ledger = yield* T4Ledger.T4Ledger;
      const store = yield* T4Store.T4Store;
      const thread = yield* resolveTargetThread(input.thread);
      const world = yield* ledger.world([thread]).pipe(Effect.mapError(ledgerUnavailable));
      if (ledger.isReleaseManager(world, thread)) {
        return yield* invalid(
          `"${thread.title}" is this project's release manager; that is its role`,
        );
      }
      yield* store.setThreadRole(thread.id, input.role).pipe(Effect.mapError(ledgerUnavailable));
      return { threadId: thread.id, role: input.role };
    }),
  ),

  unlink_issue: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const issue = yield* parseIssue(input);
      const thread = yield* resolveTargetThread(input.thread);
      const wasLinked = yield* store
        .unlinkIssue({
          threadId: thread.id,
          provider: issue.provider,
          identifier: issue.identifier,
        })
        .pipe(Effect.mapError(ledgerUnavailable));
      return { wasLinked, identifier: issue.identifier };
    }),
  ),

  list_thread_issues: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const thread = yield* resolveTargetThread(input.thread);
      const links = yield* store.issueLinks(thread.id).pipe(Effect.mapError(ledgerUnavailable));
      return {
        owner: !isRetired(thread),
        issues: links.map((link) => ({
          provider: link.provider,
          identifier: link.identifier,
          url: link.url,
          title: link.title,
          linkedAt: link.linkedAt,
        })),
      };
    }),
  ),

  watch_workflow_run: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const me = yield* callerThread;
      const runWatch = yield* T4RunWatch.T4RunWatch;
      // t4 fork (AI-770): Session Box watches ALWAYS run in project.workspaceRoot on mserv.
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      const isRemoteBox =
        Option.isSome(boxesOpt) &&
        ((yield* boxesOpt.value.getBoxForThread(me.id)) !== null ||
          (me.worktreePath !== null &&
            (yield* boxesOpt.value.getBoxForPath(me.worktreePath)) !== null));
      const project =
        me.worktreePath === null || isRemoteBox
          ? yield* Project.ProjectService.pipe(
              Effect.flatMap((projects) => projects.getById(me.projectId)),
              Effect.map(Option.getOrUndefined),
              Effect.orElseSucceed(() => undefined),
            )
          : undefined;
      const where = {
        threadId: me.id,
        repository: input.repository?.trim() || null,
        cwd: isRemoteBox
          ? (project?.workspaceRoot ?? null)
          : (me.worktreePath ?? project?.workspaceRoot ?? null),
        note: input.note?.trim() || null,
      };
      const commit = input.commit?.trim();
      if (commit !== undefined && commit.length > 0) {
        if (!/^[0-9a-f]{7,40}$/i.test(commit)) {
          return yield* invalid(
            `'${commit}' is not a pushed commit SHA. Resolve the actual 40-character commit SHA first (e.g. \`git rev-parse HEAD\` after pushing, or the PR's merge commit SHA) and pass that to \`watch_workflow_run\`.`,
          );
        }
        const { commit: sha, runs } = yield* runWatch
          .watchCommit({ ...where, commit })
          .pipe(
            Effect.mapError((error) =>
              invalid(`couldn't read runs for ${commit}: ${error.message}`),
            ),
          );
        return {
          watching: true,
          runId: `commit ${sha.slice(0, 10)}`,
          name: `every run for commit ${sha.slice(0, 10)}`,
          status: runs.some((run) => run.status === "in_progress" || run.status === "queued")
            ? "in_progress"
            : "watching",
          conclusion: "",
          url: "",
          failedJobs: [],
          runs: [...runs],
          next: "End your turn now. You are woken when a run for this commit fails or when nothing for it is running, also for runs that start later (checked once a minute); handoffs reach you meanwhile.",
        };
      }
      const runId = String(input.runId ?? "").trim();
      if (!/^\d+$/.test(runId))
        return yield* invalid("pass `commit` (a SHA) or `runId` (a run's number)");
      const { run, watching } = yield* runWatch
        .watch({ ...where, runId })
        .pipe(Effect.mapError((error) => invalid(`couldn't read run ${runId}: ${error.message}`)));
      return {
        watching,
        runId,
        name: run.name,
        status: run.status,
        conclusion: run.conclusion,
        url: run.url,
        failedJobs: [...run.failedJobs],
        next: watching
          ? "End your turn now. A message arrives here when the run finishes (checked once a minute); handoffs reach you meanwhile."
          : "The run already finished; act on its conclusion now.",
      };
    }),
  ),

  wait_for_reply: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const me = yield* callerThread;
      const replyWatch = yield* T4ReplyWatch.T4ReplyWatch;
      const who = input.who.trim();
      if (who.length === 0) return yield* invalid("`who` is required: who you wait on");
      if (input.cancel === true) {
        const gone = yield* replyWatch
          .cancel(me.id, who)
          .pipe(Effect.mapError((error) => invalid(error.message)));
        return {
          waiting: false,
          who,
          check: gone[0]?.check ?? "",
          deadline: "",
          next:
            gone.length > 0
              ? `Stopped waiting on ${who}.${gone.some((w) => w.pending?.reply === true) ? " Their message was already found and is on its way to you." : ""}`
              : `You weren't waiting on ${who}; nothing to cancel.`,
        };
      }
      let check = input.check?.trim() ?? "";
      let via: string | null = null;
      if (input.email !== undefined) {
        if (check.length > 0) return yield* invalid("give `check` or `email`, not both");
        const from = input.email.from?.trim() ?? "";
        const thread = input.email.thread?.trim() ?? "";
        if (from.length === 0 && thread.length === 0)
          return yield* invalid(
            "`email` needs `from` (their address) and/or `thread` (a message id)",
          );
        const quote = (text: string) => `'${text.replaceAll("'", "'\\''")}'`;
        check = [
          "email replies",
          // t4 sets it: when the watch began, or with `follow` the last check that found mail.
          '--since "$T4_WATCH_SINCE"',
          from.length > 0 ? `--from ${quote(from)}` : null,
          thread.length > 0 ? `--thread ${quote(thread)}` : null,
        ]
          .filter((part) => part !== null)
          .join(" ");
        via = "email";
      }
      if (check.length === 0)
        return yield* invalid(
          "give `check` (a command that prints their reply once it exists) or `email` ({from} / {thread})",
        );
      if (via === null) {
        if (/(?:^|[\s;&|{])usars\s+chat\b/.test(check)) via = "chat";
        else if (/(?:^|[\s;&|{])email\s+replies\b/.test(check)) via = "email";
      }
      const follow = input.follow === true;
      if (follow && !check.includes("T4_WATCH_SINCE"))
        return yield* invalid(
          '`follow` needs a `check` that reads `$T4_WATCH_SINCE` (e.g. `--since "$T4_WATCH_SINCE"`): it moves past each message t4 posts, so none is posted twice',
        );
      const deadlineMs = T4ReplyWatch.parseDuration(
        input.deadline ?? (follow ? "7d" : via === "email" ? "2d" : "1d"),
      );
      if (deadlineMs === null || deadlineMs < 60_000 || deadlineMs > T4ReplyWatch.MAX_DEADLINE_MS)
        return yield* invalid("`deadline` is a time from 1m to 14d, like 30m, 2h or 3d");
      const everyMs =
        input.every === undefined
          ? T4ReplyWatch.defaultEvery(deadlineMs)
          : T4ReplyWatch.parseDuration(input.every);
      if (
        everyMs === null ||
        everyMs < T4ReplyWatch.MIN_EVERY_MS ||
        everyMs > T4ReplyWatch.MAX_EVERY_MS
      )
        return yield* invalid("`every` is 1m to 60m");
      // t4 fork (AI-770): Session Box reply watches ALWAYS run in project.workspaceRoot on mserv.
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      const isRemoteBox =
        Option.isSome(boxesOpt) &&
        ((yield* boxesOpt.value.getBoxForThread(me.id)) !== null ||
          (me.worktreePath !== null &&
            (yield* boxesOpt.value.getBoxForPath(me.worktreePath)) !== null));
      const project =
        me.worktreePath === null || isRemoteBox
          ? yield* Project.ProjectService.pipe(
              Effect.flatMap((projects) => projects.getById(me.projectId)),
              Effect.map(Option.getOrUndefined),
              Effect.orElseSucceed(() => undefined),
            )
          : undefined;
      const { watch, replaced } = yield* replyWatch
        .watch({
          threadId: me.id,
          who,
          about: input.about?.trim() || null,
          check,
          via,
          cwd: isRemoteBox
            ? (project?.workspaceRoot ?? null)
            : (me.worktreePath ?? project?.workspaceRoot ?? null),
          deadlineMs,
          everyMs,
          follow,
        })
        .pipe(Effect.mapError((error) => invalid(error.message)));
      if (follow)
        return {
          waiting: true,
          who,
          check,
          deadline: T4ReplyWatch.pacific(watch.deadline),
          next: `${replaced ? "Replaced your earlier watch on " + who + ". " : ""}End your turn now. Every new message in it reaches you as a message (checked every ${Math.round(everyMs / 60_000)} min) until ${T4ReplyWatch.pacific(watch.deadline)}; the dashboard shows you as following ${who}. Stop with \`cancel: true\` when it no longer needs you.`,
        };
      return {
        waiting: true,
        who,
        check,
        deadline: T4ReplyWatch.pacific(watch.deadline),
        next: `${replaced ? "Replaced your earlier watch on " + who + ". " : ""}End your turn now. You get one message when ${who} replies (checked every ${Math.round(everyMs / 60_000)} min). If nobody has by ${T4ReplyWatch.pacific(watch.deadline)}, the wait goes on the user's daily waiting-on-people card - you are not woken, and you never card the user about it; their decision (ask again, go ahead, new information) reaches you as a message. Carry on with other work meanwhile if there is any.`,
      };
    }),
  ),

  waits: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const me = yield* callerThread;
      const ledger = yield* T4Ledger.T4Ledger;
      const replyWatch = yield* T4ReplyWatch.T4ReplyWatch;
      const now = yield* nowMs;
      const allWatches = yield* replyWatch.watches.pipe(
        Effect.mapError((error) => invalid(error.message)),
      );
      const threadIds = [
        ...new Set([me.id, ...allWatches.map((watch) => ThreadId.make(watch.threadId))]),
      ];
      const world = yield* ledger
        .world({ location: "active", threadIds })
        .pipe(Effect.mapError(ledgerUnavailable));
      if (input.digest === true && !T4Comms.isComms(world, me.id))
        return yield* invalid("only the comms role posts the daily waiting-on-people card");
      const open = allWatches
        .filter((w) => input.all === true || w.follow !== true)
        .flatMap((w) => {
          const thread = world.byId.get(w.threadId);
          return thread === undefined || isRetired(thread) ? [] : [{ w, thread }];
        })
        .toSorted(
          (a, b) =>
            Number(T4ReplyWatch.isOverdue(b.w, now)) - Number(T4ReplyWatch.isOverdue(a.w, now)) ||
            a.w.since - b.w.since,
        );
      const rows = open.map(({ w, thread }, index) => ({
        n: index + 1,
        id: w.id,
        who: w.who,
        about: w.about,
        via: w.via,
        thread: summaryOf(thread, now),
        asked: `${T4ReplyWatch.pacific(w.since)} (${ago(w.since, now)} ago)`,
        due: T4ReplyWatch.pacific(w.deadline),
        overdue: T4ReplyWatch.isOverdue(w, now),
        bumps: w.bumps ?? 0,
        lastBump: w.lastBumpAt === undefined ? null : T4ReplyWatch.pacific(w.lastBumpAt),
        bundled: T4ReplyWatch.isBundled(w, now),
        bundledAt: w.bundledAt === undefined ? null : T4ReplyWatch.pacific(w.bundledAt),
        failing: T4ReplyWatch.problemOf(w),
      }));
      if (input.digest !== true) return { waits: rows, digest: null, next: "" };
      const overdue = rows.filter((row) => row.overdue).length;
      const minGroupSize =
        input.minGroupSize === undefined || !Number.isFinite(input.minGroupSize)
          ? 5
          : Math.max(2, Math.floor(input.minGroupSize));
      const groupCounts = new Map<string, number>();
      for (const { w } of open) {
        if (w.follow === true || T4ReplyWatch.isOver(w) || T4ReplyWatch.isBundled(w, now)) continue;
        const key = T4ReplyWatch.personGroupKey(w.who);
        if (key === null) continue;
        groupCounts.set(key, (groupCounts.get(key) ?? 0) + 1);
      }
      const groupedPeople = [...groupCounts.values()].filter(
        (count) => count >= minGroupSize,
      ).length;
      if (overdue === 0 && groupedPeople === 0) {
        return {
          waits: rows,
          digest: null,
          next: "Nothing is overdue and no person reached the grouped-list threshold: post no card today. End your turn in one line.",
        };
      }
      const digest = yield* T4Comms.openDigest(
        me.id,
        rows.map((row) => row.id),
      );
      const cardHeader = groupedPeople > 0 ? "Question" : "Update";
      return {
        waits: rows,
        digest: digest.id,
        next:
          overdue > 0
            ? `Post one \`${cardHeader}\` card now listing these by number (overdue first${groupedPeople > 0 ? `, plus grouped lists for people with ${minGroupSize}+ open waits` : ""}), then end your turn. When the user answers, call \`resolve_wait\` once with a decision for every wait their answer names and \`done: true\`. Until then you owe it.`
            : `No waits are overdue, but ${groupedPeople} ${groupedPeople === 1 ? "person has" : "people have"} ${minGroupSize}+ open unbundled waits: post one \`Question\` card with grouped lists (numbered as listed above), then end your turn. When the user answers, call \`resolve_wait\` once with a decision for every wait their answer names and \`done: true\`. Until then you owe it.`,
      };
    }),
  ),

  resolve_wait: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const me = yield* callerThread;
      const ledger = yield* T4Ledger.T4Ledger;
      const replyWatch = yield* T4ReplyWatch.T4ReplyWatch;
      const world = yield* ledger.world([me]).pipe(Effect.mapError(ledgerUnavailable));
      if (!T4Comms.isComms(world, me.id))
        return yield* invalid(
          "only the comms role resolves waits - tell it what the user decided, or act on your own wait",
        );
      const digest = yield* T4Comms.digestOf(me.id);
      const results: Array<string> = [];
      let failed = false;
      for (const decision of input.decisions ?? []) {
        const ref = decision.wait.trim();
        const byNumber = /^#?\d+$/.test(ref)
          ? digest?.waitIds[Number(ref.replace("#", "")) - 1]
          : undefined;
        const id = byNumber ?? ref;
        const outcome = yield* replyWatch
          .resolve({
            id,
            action: decision.action,
            note: decision.note?.trim() || null,
            ...(decision.source === undefined ? {} : { source: decision.source }),
          })
          .pipe(Effect.result);
        if (Result.isFailure(outcome)) {
          if (input.ignoreClosed === true && outcome.failure.notFound === true) {
            results.push(`${ref}: already closed (skipped)`);
            continue;
          }
          failed = true;
          results.push(`${ref}: NOT SENT - ${outcome.failure.message}`);
          continue;
        }
        const { watch: w, delivered, threadClosed } = outcome.success;
        const detail = threadClosed
          ? " - its thread is closed; wait removed"
          : decision.action === "bundled"
            ? " - deadline advanced without waking its thread"
            : delivered
              ? " - told its thread"
              : " - its thread is closed; wait removed";
        results.push(
          `${ref} (${w.who}${w.about ? `, ${w.about}` : ""}): ${decision.action}${detail}`,
        );
      }
      let closed = false;
      if (input.done === true) {
        if (failed) {
          results.push("digest left open: a decision above was not sent - fix it and call again");
        } else {
          closed = (yield* T4Comms.closeDigest(me.id)) !== undefined;
        }
      }
      return { results, digestClosed: closed };
    }),
  ),

  release_queue: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const ledger = yield* T4Ledger.T4Ledger;
      const store = yield* T4Store.T4Store;
      const delivery = yield* T4Delivery.T4Delivery;
      const projects = yield* Project.ProjectService;
      const now = yield* nowMs;
      const me = yield* callerThread;
      const rms = yield* store.releaseManagers().pipe(Effect.mapError(ledgerUnavailable));
      const meIsRm = ledger.isReleaseManager(probeWorldFor(me, rms), me);
      const notes: Array<string> = [];
      const notified: Array<string> = [];

      const updates = input.prs ?? [];
      const cleared = input.clearedEvent?.trim();
      const dependencies = new Map<number, T4Store.T4ReleaseUpdate["dependency"]>();
      if (updates.length || input.clearedEvent !== undefined) {
        if (!meIsRm || (yield* findProjectReleaseManager(me.projectId, false))?.id !== me.id)
          return yield* invalid("Only this project's current release manager can record releases.");
        if (input.clearedEvent !== undefined && (!cleared || cleared.length > 200))
          return yield* invalid("Use a unique event name of 1–200 characters.");
        const needsExisting = updates.some(
          (u) => u.state === "held" && !u.blockedBy && u.nextAction === undefined && !u.userPause,
        );
        const existingByPr = needsExisting
          ? new Map(
              (yield* store
                .releaseQueue({ projectId: me.projectId })
                .pipe(Effect.mapError(ledgerUnavailable))).map((row) => [row.pr, row] as const),
            )
          : new Map<number, T4Store.T4ReleaseRow>();
        const seen = new Set<number>();
        for (const update of updates) {
          const { pr, blockedBy: b, state, userPause } = update;
          if (!Number.isSafeInteger(pr) || pr <= 0 || seen.has(pr))
            return yield* invalid("Pass each positive PR number once.");
          seen.add(pr);
          if (state === "failed" && !update.note?.trim())
            return yield* invalid(`PR #${pr}: a failed release needs a note`);
          if (userPause === true) {
            if (state !== "held" || b !== undefined || update.nextAction !== undefined)
              return yield* invalid(
                'Use userPause only with state "held" and without blockedBy or nextAction.',
              );
            continue;
          }
          if (!b && update.nextAction === undefined) {
            if (state === "held") {
              const prev = existingByPr.get(pr);
              if (
                prev !== undefined &&
                prev.state === "held" &&
                (prev.dependency !== undefined || prev.userPause === true)
              )
                continue;
              return yield* invalid(
                "Use held with either blockedBy + nextAction (for an operational wait) or userPause: true (for a human pause or gated promotion).",
              );
            }
            continue;
          }
          const nextAction = update.nextAction?.trim();
          if (
            state !== "held" ||
            !b ||
            !nextAction ||
            nextAction.length > 500 ||
            (b.pr === undefined) === (b.event === undefined)
          )
            return yield* invalid(
              "Use held with one blocking PR or event and a nextAction of 1–500 characters.",
            );
          if (b.pr !== undefined) {
            const project =
              b.project === undefined
                ? me.projectId
                : (yield* projectOf(b.project, me.projectId)).id;
            if (
              !Number.isSafeInteger(b.pr) ||
              b.pr <= 0 ||
              (project === me.projectId && b.pr === pr) ||
              b.notBefore !== undefined
            )
              return yield* invalid(
                "Choose a different positive blocking PR. notBefore applies to named events.",
              );
            dependencies.set(pr, {
              managerThreadId: me.id,
              nextAction,
              blockedBy: { project, pr: b.pr },
            });
          } else {
            const event = b.event?.trim();
            if (
              !event ||
              event.length > 200 ||
              b.project !== undefined ||
              (b.notBefore !== undefined &&
                (!/T.*(Z|[+-]\d\d:\d\d)$/.test(b.notBefore) ||
                  !Number.isFinite(Date.parse(b.notBefore))))
            )
              return yield* invalid(
                "Use a unique event in this project and an optional ISO notBefore with time zone.",
              );
            dependencies.set(pr, {
              managerThreadId: me.id,
              nextAction,
              blockedBy: { event, ...(b.notBefore ? { notBefore: b.notBefore } : {}) },
            });
          }
        }
      }
      if (cleared) {
        yield* store
          .clearReleaseEvent(me.projectId, cleared)
          .pipe(Effect.mapError(ledgerUnavailable));
        notes.push(`Recorded event "${cleared}"`);
      }

      // Waiting on a PR this thread doesn't own (AI-93): it hears when it is live (AI-177).
      for (const [ref, stop] of [
        [input.waitFor, false],
        [input.stopWaiting, true],
      ] as const) {
        if (ref === undefined) continue;
        if (!Number.isInteger(ref.pr) || ref.pr <= 0) {
          return yield* invalid(`'${ref.pr}' is not a PR number`);
        }
        const project = yield* projectOf(ref.project, me.projectId);
        const waiter = { projectId: project.id, pr: ref.pr, threadId: me.id };
        if (stop) {
          const changed = yield* store
            .removeReleaseWaiter(waiter)
            .pipe(Effect.mapError(ledgerUnavailable));
          notes.push(
            `${changed ? "no longer waiting" : "you weren't waiting"} on PR #${ref.pr} in ${project.title}`,
          );
        } else {
          const outcome = yield* store
            .waitForRelease(waiter)
            .pipe(Effect.mapError(ledgerUnavailable));
          notes.push(
            outcome
              ? `PR #${ref.pr} in ${project.title} is ${outcome === "shipped" ? "already live in production" : "dropped"}. Continue now, no wait registered.`
              : `waiting on PR #${ref.pr} in ${project.title}: you hear once, when it is live in production (t4 watches the deploys) - end your turn, no wake needed`,
          );
        }
      }

      const written: Array<T4Store.T4ReleaseRow> = [];
      if (updates.length > 0) {
        const before = yield* store
          .releaseStates(
            me.projectId,
            updates.map((update) => update.pr),
          )
          .pipe(Effect.mapError(ledgerUnavailable));
        const crypto = yield* SecureRandom.SecureRandom;
        const batch = {
          releaseId: `manual:${yield* crypto.uuidV4().pipe(Effect.orDie)}`,
          at: DateTime.formatIso(DateTime.makeUnsafe(now)),
        };
        const changed: Array<T4Store.T4ReleaseRow> = [];
        const notice =
          input.notify === false ? undefined : { batch: batch.releaseId, sender: me.id };
        for (const update of updates) {
          if (update.state === "dropped") {
            const removed = yield* store
              .dropRelease({
                projectId: me.projectId,
                pr: update.pr,
                notice,
                note: update.note?.trim() || undefined,
              })
              .pipe(Effect.mapError(ledgerUnavailable));
            if (removed === undefined) {
              notes.push(`PR #${update.pr} was not in the queue - nothing to drop`);
              continue;
            }
            const dropped = {
              ...removed,
              state: "dropped" as const,
              note: update.note?.trim() || removed.note,
            };
            written.push(dropped);
            changed.push(dropped);
            continue;
          }
          const owner =
            update.owner === undefined ? undefined : yield* resolveTargetThread(update.owner);
          const row = yield* store
            .updateRelease({
              projectId: me.projectId,
              pr: update.pr,
              state: update.state,
              dependency: dependencies.get(update.pr),
              userPause: update.userPause,
              ...(update.state === "shipped" ? { ...batch, notice } : {}),
              ownerThreadId: owner?.id,
              ownerTitle: owner?.title,
              title: update.title ?? owner?.title,
              issue:
                update.issue ??
                (owner === undefined ? undefined : (issueIdIn(owner.title) ?? undefined)),
              // t4 fork: a shipped update names the deployed train. Preserve the PR merge SHA.
              ...(update.state === "shipped"
                ? { deployedSha: update.commit?.trim() }
                : { commitSha: update.commit?.trim() || undefined }),
              note: update.note?.trim() || undefined,
            })
            .pipe(Effect.mapError(ledgerUnavailable));
          written.push(row);
          if (before.get(row.pr) !== row.state) changed.push(row);
        }
        const writtenOwnerIds = [
          ...new Set(
            written.flatMap((row) =>
              row.ownerThreadId == null ? [] : [ThreadId.make(row.ownerThreadId)],
            ),
          ),
        ];
        const ownerWorld = yield* ledger
          .world({ includeArchived: true, threadIds: writtenOwnerIds })
          .pipe(Effect.mapError(ledgerUnavailable));
        if (input.notify !== false) {
          const sent = yield* T4Releases.deliverReleases({
            batch: batch.releaseId,
            header: handoffHeader(me, ["answers your handoff", "no reply needed"]),
            wakes: (id) => pendingWakesNote(id, now),
          }).pipe(Effect.mapError(ledgerUnavailable));
          notes.push(...sent.notes);
          notified.push(...sent.notified);
          for (const row of changed) {
            if ((row.state === "shipped" || row.state === "dropped") && !row.ownerThreadId)
              notes.push(`PR #${row.pr} has no owner recorded - pass \`owner\` to notify one`);
          }
          // A PR merged into a feature branch: its owner, the thread working on that
          // branch (a PM) and its waiters hear it. Only the release manager merges, so nobody
          // else would tell the PM its child landed.
          const project = Option.getOrElse(
            yield* projects.getById(me.projectId).pipe(Effect.orElseSucceed(() => Option.none())),
            () => ({ id: me.projectId }),
          );
          const merges = new Map<string, Array<T4Store.T4ReleaseRow>>();
          for (const row of changed) {
            if (row.state !== "merged") continue;
            const owner =
              row.ownerThreadId === null ? undefined : ownerWorld.byId.get(row.ownerThreadId);
            const base = T4Releases.baseBranchOf(
              owner === undefined ? [] : T4Releases.linksIn(project, threadPullRequestsOf(owner)),
              row.pr,
            );
            if (base === undefined || !T4Releases.isFeatureBranch(base, me.branch)) continue;
            merges.set(base, [...(merges.get(base) ?? []), row]);
          }
          if (merges.size > 0) {
            const parents = yield* store
              .spawnParents()
              .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
            const given = yield* store
              .threadRoles()
              .pipe(Effect.orElseSucceed(() => new Map<string, T4Store.T4SetRole>()));
            const branchWorld = yield* ledger
              .world({ location: "active", projectId: me.projectId })
              .pipe(Effect.mapError(ledgerUnavailable));
            const mergeById = new Map<string, Shell>([...ownerWorld.byId, ...branchWorld.byId]);
            const waitersByRow = new Map<string, ReadonlyArray<T4Store.T4ReleaseWaiter>>();
            const extraMergeIds = new Set<ThreadId>();
            for (const rows of merges.values()) {
              for (const row of rows) {
                const waiters = yield* store
                  .releaseWaiters({ projectId: row.projectId, pr: row.pr })
                  .pipe(Effect.orElseSucceed(() => []));
                waitersByRow.set(`${row.projectId}:${row.pr}`, waiters);
                for (const waiter of waiters) {
                  if (!mergeById.has(waiter.threadId)) {
                    extraMergeIds.add(ThreadId.make(waiter.threadId));
                  }
                }
                let parentId =
                  row.ownerThreadId === null ? undefined : parents.get(row.ownerThreadId);
                for (let hops = 0; parentId !== undefined && hops < 6; hops++) {
                  if (!mergeById.has(parentId)) extraMergeIds.add(ThreadId.make(parentId));
                  parentId = parents.get(parentId);
                }
              }
            }
            if (extraMergeIds.size > 0) {
              const extraWorld = yield* ledger
                .world({ location: "active", threadIds: [...extraMergeIds] })
                .pipe(Effect.mapError(ledgerUnavailable));
              for (const [id, shell] of extraWorld.byId) mergeById.set(id, shell);
            }
            const live = (id: string | null | undefined) => {
              const thread = id == null ? undefined : mergeById.get(id);
              return thread === undefined || isRetired(thread) ? undefined : thread;
            };
            // No thread on the branch: the nearest PM above the owner in who launched whom.
            const pmAbove = (threadId: string) => {
              let id = parents.get(threadId);
              for (let hops = 0; id !== undefined && hops < 6; hops++) {
                const thread = live(id);
                if (
                  thread !== undefined &&
                  T4Facts.roleOf(thread, ledger.isReleaseManager(branchWorld, thread), given) ===
                    "pm"
                ) {
                  return thread;
                }
                id = parents.get(id);
              }
              return undefined;
            };
            const send = (target: Shell, text: string, label: string) =>
              delivery
                .deliver({ target, text, senderThreadId: me.id, patient: true, notice: true })
                .pipe(
                  Effect.result,
                  Effect.map((sent) => {
                    if (Result.isSuccess(sent)) notified.push(label);
                    else notes.push(`couldn't reach "${target.title}": ${sent.failure.message}`);
                    return Result.isSuccess(sent);
                  }),
                );
            for (const [base, rows] of merges) {
              const told = new Set<string>([me.id]);
              const noteOf = T4Releases.joinReleaseNotes;
              const byOwner = new Map<string, Array<T4Store.T4ReleaseRow>>();
              for (const row of rows) {
                if (row.ownerThreadId === null) {
                  notes.push(
                    `PR #${row.pr} has no owner recorded - pass \`owner\` so it hears it merged`,
                  );
                  continue;
                }
                byOwner.set(row.ownerThreadId, [...(byOwner.get(row.ownerThreadId) ?? []), row]);
              }
              for (const [ownerId, ownerRows] of byOwner) {
                const target = live(ownerId);
                const prs = ownerRows.map((row) => `#${row.pr}`).join(", ");
                if (target === undefined) {
                  notes.push(
                    `"${ownerRows[0]!.ownerTitle ?? ownerId}" is archived or gone - no merged notice for ${prs}`,
                  );
                  continue;
                }
                told.add(target.id);
                const askedBy = DateTime.formatIso(yield* DateTime.now);
                const heard = yield* send(
                  target,
                  handoffHeader(me, ["answers your handoff", "no reply needed"]) +
                    T4Releases.featureMergeNotice("owner", ownerRows, base, noteOf(ownerRows)),
                  `merged: "${target.title}" (${prs})`,
                );
                if (!heard) continue;
                yield* store
                  .settleHandoffs({
                    fromThreadId: target.id,
                    toThreadId: me.id,
                    exceptReleases: { projectId: me.projectId, prs: ownerRows.map((r) => r.pr) },
                    askedBy,
                  })
                  .pipe(Effect.mapError(ledgerUnavailable));
              }
              let onBranch: ReadonlyArray<Shell> = T4Releases.branchThreads(
                branchWorld.threads,
                me.projectId,
                base,
              ).filter(
                (thread) =>
                  !told.has(thread.id) &&
                  !isRetired(thread) &&
                  !ledger.isReleaseManager(branchWorld, thread),
              );
              // No PM owns a shared branch (`staging`): the one above the owner has no part in it.
              if (onBranch.length === 0 && !isLongLivedBranchName(base)) {
                const above = new Map<string, Shell>();
                for (const ownerId of byOwner.keys()) {
                  const pm = pmAbove(ownerId);
                  if (pm !== undefined && !told.has(pm.id)) above.set(pm.id, pm);
                }
                onBranch = [...above.values()];
                if (onBranch.length === 0) {
                  notes.push(`no open thread works on \`${base}\` - tell its PM yourself`);
                }
              }
              for (const target of onBranch) {
                told.add(target.id);
                yield* send(
                  target,
                  handoffHeader(me, ["no reply needed"]) +
                    T4Releases.featureMergeNotice("branch", rows, base, noteOf(rows)),
                  `merged into ${base}: "${target.title}" (${rows.map((row) => `#${row.pr}`).join(", ")})`,
                );
              }
              for (const row of rows) {
                const waiters = waitersByRow.get(`${row.projectId}:${row.pr}`) ?? [];
                for (const waiter of waiters) {
                  const target = live(waiter.threadId);
                  if (target === undefined || told.has(target.id)) continue;
                  told.add(target.id);
                  yield* send(
                    target,
                    T4Releases.featureMergeNotice("waiter", [row], base, null),
                    `merged (waiting): "${target.title}" (#${row.pr})`,
                  );
                }
              }
            }
          }
        }
        // A write answers with the rows it wrote and a count, not the queue again: the echoed queue
        // was 94% of the tool's output, 10.3 MB a week (AI-125).
        const open = (yield* store
          .releaseQueue({ projectId: me.projectId })
          .pipe(Effect.mapError(ledgerUnavailable))).filter((row) => row.state !== "shipped");
        const counts = T4Store.RELEASE_STATES.flatMap((state) => {
          const n = open.filter((row) => row.state === state).length;
          return n === 0 ? [] : [`${n} ${state}`];
        });
        notes.push(
          open.length === 0
            ? "your queue is now empty"
            : `your queue: ${open.length} open (${counts.join(", ")})`,
        );
        return {
          entries: written.map((row) => T4Releases.compactEntry(row, ownerWorld, now, undefined)),
          notified,
          notes,
        };
      }

      // Reads: a release manager sees its whole queue; anyone else its own PRs and the ones it
      // waits on, unless `all`. Rows are compact unless `detail` (AI-93: reads were 84 KB).
      const shippedSince =
        input.all === true
          ? DateTime.formatIso(DateTime.makeUnsafe(now - 7 * 86_400_000))
          : undefined;
      const projectRows = yield* store
        .releaseQueue({ projectId: me.projectId, shippedSince })
        .pipe(Effect.mapError(ledgerUnavailable));
      const waited = yield* store
        .releaseWaiters({ threadId: me.id })
        .pipe(Effect.mapError(ledgerUnavailable));
      const waitedElsewhere = waited.filter((waiter) => waiter.projectId !== me.projectId);
      const otherRows =
        waitedElsewhere.length === 0
          ? []
          : (yield* store
              .releaseQueue({
                shippedSince:
                  shippedSince ?? DateTime.formatIso(DateTime.makeUnsafe(now - 86_400_000)),
              })
              .pipe(Effect.mapError(ledgerUnavailable))).filter((row) =>
              waitedElsewhere.some(
                (waiter) => waiter.projectId === row.projectId && waiter.pr === row.pr,
              ),
            );
      // Its own PRs in the queues of other projects (AI-924).
      const ownElsewhere = meIsRm
        ? []
        : (yield* store
            .releaseQueue({ ownerThreadId: me.id, shippedSince })
            .pipe(Effect.mapError(ledgerUnavailable))).filter(
            (row) =>
              row.projectId !== me.projectId &&
              !otherRows.some((other) => other.projectId === row.projectId && other.pr === row.pr),
          );
      const isWaited = (row: T4Store.T4ReleaseRow) =>
        waited.some((waiter) => waiter.projectId === row.projectId && waiter.pr === row.pr);
      const scoped =
        meIsRm || input.all === true
          ? projectRows
          : projectRows.filter((row) => row.ownerThreadId === me.id || isWaited(row));
      const rows = [...scoped, ...ownElsewhere, ...otherRows];
      const titles = new Map(
        rows.length === scoped.length
          ? []
          : (yield* projects.listShells().pipe(Effect.orElseSucceed(() => []))).map((shell) => [
              shell.id as string,
              shell.title,
            ]),
      );
      const elsewhere = (row: T4Store.T4ReleaseRow) =>
        row.projectId === me.projectId
          ? {}
          : { project: titles.get(row.projectId) ?? row.projectId };
      const hidden = projectRows.length - scoped.length;
      if (hidden > 0) {
        notes.push(
          `${hidden} other PR${hidden === 1 ? "" : "s"} in this project's queue not shown - pass \`all\` to see the whole queue`,
        );
      }
      const ownerIds = [
        ...new Set(
          rows.flatMap((row) =>
            row.ownerThreadId == null ? [] : [ThreadId.make(row.ownerThreadId)],
          ),
        ),
      ];
      const readWorld = yield* ledger
        .world({ includeArchived: true, threadIds: ownerIds })
        .pipe(Effect.mapError(ledgerUnavailable));
      const lastReadAt = lastReads.get(me.id);
      lastReads.set(me.id, DateTime.formatIso(DateTime.makeUnsafe(now)));
      if (input.detail === true) {
        return {
          entries: rows.map((row) => ({
            ...elsewhere(row),
            ...releaseEntryOf(row, readWorld, now),
          })),
          notified,
          notes,
        };
      }
      const entries = rows.map((row) => ({
        ...elsewhere(row),
        ...T4Releases.compactEntry(row, readWorld, now, lastReadAt),
      }));
      if (
        lastReadAt !== undefined &&
        entries.length > 0 &&
        entries.every((entry) => !entry.changed)
      ) {
        notes.push(`nothing changed since your last read ${ago(Date.parse(lastReadAt), now)} ago`);
      }
      return { entries, notified, notes };
    }),
  ),
});
