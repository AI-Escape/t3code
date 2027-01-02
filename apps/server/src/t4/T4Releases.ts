/**
 * t4 fork: what release managers, owners and waiters are told about the release queue, so none
 * of them polls it: a release manager's handoffs and wakes carry its queue and debts.
 */
import {
  ProjectId,
  ThreadId,
  type OrchestrationV2ThreadShell,
  type Project as ProjectRow,
  type ThreadPullRequestLink,
} from "@t3tools/contracts";
import { isLongLivedBranchName } from "@t3tools/shared/git";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Project from "../project/ProjectService.ts";
import {
  ownPullRequestRepositories,
  pullRequestSyncKey,
} from "../pullRequest/pullRequestSyncKey.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import { userMessageText } from "./T4ThreadContext.ts";
import { stateSinceOf } from "./rmBrief.ts";
import { isScriptMessage } from "./t4Notes.ts";
import { ago, hasBlockingRuntimeRequest, isRetired, isSnoozed, shortId } from "./T4Threads.ts";
import { waitAtMost } from "./waitAtMost.ts";

type Row = T4Store.T4ReleaseRow;

/**
 * Every unique positive PR number a handoff names: pull-request URLs first, then `#123` or `PR 123`
 * references in order (AI-558). Preserves `prOfHandoff(body) === prsOfHandoff(body)[0]`.
 */
export const prsOfHandoff = (body: string): ReadonlyArray<number> => {
  const seen = new Set<number>();
  const add = (raw: string | undefined) => {
    const pr = raw === undefined ? Number.NaN : Number(raw);
    if (Number.isInteger(pr) && pr > 0) seen.add(pr);
  };
  for (const match of body.matchAll(/\/pull\/(\d{1,6})\b/g)) {
    add(match[1]);
  }
  for (const match of body.matchAll(/(?:^|[^\w&])#(\d{1,6})\b|\bPR\s+#?(\d{1,6})\b/gi)) {
    add(match[1] ?? match[2]);
  }
  return [...seen];
};

/** The PR an owner's handoff names: a pull-request URL, else the first `#123` or `PR 123`. */
export const prOfHandoff = (body: string): number | undefined => prsOfHandoff(body)[0];

/**
 * Pick the PR a release handoff targets for this owner: prefers any PR mentioned in `body` (then
 * `fallbackSummary`) that belongs to this owner over unrelated PRs mentioned earlier in prose.
 */
export const releasePrForOwner = (
  body: string,
  ownedPrs: ReadonlySet<number>,
  fallbackSummary?: string,
): number | undefined => {
  const bodyPrs = prsOfHandoff(body);
  const ownedInBody = bodyPrs.find((pr) => ownedPrs.has(pr));
  if (ownedInBody !== undefined) return ownedInBody;
  const fallbackPrs = fallbackSummary ? prsOfHandoff(fallbackSummary) : [];
  const ownedInFallback = fallbackPrs.find((pr) => ownedPrs.has(pr));
  if (ownedInFallback !== undefined) return ownedInFallback;
  return bodyPrs[0] ?? fallbackPrs[0];
};

/** Where a PR is. `owner/repo#12` in a message names no host. */
export interface PrRepository {
  readonly host?: string | undefined;
  readonly repository: string;
}

// Bounded: a handoff can carry pasted text with very long words.
const PR_LINK =
  /(?<![\w.-])([\w-]{1,63}(?:\.[\w-]{1,63}){1,8}(?::\d{1,5})?)\/([^\s?#]{1,200}?)\/pull\/(\d{1,6})\b/gi;
const REPO_AND_NUMBER = /(?<![\w./-])()((?:[\w.-]{1,100}\/)?[\w.-]{1,100})#(\d{1,6})\b/g;

const isIn = (link: ThreadPullRequestLink, { host, repository }: PrRepository) => {
  const own = link.repository.toLowerCase();
  return (
    (host === undefined || link.host.toLowerCase() === host) &&
    (own === repository || (!repository.includes("/") && own.endsWith(`/${repository}`)))
  );
};

export const isOpenLink = (link: ThreadPullRequestLink) =>
  link.snapshot?.state !== "merged" && link.snapshot?.state !== "closed";

/** The PR a release handoff names (AI-924): a number alone names a PR in every repository. */
export type HandedOffPr =
  | {
      readonly pr: number;
      readonly link?: ThreadPullRequestLink | undefined;
      readonly repository?: PrRepository | undefined;
    }
  | { readonly pr: number; readonly sameNumber: ReadonlyArray<ThreadPullRequestLink> };

/**
 * Prefers the owner's open PRs, then whatever the message names first: a merged PR of the owner
 * that the message only mentions is not what it hands over (AI-945).
 * Of PRs in several repositories, the one that comes first in the message decides the repository.
 */
export const handedOffPr = (
  body: string,
  links: ReadonlyArray<ThreadPullRequestLink>,
): HandedOffPr | undefined => {
  // The repository the message gives for a number, by a link or as `owner/repo#12`. A name without
  // an owner (`repo#12`, or `PR#12`) counts only when it is the repository of a linked PR.
  const repositories = new Map<number, PrRepository>();
  for (const [, host, path, digits] of [
    ...body.matchAll(PR_LINK),
    ...body.matchAll(REPO_AND_NUMBER),
  ].toSorted((left, right) => left.index - right.index)) {
    const number = Number(digits);
    const named = { host: host?.toLowerCase() || undefined, repository: path!.toLowerCase() };
    if (number === 0 || repositories.has(number)) continue;
    const linked = links.find((link) => link.number === number && isIn(link, named));
    if (linked !== undefined) repositories.set(number, linked);
    else if (named.repository.includes("/")) repositories.set(number, named);
  }
  const plain = prsOfHandoff(body);
  const numbers = [...new Set([...plain, ...repositories.keys()])];
  const positionOf = (pr: number) => body.search(new RegExp(`(?:#|\\bPR\\s+|/pull/)${pr}\\b`, "i"));
  for (const [pool, candidates] of [
    [links.filter(isOpenLink), numbers],
    [links, numbers.slice(0, 1)],
  ] as const) {
    const named = candidates.flatMap((pr) => {
      const repository = repositories.get(pr);
      const found = pool.filter(
        (link) => link.number === pr && (repository === undefined || isIn(link, repository)),
      );
      return found.length === 0 ? [] : [{ pr, found }];
    });
    const first = named.toSorted((left, right) => positionOf(left.pr) - positionOf(right.pr))[0];
    if (first === undefined) continue;
    if (first.found.length > 1) return { pr: first.pr, sameNumber: first.found };
    const repository = first.found[0]!;
    for (const { pr, found } of named) {
      const link = found.find((candidate) => isIn(candidate, repository));
      if (link !== undefined) return { pr, link, repository: link };
    }
  }
  const pr = numbers[0];
  return pr === undefined ? undefined : { pr, repository: repositories.get(pr) };
};

type ProjectWithRepository = Pick<ProjectRow, "id"> &
  Partial<Pick<ProjectRow, "repositoryIdentity" | "trackedFolders">>;

/** False when the folder's repository could not be read, or holds more repositories than one. */
const knowsItsRepositories = (project: ProjectWithRepository) =>
  project.repositoryIdentity?.provider !== undefined && !project.trackedFolders?.length;

/** Whether a PR of this repository is the project's own. A fork's project has two repositories. */
export const holdsRepository = (project: ProjectWithRepository, pr: PrRepository): boolean => {
  const identity = project.repositoryIdentity;
  const wanted = pullRequestSyncKey(
    { projectId: project.id, host: pr.host, repository: pr.repository, number: 1 },
    identity,
  );
  return (
    wanted !== null &&
    ownPullRequestRepositories(identity).some(
      ({ key }) => key.host === wanted.host && key.repository === wanted.repository,
    )
  );
};

/** The thread's linked PRs that a project's release manager handles. */
export const linksIn = (
  project: ProjectWithRepository,
  links: ReadonlyArray<ThreadPullRequestLink>,
): ReadonlyArray<ThreadPullRequestLink> =>
  knowsItsRepositories(project) ? links.filter((link) => holdsRepository(project, link)) : links;

const PROJECTS_PER_PAGE = 50;

/** The projects whose release manager can handle a PR of this repository: `own` when it can. */
export const projectsHolding = Effect.fn("t4.projectsHolding")(function* (
  own: ProjectRow,
  pr: PrRepository,
) {
  if (holdsRepository(own, pr)) return [own];
  const projects = yield* Project.ProjectService;
  const found: Array<ProjectRow> = [];
  let self = own;
  let cursor: number | null = 0;
  while (cursor !== null) {
    const page: {
      readonly projects: ReadonlyArray<ProjectRow>;
      readonly nextCursor: number | null;
    } = yield* projects.listPage({ cursor, limit: PROJECTS_PER_PAGE });
    for (const project of page.projects) {
      if (project.id === own.id) self = project;
      if (holdsRepository(project, pr)) found.push(project);
    }
    cursor = page.nextCursor;
  }
  if (found.some((project) => project.id === own.id)) return [own];
  return found.length === 0 && !knowsItsRepositories(self) ? [own] : found;
});

export const dependencyFields = (row: Row) => {
  const d = row.dependency;
  return {
    ...(row.userPause ? { userPause: true } : {}),
    ...(d
      ? {
          blockedBy: d.blockedBy,
          nextAction: d.nextAction,
          managerThreadId: d.managerThreadId,
          outcome: d.outcome,
        }
      : {}),
  };
};

/** A queue row as release_queue returns it by default: ~200 bytes. */
export const compactEntry = (
  row: Row,
  world: T4Ledger.T4World,
  nowMs: number,
  lastReadAt: string | undefined,
) => {
  const owner = row.ownerThreadId === null ? undefined : world.byId.get(row.ownerThreadId);
  return {
    ...dependencyFields(row),
    pr: row.pr,
    state: row.state,
    since: ago(Date.parse(stateSinceOf(row)), nowMs),
    title: row.title === null ? null : row.title.slice(0, 80),
    issue: row.issue,
    owner:
      row.ownerThreadId === null
        ? null
        : `${(owner?.title ?? row.ownerTitle ?? row.ownerThreadId).slice(0, 60)} (${shortId(row.ownerThreadId)}${owner === undefined ? ", deleted" : ""})`,
    note: row.note,
    commit: row.commitSha === null ? null : row.commitSha.slice(0, 10),
    changed: lastReadAt === undefined || row.updatedAt > lastReadAt,
  };
};

/** Joins distinct trimmed PR notes in first-seen order so combined releases never repeat them. */
export const joinReleaseNotes = (rows: ReadonlyArray<Pick<Row, "note">>): string | null => {
  const seen = new Set<string>();
  const unique: Array<string> = [];
  for (const row of rows) {
    const trimmed = row.note?.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    unique.push(trimmed);
  }
  return unique.length === 0 ? null : unique.join(" ");
};

/** One release notice per owner and state (release_queue). */
export const releaseNotice = (
  state: "staging" | "shipped" | "failed" | "dropped",
  prs: ReadonlyArray<number>,
  note: string | null,
) => {
  const list = prs.map((pr) => `#${pr}`).join(", ");
  const plural = prs.length === 1 ? "PR" : "PRs";
  switch (state) {
    case "staging":
      // 45 settles were refused on `staging:` in a week (AI-93): the owner still owes verification.
      return `staging: ${plural} ${list} ${prs.length === 1 ? "is" : "are"} on staging. Verify there. Don't settle yet: \`shipped:\` comes when ${prs.length === 1 ? "it is" : "they are"} live.${note ? ` ${note}` : ""}`;
    case "shipped":
      return `shipped: ${plural} ${list} live in production. Verify, close your Linear.${note ? ` ${note}` : ""}`;
    case "failed":
      return `release failed on your ${plural} ${list}: ${note ?? "see the release manager's thread"}`;
    case "dropped":
      return `dropped: ${plural} ${list} left the release queue and will not ship from it${note ? `: ${note.trim().replace(/[.\s]+$/, "")}.` : "."} Nothing more to do for ${prs.length === 1 ? "it" : "them"} there.`;
  }
};

/** What a thread waiting on someone else's PR hears (AI-93). */
const waiterNotice = (
  state: "staging" | "shipped" | "failed" | "dropped",
  row: Pick<Row, "pr" | "title" | "note">,
  projectTitle: string,
) => {
  const what = `PR #${row.pr}${row.title ? ` ("${row.title.slice(0, 80)}")` : ""} in ${projectTitle}`;
  switch (state) {
    case "staging":
      return `release: ${what}, which you are waiting on, is on staging. You hear again when it is live.`;
    case "shipped":
      return `release: ${what}, which you were waiting on, is live in production. You are no longer waiting on it.`;
    case "failed":
      return `release: ${what}, which you are waiting on, failed to release${row.note ? ` (${row.note})` : ""}. Its owner is fixing it; you hear again when it ships.`;
    case "dropped":
      return `release: ${what}, which you were waiting on, left the release queue and will not ship from it${row.note ? ` (${row.note})` : ""}. You are no longer waiting on it.`;
  }
};

/** Ends the shipped notice of a PR that went live inside another one. Its waiters read it too. */
export const wentOutWith = (pr: number) => `It went out with PR #${pr}.`;
const WENT_OUT_WITH = /It went out with PR #\d+\./;

/** How long one recipient can hold up the others: a send can recreate a worktree first (AI-863). */
const RECIPIENT_WAIT = "20 seconds";

/** Notices whose send outlasted that wait. It goes on, so the next pass must not add another. */
const sending = new Set<string>();

/** Manual reports and the deploy watch commit the same pending deliveries with the state change. */
export const deliverReleases = Effect.fn("t4.deliverReleases")(function* (manual?: {
  batch: string;
  header: string;
  wakes: (id: string) => Effect.Effect<string>;
}) {
  const store = yield* T4Store.T4Store;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* Project.ProjectService;
  const delivery = yield* T4Delivery.T4Delivery;
  const now = yield* Clock.currentTimeMillis;
  const pending = yield* store.pendingReleaseNotices(manual?.batch);
  const notified: string[] = [];
  const notes: string[] = [];
  if (!pending.length) return { notified, notes };
  const managers = yield* store.releaseManagers();
  const projectTitle = (id: string) =>
    projects.getById(ProjectId.make(id)).pipe(
      Effect.map((project) => Option.getOrUndefined(project)?.title ?? id),
      Effect.orElseSucceed(() => id),
    );
  const groups = Map.groupBy(pending, (r) =>
    JSON.stringify([r.batch, r.projectId, r.threadId, r.state, r.owner ? "owner" : r.pr]),
  );
  for (const rows of groups.values()) {
    const first = rows[0]!;
    const target = yield* threads
      .getThreadShell(ThreadId.make(first.threadId))
      .pipe(Effect.orElseSucceed(() => undefined));
    if (target === undefined) continue;
    if (target === null || target.deletedAt !== null || isRetired(target)) {
      yield* store.finishReleaseNotices(rows);
      notes.push(`Closed recipient for #${first.pr}, notice retired`);
      continue;
    }
    if (hasBlockingRuntimeRequest(target) || isSnoozed(target, now)) continue;
    const prs = rows.map((r) => r.pr);
    const manager = managers.get(first.projectId) ?? first.sender ?? undefined;
    let text: string;
    if (first.owner) {
      const body = first.body ?? releaseNotice(first.state, prs, joinReleaseNotes(rows));
      text =
        (manual?.header ?? "(From t4's release watch, not the user) ") +
        body +
        (manual
          ? yield* manual.wakes(target.id)
          : target.projectId === first.projectId
            ? ""
            : ` Project: ${yield* projectTitle(first.projectId)}.`);
    } else {
      const carrier = WENT_OUT_WITH.exec(first.body ?? "")?.[0];
      text =
        waiterNotice(first.state, first, yield* projectTitle(first.projectId)) +
        (carrier ? ` ${carrier}` : "");
    }
    const stillCurrent = store.pendingReleaseNotices(first.batch).pipe(
      Effect.map((current) =>
        rows.every((r) =>
          current.some(
            (c) =>
              c.projectId === r.projectId &&
              c.pr === r.pr &&
              c.threadId === r.threadId &&
              c.owner === r.owner,
          ),
        ),
      ),
      Effect.orElseSucceed(() => false),
    );
    const deliveryKey = `release:${first.batch}:${first.state}:${first.owner}:${prs.join(",")}`;
    const sendKey = `${target.id}:${deliveryKey}`;
    if (sending.has(sendKey)) continue;
    const send = delivery
      .deliver({
        target,
        text,
        patient: true,
        notice: true,
        force: true,
        stillCurrent,
        deliveryKey,
        ...(manual && first.sender
          ? { senderThreadId: ThreadId.make(first.sender) }
          : { createdBy: "system", creationSource: "server" }),
      })
      .pipe(
        Effect.result,
        Effect.tap((sent) =>
          Result.isSuccess(sent)
            ? store.finishReleaseNotices(rows, manager).pipe(
                // Nobody reads this failure once the send goes on in the background.
                Effect.tapError((cause) =>
                  Effect.logWarning("t4: a sent release notice could not be closed", {
                    threadId: target.id,
                    cause,
                  }),
                ),
              )
            : Effect.void,
        ),
      );
    const sent = yield* waitAtMost(
      Effect.acquireUseRelease(
        Effect.sync(() => sending.add(sendKey)),
        () => send,
        () => Effect.sync(() => sending.delete(sendKey)),
      ),
      RECIPIENT_WAIT,
    );
    if (Option.isNone(sent)) {
      notes.push(`"${target.title}" has not heard about #${first.pr} yet; t4 keeps trying`);
      continue;
    }
    if (Result.isFailure(sent.value)) {
      notes.push(`Will retry #${first.pr} for "${target.title}"`);
      continue;
    }
    notified.push(
      `${first.state}${first.owner ? "" : " (waiting)"}: "${target.title}" (${prs.map((pr) => "#" + pr).join(", ")})`,
    );
  }
  return { notified, notes };
});

// AI-177: owners no longer hear "still queued / still on staging" (the stale sweep went); the
// release watch (T4ReleaseWatch.ts) tells them when their PR is live.

/*
 * A PR merged into a feature branch. Only the release manager merges, so every child PR of a PM's
 * feature branch goes through it, and its `merged` reached only the PR's owner: a usa-rs PM never
 * heard two children land and sat 12 h waiting on them.
 */

/** The branch a PR targets, from its owner's linked PR (T3 keeps the snapshot current). */
export const baseBranchOf = (
  links: ReadonlyArray<ThreadPullRequestLink>,
  pr: number,
): string | undefined =>
  links.find((link) => link.number === pr && link.snapshot !== null)?.snapshot?.baseBranch;

/**
 * A base that is not the release branch: the release manager's checkout sits on that one. Also true
 * of a shared branch such as `staging` when the release manager has no branch recorded.
 */
export const isFeatureBranch = (base: string, releaseBranch: string | null): boolean =>
  base !== releaseBranch && base !== "main" && base !== "master";

/**
 * The open threads working on `branch` in its project, in a worktree of their own. A helper agent
 * shares its parent's checkout, and the parent hears it.
 */
export const branchThreads = <
  T extends Pick<
    OrchestrationV2ThreadShell,
    "id" | "projectId" | "branch" | "worktreePath" | "archivedAt" | "deletedAt" | "lineage"
  >,
>(
  threads: ReadonlyArray<T>,
  projectId: string,
  branch: string,
): ReadonlyArray<T> =>
  threads.filter(
    (thread) =>
      thread.projectId === projectId &&
      thread.branch === branch &&
      thread.worktreePath !== null &&
      thread.lineage.relationshipToParent !== "subagent" &&
      thread.archivedAt === null &&
      thread.deletedAt === null,
  );

type MergedRow = Pick<Row, "pr" | "title" | "commitSha">;

const mergedList = (rows: ReadonlyArray<MergedRow>) =>
  rows
    .map(
      (row) =>
        `PR #${row.pr}${row.title ? ` ("${row.title.slice(0, 80)}")` : ""}${row.commitSha ? ` at ${row.commitSha.slice(0, 10)}` : ""}`,
    )
    .join("; ");

/** What the owner, the branch's own thread and a waiter each hear of a feature-branch merge. */
export const featureMergeNotice = (
  to: "owner" | "branch" | "waiter",
  rows: ReadonlyArray<MergedRow>,
  base: string,
  note: string | null,
): string => {
  const list = mergedList(rows);
  const tail = note ? ` ${note}` : "";
  switch (to) {
    case "owner":
      return `merged: ${list} into \`${base}\`${isLongLivedBranchName(base) ? "" : " - no release ride"}. Stay; your issue closes when that branch ships.${tail}`;
    case "branch":
      return `merged into your branch \`${base}\`: ${list}. Bring it into your checkout. Its owner stays until your branch ships.${tail}`;
    case "waiter":
      return `release: ${list}, which you are waiting on, merged into \`${base}\`. It reaches production when that branch ships.`;
  }
};

const MAX_APPROVAL_ANCESTOR_HOPS = 5;

/**
 * The user's latest word in a thread - the last question they answered and the last message they
 * typed - for a handoff to the release manager. When a child thread has no direct user messages or
 * card answers of its own, walks up spawn/lineage parents (across projects, skipping release
 * managers) and attaches the ancestor's words so the scope of any approval is visible (AI-232).
 */
export const latestUserWordFor = Effect.fn("t4.latestUserWordFor")(function* (
  me: OrchestrationV2ThreadShell,
  world: T4Ledger.T4World,
  now: number,
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const store = yield* T4Store.T4Store;
  const ledger = yield* T4Ledger.T4Ledger;

  const readLines = (thread: OrchestrationV2ThreadShell) =>
    threads
      .getProjectThreadRecords(
        { projectId: thread.projectId, threadId: thread.id },
        ["messages", "runtimeRequests", "turnItems"],
        { messageRoles: ["user"], turnItemTypes: ["user_input_request"] },
      )
      .pipe(
        Effect.map((records) => {
          const lines: Array<string> = [];
          const resolvedInputs = records.runtimeRequests.filter(
            (request) =>
              request.kind === "user_input" &&
              request.status === "resolved" &&
              request.resolvedAt !== null,
          );
          const resolvedIds = new Set(resolvedInputs.map((request) => request.id as string));
          const answered = resolvedInputs.toSorted(
            (left, right) =>
              DateTime.toEpochMillis(right.resolvedAt!) - DateTime.toEpochMillis(left.resolvedAt!),
          )[0];
          if (answered !== undefined && answered.resolvedAt !== null) {
            const item = records.turnItems.find(
              (candidate) =>
                candidate.type === "user_input_request" && candidate.requestId === answered.id,
            );
            const questions = item?.type === "user_input_request" ? item.questions : [];
            for (const [questionId, raw] of Object.entries(answered.answers ?? {})) {
              const question = questions.find((q) => q.id === questionId);
              const answer = Array.isArray(raw) ? raw.map(String).join(", ") : String(raw);
              const asked = (question?.question ?? question?.header ?? questionId)
                .replaceAll(/\s+/g, " ")
                .slice(0, 160);
              lines.push(
                `- answered "${asked}": "${answer.replaceAll(/\s+/g, " ").slice(0, 300)}" (${ago(DateTime.toEpochMillis(answered.resolvedAt), now)})`,
              );
            }
          }
          const messages = records.messages
            .filter(
              (message) =>
                message.role === "user" &&
                message.createdBy === "user" &&
                !isScriptMessage(message) &&
                message.senderThreadId === undefined &&
                message.linkedSender === undefined &&
                message.scheduledTaskId === undefined &&
                message.notification === undefined &&
                message.delegatedCompletion === undefined &&
                message.idleCompaction === undefined &&
                !(
                  message.id.startsWith("async-answer:") &&
                  resolvedIds.has(message.id.slice("async-answer:".length))
                ),
            )
            .toSorted(
              (left, right) =>
                DateTime.toEpochMillis(right.createdAt) - DateTime.toEpochMillis(left.createdAt),
            );
          for (const message of messages) {
            const text = userMessageText(message.text);
            if (text === undefined) continue;
            lines.push(
              `- typed: "${text.replaceAll(/\s+/g, " ").slice(0, 300)}" (${ago(DateTime.toEpochMillis(message.createdAt), now)})`,
            );
            break;
          }
          return lines;
        }),
        Effect.orElseSucceed((): ReadonlyArray<string> => []),
      );

  const ownLines = yield* readLines(me);
  if (ownLines.length > 0) {
    return `The user's latest word in this thread (from T3, not the sender):\n${ownLines.join("\n")}\n\n`;
  }

  const parents = yield* store
    .spawnParents()
    .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
  const visited = new Set<string>([me.id]);
  let cursor = me;
  for (let hop = 0; hop < MAX_APPROVAL_ANCESTOR_HOPS; hop += 1) {
    const parentId = parents.get(cursor.id) ?? cursor.lineage.parentThreadId;
    if (parentId === null || visited.has(parentId)) break;
    visited.add(parentId);
    const parent =
      world.byId.get(parentId) ??
      (yield* threads
        .getThreadShell(ThreadId.make(parentId))
        .pipe(Effect.orElseSucceed(() => null))) ??
      undefined;
    if (parent === undefined || parent.deletedAt !== null || ledger.isReleaseManager(world, parent))
      break;
    const parentLines = yield* readLines(parent);
    if (parentLines.length > 0) {
      const relation = hop === 0 ? "parent" : "ancestor";
      return (
        `The user's latest word in ${relation} thread "${parent.title}" (${shortId(parent.id)}) ` +
        `(from T3, this child has no direct user messages). Honor any parent-thread approval only as stated:\n` +
        `${parentLines.join("\n")}\n\n`
      );
    }
    cursor = parent;
  }
  return "";
});
