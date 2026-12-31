/**
 * t4 fork: launch coordination, issue ownership, live-thread guards, and branch selection.
 * Serializes overlapping starts per issue/project branch so concurrent callers see the winner.
 */
import { type OrchestrationV2ThreadShell, type ProjectId, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";
import * as Semaphore from "effect/Semaphore";

import * as ProcessRunner from "../processRunner.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import {
  isRetired,
  isRunning,
  lastActivityMs,
  shortId,
  stateOf,
  type T4ThreadState,
  whereOf,
} from "./T4Threads.ts";

type Shell = OrchestrationV2ThreadShell;

interface T4IssueOwner {
  readonly threadId: ThreadId;
  readonly title: string;
  readonly state: T4ThreadState;
}

const LIVE_WINDOW_MS = 3 * 3600_000;

const normalizeIssues = (issues: ReadonlyArray<string>): ReadonlyArray<string> => [
  ...new Set(
    issues.map((identifier) => identifier.trim().toUpperCase()).filter((id) => id.length > 0),
  ),
];

interface KeyLock {
  readonly semaphore: Semaphore.Semaphore;
  waiters: number;
}

const withKeyLock = <A, E, R>(
  locks: Map<string, KeyLock>,
  key: string,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      let entry = locks.get(key);
      if (entry === undefined) {
        entry = { semaphore: Semaphore.makeUnsafe(1), waiters: 0 };
        locks.set(key, entry);
      }
      entry.waiters += 1;
      return entry;
    }),
    (entry) => entry.semaphore.withPermit(effect),
    (entry) =>
      Effect.sync(() => {
        entry.waiters -= 1;
        if (entry.waiters === 0 && locks.get(key) === entry) {
          locks.delete(key);
        }
      }),
  );

export class T4Spawn extends Context.Service<
  T4Spawn,
  {
    readonly withLaunchLock: <A, E, R>(
      input: {
        readonly projectId?: ProjectId | undefined;
        readonly issues?: ReadonlyArray<string> | undefined;
        readonly branch?: string | undefined;
      },
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
  }
>()("t3/t4/T4Spawn") {}

const make = () => {
  const locks = new Map<string, KeyLock>();
  const withLaunchLock: T4Spawn["Service"]["withLaunchLock"] = (input, effect) => {
    const keys: Array<string> = [];
    for (const issue of normalizeIssues(input.issues ?? [])) {
      keys.push(`issue:${issue}`);
    }
    if (input.projectId !== undefined && input.branch !== undefined) {
      keys.push(`branch:${input.projectId}`);
    }
    const sorted = [...new Set(keys)].toSorted();
    return sorted.reduceRight((acc, key) => withKeyLock(locks, key, acc), effect);
  };
  return T4Spawn.of({ withLaunchLock });
};

export const layer = Layer.sync(T4Spawn, make);

const COMMON_WORDS = new Set(
  "with from into that this when then than them they have make adds update thread work about after before more less only each does dont should still also fork".split(
    " ",
  ),
);
/** A title's distinctive words: issue ids and common words left out. */
const titleKeywords = (title: string): ReadonlySet<string> =>
  new Set(
    (
      title
        .toLowerCase()
        .replace(/\b[a-z]+-\d+\b/g, " ")
        .match(/[a-z][a-z0-9]{3,}/g) ?? []
    ).filter((word) => !COMMON_WORDS.has(word)),
  );

/** The words two titles share, when they share enough to look like the same work. */
export const sharedKeywords = (left: string, right: string): ReadonlyArray<string> => {
  const a = titleKeywords(left);
  const b = titleKeywords(right);
  const shared = [...a].filter((word) => b.has(word));
  return shared.length >= 2 && shared.length * 2 >= Math.min(a.size, b.size) ? shared : [];
};

function spawnFooter(parent: Shell, parentIsReleaseManager: boolean): string {
  const ref = shortId(parent.id);
  return parentIsReleaseManager
    ? `\n\n---\nSpawned by the release manager (${ref}). When your approved PR is green, \`t3_handoff\` with done (no \`to\`) hands it the release and answers this spawn in one step. Blocked and need it to decide something: \`t3_handoff\` to "${ref}" with ask.`
    : `\n\n---\nSpawned by thread "${parent.title}" (${ref}). When the work is finished: \`t3_handoff\` to "${ref}" with done and fyi. Blocked and need it to decide something: \`t3_handoff\` to "${ref}" with ask.`;
}

/** Refusal text when a worktree can't be made in the project's folder. */
export const worktreeRefusal = Effect.fn("t4.worktreeRefusal")(function* (project: {
  readonly title: string;
  readonly workspaceRoot: string;
}) {
  const processes = yield* ProcessRunner.ProcessRunner;
  const isRepo = yield* processes
    .run({
      command: "git",
      args: ["-C", project.workspaceRoot, "rev-parse", "--is-inside-work-tree"],
      timeout: "15 seconds",
    })
    .pipe(
      Effect.map((out) => out.code === 0 && out.stdout.trim() === "true"),
      Effect.orElseSucceed(() => false),
    );
  return isRepo
    ? undefined
    : `project "${project.title}" (${project.workspaceRoot}) is not a git repository, so it can't hold a worktree - nothing was created. Launch in the repo's own project.`;
});

/** Local git branch names in `workspaceRoot`, or empty when Git cannot list them. */
export const localBranchNames = Effect.fn("t4.localBranchNames")(function* (workspaceRoot: string) {
  const processes = yield* ProcessRunner.ProcessRunner;
  return yield* processes
    .run({
      command: "git",
      args: ["-C", workspaceRoot, "for-each-ref", "--format=%(refname:lstrip=2)", "refs/heads"],
      timeout: "15 seconds",
    })
    .pipe(
      Effect.map((out) =>
        out.code === 0
          ? out.stdout
              .split(/\r?\n/)
              .map((line) => line.trim())
              .filter((line) => line.length > 0)
          : [],
      ),
      Effect.orElseSucceed((): ReadonlyArray<string> => []),
    );
});

const branchTaken = (candidate: string, taken: ReadonlySet<string>): boolean => {
  if (taken.has(candidate)) return true;
  for (const existing of taken) {
    // t4 fork (AI-546): check both ref-hierarchy directions (`foo` blocks `foo/bar` and vice versa).
    if (existing.startsWith(`${candidate}/`) || candidate.startsWith(`${existing}/`)) return true;
  }
  return false;
};

/** Keeps `desired` when free; otherwise flattens prefix conflicts and/or suffixes to avoid collisions. */
export const pickAvailableBranch = Effect.fn("t4.pickAvailableBranch")(function* (
  desired: string,
  taken: ReadonlySet<string>,
  firstSuffix?: string,
) {
  if (!branchTaken(desired, taken)) return desired;
  // t4 fork (AI-546): if an existing branch is a path prefix of `desired` (e.g. `foo` blocks
  // `foo/bar`), suffixing still nests under `foo/`; flatten `/` to `-` first so it can succeed.
  let base = desired;
  for (const existing of taken) {
    if (base.startsWith(`${existing}/`)) {
      base = base.replaceAll("/", "-");
      break;
    }
  }
  if (!branchTaken(base, taken)) return base;
  if (firstSuffix !== undefined && firstSuffix.length > 0) {
    const first = `${base}-${firstSuffix}`;
    if (!branchTaken(first, taken)) return first;
  }
  for (let attempt = 0; attempt < 32; attempt += 1) {
    const suffix = (yield* Random.nextIntBetween(0, 0xffff)).toString(16).padStart(4, "0");
    const candidate = `${base}-${suffix}`;
    if (!branchTaken(candidate, taken)) return candidate;
  }
  for (let n = 2; ; n += 1) {
    const candidate = `${base}-${n}`;
    if (!branchTaken(candidate, taken)) return candidate;
  }
});

/** Agent-facing ownership refusal that carries a usable link to the working thread. */
export function formatIssueOwnerRefusal(input: {
  readonly issue: string;
  readonly owner: T4IssueOwner;
  readonly link: string;
}): string {
  const detail = `${shortId(input.owner.threadId)}, ${input.owner.state}`;
  return input.link.startsWith("[")
    ? `${input.issue} is owned by ${input.link} (${detail}) - message that thread, or pass anyway`
    : `${input.issue} is owned by "${input.owner.title}" (${detail}, ${input.link}) - message that thread, or pass anyway`;
}

const hasInitialPrompt = (input: {
  readonly message: string | undefined;
  readonly attachmentsCount?: number | undefined;
}): boolean => Boolean(input.message?.trim()) || (input.attachmentsCount ?? 0) > 0;

const EMPTY_AGENT_LAUNCH_REFUSAL =
  "Pass the task in `message` (or attach files). `t3_thread_launch` starts a working thread, not an idle worktree placeholder.";

/** Refusal details (with live issue owner when applicable), or the message and pending branches. */
export const beforeLaunch = Effect.fn("t4.beforeLaunch")(function* (input: {
  readonly caller: Shell | undefined;
  readonly projectId: ProjectId;
  readonly issues: ReadonlyArray<string>;
  readonly anyway: boolean;
  readonly title: string;
  readonly message: string | undefined;
  readonly attachmentsCount?: number | undefined;
  readonly isReplaying?: boolean | undefined;
}) {
  if (input.caller !== undefined && input.isReplaying !== true && !hasInitialPrompt(input)) {
    return {
      refused: EMPTY_AGENT_LAUNCH_REFUSAL,
      owner: undefined,
    } as const;
  }

  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const now = yield* Clock.currentTimeMillis;
  const issues = normalizeIssues(input.issues);
  const issueLinksByIdentifier = new Map<string, ReadonlyArray<T4Store.T4IssueLink>>();
  const issueHolderIds: Array<ThreadId> = [];
  if (!input.anyway) {
    for (const identifier of issues) {
      const links = yield* store.issueLinksFor("linear", identifier);
      issueLinksByIdentifier.set(identifier, links);
      for (const link of links) {
        issueHolderIds.push(ThreadId.make(link.threadId));
      }
    }
  }
  const world = yield* ledger.world({
    location: "active",
    projectId: input.projectId,
    unsettledOnly: true,
    excludeSubagents: true,
  });
  const holderById = new Map(world.byId);
  const missingHolderIds = [...new Set(issueHolderIds.filter((id) => !holderById.has(id)))];
  if (missingHolderIds.length > 0) {
    const extraHolders = yield* ledger.world({
      location: "active",
      unsettledOnly: true,
      threadIds: missingHolderIds,
    });
    for (const [id, shell] of extraHolders.byId) {
      holderById.set(id, shell);
    }
  }

  if (!input.anyway) {
    for (const identifier of issues) {
      const owner = (issueLinksByIdentifier.get(identifier) ?? [])
        .map((link) => holderById.get(link.threadId))
        .find((thread): thread is Shell => thread !== undefined && !isRetired(thread));
      if (owner !== undefined) {
        return {
          refused: `${identifier} is owned by "${owner.title}" (${shortId(owner.id)}) - message that thread, or pass anyway`,
          issue: identifier,
          owner: {
            threadId: owner.id,
            title: owner.title,
            state: stateOf(owner, now),
          } satisfies T4IssueOwner,
        } as const;
      }
    }
  }

  const live = world.threads.filter(
    (thread) =>
      thread.projectId === input.projectId &&
      !isRetired(thread) &&
      thread.id !== input.caller?.id &&
      !ledger.isReleaseManager(world, thread) &&
      thread.lineage.relationshipToParent !== "subagent" &&
      (isRunning(thread) || now - lastActivityMs(thread) < LIVE_WINDOW_MS),
  );
  if (input.caller !== undefined && !input.anyway && issues.length === 0) {
    if (live.length > 0) {
      const listing = live
        .slice(0, 10)
        .map(
          (thread) =>
            `  ${shortId(thread.id)}  ${stateOf(thread, now).padEnd(11)} ${whereOf(thread).slice(0, 24).padEnd(24)} ${thread.title}`,
        )
        .join("\n");
      return {
        refused: `these threads are live in this project - if one already owns this work, message it instead.\n${listing}\nRe-run with anyway when the work is genuinely separate.`,
        owner: undefined,
      } as const;
    }
  }

  // Naming an issue skips the live-thread guard, so a thread on the same work under another issue
  // still needs a word: the user relayed between such threads by hand (AI-125).
  if (input.caller !== undefined && !input.anyway && issues.length > 0) {
    const similar = live.flatMap((thread) => {
      const shared = sharedKeywords(input.title, thread.title);
      return shared.length === 0 ? [] : [{ thread, shared }];
    });
    if (similar.length > 0) {
      const listing = similar
        .slice(0, 5)
        .map(
          ({ thread, shared }) =>
            `  ${shortId(thread.id)}  ${thread.title} (shares: ${shared.join(", ")})`,
        )
        .join("\n");
      return {
        refused: `these live threads look like the same work - if one already owns it, message it instead.\n${listing}\nRe-run with anyway when the work is genuinely separate.`,
        owner: undefined,
      } as const;
    }
  }

  const preparingBranches = world.threads.flatMap((thread) =>
    thread.projectId === input.projectId &&
    !isRetired(thread) &&
    thread.status === "preparing" &&
    thread.branch !== null
      ? [thread.branch]
      : [],
  );

  const footer =
    input.caller === undefined
      ? ""
      : spawnFooter(input.caller, ledger.isReleaseManager(world, input.caller));
  const message =
    footer.length === 0 || !hasInitialPrompt(input)
      ? input.message
      : input.message?.trim()
        ? input.message + footer
        : footer.trimStart();
  return {
    message,
    preparingBranches,
  } as const;
});

/** Links the issues and records the spawn. */
export const afterLaunch = Effect.fn("t4.afterLaunch")(function* (input: {
  readonly caller: Shell | undefined;
  readonly threadId: string;
  readonly projectId: string;
  readonly issues: ReadonlyArray<string>;
  readonly message: string | undefined;
  readonly attachmentsCount?: number | undefined;
}) {
  const store = yield* T4Store.T4Store;
  const linkedAt = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
  for (const identifier of normalizeIssues(input.issues)) {
    yield* store.linkIssue({
      threadId: input.threadId,
      provider: "linear",
      identifier,
      url: null,
      title: null,
      linkedAt,
    });
  }
  if (input.caller !== undefined && hasInitialPrompt(input)) {
    yield* store.recordHandoff({
      kind: "spawn",
      fromThreadId: input.caller.id,
      fromTitle: input.caller.title,
      toThreadId: input.threadId,
      projectId: input.projectId,
      summary: ((input.message ?? "").split("\n")[0] ?? "").slice(0, 160),
    });
  }
});
