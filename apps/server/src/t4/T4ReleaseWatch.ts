// @effect-diagnostics processEnvInEffect:off -- t4 settings come from the client container's env.
/**
 * t4 fork (AI-177): marks a queued or waited-on PR shipped once a successful production deploy
 * contains its merge commit, telling its owner and waiters, and tells the release manager of a PR
 * merged 24 h and not live. docs/t4/DESIGN.md, "Waits on people and release watches".
 */
import { ProjectId, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as Project from "../project/ProjectService.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Releases from "./T4Releases.ts";
import { pacific } from "./T4ReplyWatch.ts";
import * as T4Store from "./T4Store.ts";
import { ago, isRetired, shortId } from "./T4Threads.ts";

const LOOKUP_EVERY_MS = 10 * 60_000;
const RM_AFTER_MS = 24 * 60 * 60_000;
const NEWEST_DEPLOYS = 3;

const Cache = Schema.Struct({
  mergeSha: Schema.NullOr(Schema.String),
  mergedAt: Schema.NullOr(Schema.String),
  viaPr: Schema.NullOr(Schema.Number),
  closed: Schema.Boolean,
  lookedAt: Schema.Number,
  rmToldAt: Schema.NullOr(Schema.Number),
});
type Cache = typeof Cache.Type;
const CacheJson = Schema.fromJsonString(Cache);
const decodeCache = Schema.decodeUnknownEffect(CacheJson);
const encodeCache = Schema.encodeEffect(CacheJson);
/** `;` ends the key, so deleting one PR's cache by prefix never takes PR #12's with #1's. */
const cacheKey = (projectId: string, pr: number) => `release-watch:${projectId}:${pr};`;

const Run = Schema.Struct({
  databaseId: Schema.optional(Schema.Number),
  workflowName: Schema.optional(Schema.String),
  displayTitle: Schema.optional(Schema.String),
  headSha: Schema.optional(Schema.String),
  event: Schema.optional(Schema.String),
  updatedAt: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
});
export type Run = typeof Run.Type;
const decodeRuns = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Array(Run)));
const PrView = Schema.Struct({
  state: Schema.optional(Schema.String),
  mergedAt: Schema.optional(Schema.NullOr(Schema.String)),
  baseRefName: Schema.optional(Schema.String),
  mergeCommit: Schema.optional(Schema.NullOr(Schema.Struct({ oid: Schema.String }))),
});
const decodePrView = Schema.decodeUnknownEffect(Schema.fromJsonString(PrView));
const decodePrList = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(Schema.Struct({ number: Schema.Number, ...PrView.fields }))),
);

const PROD = /prod/i;
const SHIPS = /(deploy|release|promot|ship|publish)/i;
const NOT_PROD = /(roll\s*-?back|staging|candidate|preview|dry.?run)/i;
const dispatched = (run: Run) => run.event === "workflow_dispatch" || run.event === "workflow_call";

/** A production deploy, by its workflow's name - plus its title when dispatched (never a commit message). */
export const isProductionRun = (run: Run) => {
  const text = `${run.workflowName ?? ""} ${dispatched(run) ? (run.displayTitle ?? "") : ""}`;
  return PROD.test(text) && SHIPS.test(text) && !NOT_PROD.test(text);
};

/** The commit a deploy shipped: the full SHA a dispatched run names in its title, else its head. */
export const deployedSha = (run: Run) =>
  (dispatched(run) ? /\b[0-9a-f]{40}\b/.exec(run.displayTitle ?? "")?.[0] : undefined) ??
  run.headSha ??
  "";

/** A PR this repo merged two days or more before the row was queued is another repo's PR. */
const FOREIGN_MS = 2 * 86_400_000;
export const foreignPr = (
  row: Pick<T4Store.T4ReleaseRow, "queuedAt"> | undefined,
  mergedAt: string | null | undefined,
) =>
  row !== undefined &&
  typeof mergedAt === "string" &&
  Date.parse(mergedAt) < Date.parse(row.queuedAt) - FOREIGN_MS;

/** compare(base...head) answers whether head contains base; kept for the server's life. */
const contains = new Map<string, boolean>();

const shippedText = (pr: number, run: Run) =>
  `shipped: PR #${pr} is live in production - t4 saw it in "${run.workflowName ?? "a production deploy"}" (${run.updatedAt ? pacific(Date.parse(run.updatedAt)) : "just now"}). Verify, close your Linear.`;

const rmText = (row: T4Store.T4ReleaseRow, mergedAt: string, nowMs: number) =>
  `t4: PR #${row.pr}${row.ownerTitle ? ` ("${row.ownerTitle}")` : ""} merged ${ago(Date.parse(mergedAt), nowMs)} ago and no production deploy contains it yet. Its owner is not told - routing it is yours: if its release failed and the owner must fix something, \`t3_handoff\` it to them with \`ask\`; if it waits on the next train, nothing to do.`;

export const sweep = Effect.gen(function* () {
  if (process.env.T4_RELEASE_WATCH === "off") return;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* Project.ProjectService;
  const processes = yield* ProcessRunner.ProcessRunner;
  const now = yield* Clock.currentTimeMillis;

  const rows = (yield* store.releaseQueue().pipe(Effect.orElseSucceed(() => []))).filter(
    (row) => row.state !== "shipped",
  );
  const waiters = yield* store.releaseWaiters({}).pipe(Effect.orElseSucceed(() => []));
  if (rows.length === 0 && waiters.length === 0) return;
  const rms = yield* store.releaseManagers().pipe(Effect.orElseSucceed(() => new Map()));

  const targets = new Map<string, { projectId: string; pr: number; row?: T4Store.T4ReleaseRow }>();
  for (const w of waiters)
    targets.set(`${w.projectId}:${w.pr}`, { projectId: w.projectId, pr: w.pr });
  for (const row of rows)
    targets.set(`${row.projectId}:${row.pr}`, { projectId: row.projectId, pr: row.pr, row });
  const byProject = new Map<string, Array<{ pr: number; row?: T4Store.T4ReleaseRow }>>();
  for (const t of targets.values())
    byProject.set(t.projectId, [...(byProject.get(t.projectId) ?? []), t]);

  const gh = (args: ReadonlyArray<string>, cwd: string) =>
    processes
      .run({
        command: "gh",
        args: [...args],
        cwd,
        timeout: "45 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(
        Effect.map((result) =>
          result.timedOut || result.code !== 0 ? undefined : result.stdout.trim(),
        ),
        Effect.orElseSucceed(() => undefined),
      );

  const live = (id: string | null) =>
    id === null
      ? Effect.undefined
      : threads.getThreadShell(ThreadId.make(id)).pipe(
          Effect.map((t) => (t === null || t.deletedAt !== null || isRetired(t) ? undefined : t)),
          Effect.orElseSucceed(() => undefined),
        );
  const tell = Effect.fn("t4.T4ReleaseWatch.tell")(function* (
    threadId: string | null,
    text: string,
  ) {
    const target = yield* live(threadId);
    if (target === undefined) return false;
    yield* delivery
      .deliver({
        target,
        text,
        force: true,
        patient: true,
        notice: true,
        createdBy: "system",
        creationSource: "server",
      })
      .pipe(Effect.ignore);
    return true;
  });

  for (const [projectId, prs] of byProject) {
    const project = Option.getOrUndefined(
      yield* projects
        .getById(ProjectId.make(projectId))
        .pipe(Effect.orElseSucceed(() => Option.none())),
    ) as { readonly workspaceRoot: string; readonly title: string } | undefined;
    if (project === undefined) continue;
    const cwd = project.workspaceRoot;
    const defaultBranch = yield* gh(
      ["repo", "view", "--json", "defaultBranchRef", "--jq", ".defaultBranchRef.name"],
      cwd,
    );
    if (!defaultBranch) continue;
    const runsJson = yield* gh(
      [
        "run",
        "list",
        "--branch",
        defaultBranch,
        "--status",
        "success",
        "--limit",
        "60",
        "--json",
        "databaseId,workflowName,displayTitle,headSha,event,updatedAt,url",
      ],
      cwd,
    );
    const deploys = (
      runsJson ? yield* decodeRuns(runsJson).pipe(Effect.orElseSucceed(() => [])) : []
    )
      .filter(isProductionRun)
      .map((run) => ({
        ...run,
        updatedAt: DateTime.make(run.updatedAt ?? "").pipe(
          Option.map(DateTime.formatIso),
          Option.getOrUndefined,
        ),
      }))
      .toSorted((a, b) => (b.updatedAt ?? "").localeCompare(a.updatedAt ?? ""))
      .slice(0, NEWEST_DEPLOYS)
      // Later runs usually contain the PR too. Prefer the first matching run
      // in the existing lookback, using undated runs only as a fallback.
      .sort((a, b) => (a.updatedAt ?? "9999").localeCompare(b.updatedAt ?? "9999"));
    // No production deploy workflow here: the release manager's own `shipped` stays the signal.
    if (deploys.length === 0) continue;

    for (const { pr, row } of prs) {
      // Held is the release manager's call (a user-gated promotion, a revert, a wait on staff):
      // the watch never overrides it.
      if (row?.state === "held") continue;
      const key = cacheKey(projectId, pr);
      const stored = yield* store.meta(key).pipe(Effect.orElseSucceed(() => undefined));
      let cache: Cache =
        stored === undefined
          ? {
              mergeSha: null,
              mergedAt: null,
              viaPr: null,
              closed: false,
              lookedAt: 0,
              rmToldAt: null,
            }
          : yield* decodeCache(stored).pipe(
              Effect.orElseSucceed((): Cache => ({
                mergeSha: null,
                mergedAt: null,
                viaPr: null,
                closed: false,
                lookedAt: 0,
                rmToldAt: null,
              })),
            );
      if (cache.mergeSha === null && !cache.closed && now - cache.lookedAt >= LOOKUP_EVERY_MS) {
        cache = { ...cache, lookedAt: now };
        const viewJson = yield* gh(
          ["pr", "view", String(pr), "--json", "state,mergedAt,baseRefName,mergeCommit"],
          cwd,
        );
        const view = viewJson
          ? yield* decodePrView(viewJson).pipe(Effect.orElseSucceed(() => undefined))
          : undefined;
        if (view?.state === "CLOSED") cache = { ...cache, closed: true };
        else if (view?.state === "MERGED" && view.mergeCommit && foreignPr(row, view.mergedAt)) {
          // Merged long before it was queued: the same number in this repo, not the owner's PR
          // (another repo's PR filed in this queue). Never look at it again.
          cache = { ...cache, closed: true };
        } else if (view?.state === "MERGED" && view.mergeCommit) {
          if (view.baseRefName === defaultBranch) {
            cache = { ...cache, mergeSha: view.mergeCommit.oid, mergedAt: view.mergedAt ?? null };
          } else if (view.baseRefName) {
            // Merged into a feature branch: live when that branch's own PR is.
            const listJson = yield* gh(
              [
                "pr",
                "list",
                "--head",
                view.baseRefName,
                "--base",
                defaultBranch,
                "--state",
                "merged",
                "--limit",
                "30",
                "--json",
                "number,state,mergedAt,baseRefName,mergeCommit",
              ],
              cwd,
            );
            // The first promotion merged after this PR was: an earlier one can't contain it.
            const own = view.mergedAt ? Date.parse(view.mergedAt) : 0;
            const via = (
              listJson ? yield* decodePrList(listJson).pipe(Effect.orElseSucceed(() => [])) : []
            )
              .filter((candidate) => candidate.mergedAt && Date.parse(candidate.mergedAt) >= own)
              .toSorted((x, y) => Date.parse(x.mergedAt!) - Date.parse(y.mergedAt!))[0];
            if (via?.mergeCommit)
              cache = {
                ...cache,
                mergeSha: via.mergeCommit.oid,
                mergedAt: via.mergedAt ?? null,
                viaPr: via.number,
              };
          }
        }
      }

      const projectTitle = project.title;
      const waitersOf = waiters.filter((w) => w.projectId === projectId && w.pr === pr);
      if (cache.closed && row === undefined) {
        for (const w of waitersOf) {
          yield* tell(
            w.threadId,
            `release: PR #${pr} in ${projectTitle}, which you were waiting on, was closed without merging. You are no longer waiting on it.`,
          );
          yield* store.removeReleaseWaiter(w).pipe(Effect.ignore);
        }
        yield* store.deleteMeta(key).pipe(Effect.ignore);
        continue;
      }

      let shippedBy: Run | undefined;
      if (cache.mergeSha !== null) {
        const mergedMs = cache.mergedAt ? Date.parse(cache.mergedAt) : 0;
        for (const run of deploys) {
          if (run.updatedAt && Date.parse(run.updatedAt) < mergedMs) continue;
          const head = deployedSha(run);
          if (head.length === 0) continue;
          if (head === cache.mergeSha) {
            shippedBy = run;
            break;
          }
          const pair = `${cache.mergeSha}...${head}`;
          let inside = contains.get(pair);
          if (inside === undefined) {
            const status = yield* gh(
              ["api", `repos/{owner}/{repo}/compare/${pair}`, "--jq", ".status"],
              cwd,
            );
            if (status === undefined) continue;
            inside = status === "ahead" || status === "identical";
            contains.set(pair, inside);
          }
          if (inside) {
            shippedBy = run;
            break;
          }
        }
      }

      if (shippedBy !== undefined) {
        const rm = rms.get(projectId) ?? null;
        if (row !== undefined) {
          yield* store
            .updateRelease({
              projectId,
              pr,
              state: "shipped",
              releaseId:
                shippedBy.databaseId === undefined
                  ? `revision:${deployedSha(shippedBy)}`
                  : `run:${shippedBy.databaseId}`,
              deployedSha: deployedSha(shippedBy),
              deployedAt: shippedBy.updatedAt,
              at: DateTime.formatIso(DateTime.makeUnsafe(now)),
              note: `live in "${shippedBy.workflowName ?? "production"}" (seen by t4)`,
            })
            .pipe(Effect.ignore);
          if (row.ownerThreadId !== null) {
            if (rm !== null)
              yield* store
                .settleHandoffs({ fromThreadId: row.ownerThreadId, toThreadId: rm })
                .pipe(Effect.ignore);
            yield* tell(
              row.ownerThreadId,
              `(From t4's release watch, not the user) ${shippedText(pr, shippedBy)}${cache.viaPr !== null ? ` It went out with PR #${cache.viaPr}.` : ""}`,
            );
          }
        }
        for (const w of waitersOf) {
          if (w.threadId !== row?.ownerThreadId)
            yield* tell(
              w.threadId,
              T4Releases.waiterNotice(
                "shipped",
                { pr, title: row?.title ?? null, note: null },
                projectTitle,
              ),
            );
          yield* store.removeReleaseWaiter(w).pipe(Effect.ignore);
        }
        yield* store.deleteMeta(key).pipe(Effect.ignore);
        yield* Effect.logInfo("t4.release-watch-shipped", {
          projectId,
          pr,
          deploy: shippedBy.workflowName,
          owner: row?.ownerThreadId ? shortId(row.ownerThreadId) : null,
          waiters: waitersOf.length,
        });
        continue;
      }

      if (
        row !== undefined &&
        cache.mergedAt !== null &&
        cache.rmToldAt === null &&
        now - Date.parse(cache.mergedAt) >= RM_AFTER_MS
      ) {
        if (yield* tell(rms.get(projectId) ?? null, rmText(row, cache.mergedAt, now)))
          cache = { ...cache, rmToldAt: now };
      }
      const text = yield* encodeCache(cache).pipe(Effect.orElseSucceed(() => undefined));
      if (text !== undefined && text !== stored)
        yield* store.setMeta(key, text).pipe(Effect.ignore);
    }
  }
}).pipe(Effect.ignoreCause({ log: true }));
