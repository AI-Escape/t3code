// oxlint-disable effecttsgo/process-env-in-effect -- t4 settings come from the client container's env.
/**
 * t4 fork (AI-177): marks a queued or waited-on PR shipped once a successful production deploy
 * contains its merge commit. The guard uses the same merge evidence for daily reminders.
 * A repository released by hand has no such deploy: there a PR that went in with another one is
 * live when the release manager has recorded that one (AI-966).
 */
import { ProjectId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ProcessRunner from "../processRunner.ts";
import * as Project from "../project/ProjectService.ts";
import * as T4Releases from "./T4Releases.ts";
import { pacific } from "./T4ReplyWatch.ts";
import * as T4Store from "./T4Store.ts";
import { shortId } from "./T4Threads.ts";

const LOOKUP_EVERY_MS = 10 * 60_000;
const NEWEST_DEPLOYS = 3;

const Cache = Schema.Struct({
  mergeSha: Schema.NullOr(Schema.String),
  mergedAt: Schema.NullOr(Schema.String),
  viaPr: Schema.NullOr(Schema.Number),
  closed: Schema.Boolean,
  lookedAt: Schema.Number,
  rmToldAt: Schema.NullOr(Schema.Number),
  components: Schema.optional(Schema.Array(Schema.String)),
});
type Cache = typeof Cache.Type;
const CacheJson = Schema.fromJsonString(Cache);
const decodeCache = Schema.decodeUnknownEffect(CacheJson);
const encodeCache = Schema.encodeEffect(CacheJson);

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
  files: Schema.optional(Schema.Array(Schema.Struct({ path: Schema.String }))),
  changedFiles: Schema.optional(Schema.Number),
  mergeCommit: Schema.optional(Schema.NullOr(Schema.Struct({ oid: Schema.String }))),
  headRefOid: Schema.optional(Schema.String),
});
const decodePrView = Schema.decodeUnknownEffect(Schema.fromJsonString(PrView));
const decodePrList = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(Schema.Struct({ number: Schema.Number, ...PrView.fields }))),
);

const decodeCommitPrs = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Array(
      Schema.Struct({
        number: Schema.Number,
        state: Schema.String,
        merged_at: Schema.NullOr(Schema.String),
        merge_commit_sha: Schema.NullOr(Schema.String),
        base: Schema.Struct({ ref: Schema.String }),
      }),
    ),
  ),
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

// USA-RS releases frontend and backend independently, often at the same revision.
const component = (run: Run) => {
  const label = `${run.workflowName ?? ""} ${dispatched(run) ? (run.displayTitle ?? "") : ""}`;
  if (/backend/i.test(label)) return "backend";
  if (/frontend|automatic-(dashboard|panda)-production/i.test(label)) return "frontend";
  return "all";
};

const requiredComponents = (view: typeof PrView.Type) => {
  const paths = view.files?.map((file) => file.path) ?? [];
  const backend = paths.some((path) => /^backend\//.test(path));
  const frontend = paths.some((path) => /^frontend(?:[-/])/.test(path));
  if (frontend && (backend || paths.length < (view.changedFiles ?? 0)))
    return ["backend", "frontend"];
  return [frontend ? "frontend" : "backend"];
};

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

const shippedText = (pr: number, viaPr: number | null, run: Run | undefined) =>
  `shipped: PR #${pr} is live in production${run ? ` - t4 saw it in "${run.workflowName ?? "a production deploy"}" (${run.updatedAt ? pacific(Date.parse(run.updatedAt)) : "just now"})` : ""}. Verify, close your Linear.${viaPr === null ? "" : ` ${T4Releases.wentOutWith(viaPr)}`}`;

/** Include unshipped merges without a handoff in the same daily follow-up. */
export const releaseMerges = Effect.fn("t4.releaseMerges")(function* (
  rows: ReadonlyArray<T4Store.T4ReleaseRow>,
) {
  const merged = new Map<number, number>();
  if (!rows.length || process.env.T4_RELEASE_WATCH === "off") return merged;
  const store = yield* T4Store.T4Store;
  const keys = rows
    .filter((r) => r.state !== "held" && r.state !== "shipped")
    .map((row) => [row.pr, T4Store.releaseWatchKey(row)] as const);
  if (!keys.length) return merged;
  const values = yield* store.metaValues(keys.map(([, key]) => key));
  for (const [pr, key] of keys) {
    const stored = values.get(key);
    if (!stored) continue;
    const cache = yield* decodeCache(stored).pipe(Effect.orElseSucceed(() => undefined));
    if (cache?.mergedAt && !cache.closed) merged.set(pr, Date.parse(cache.mergedAt));
  }
  return merged;
});

export const sweep = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  yield* store.reconcileReleaseWaiters;
  if (process.env.T4_RELEASE_WATCH === "off") {
    yield* T4Releases.deliverReleases();
    return;
  }
  const projects = yield* Project.ProjectService;
  const processes = yield* ProcessRunner.ProcessRunner;
  const now = yield* Clock.currentTimeMillis;

  const rows = (yield* store.releaseQueue().pipe(Effect.orElseSucceed(() => []))).filter(
    (row) => row.state !== "shipped",
  );
  const waiters = yield* store.releaseWaiters({}).pipe(Effect.orElseSucceed(() => []));
  if (rows.length === 0 && waiters.length === 0) {
    yield* T4Releases.deliverReleases();
    return;
  }

  const targets = new Map<string, { projectId: string; pr: number; row?: T4Store.T4ReleaseRow }>();
  for (const w of waiters)
    targets.set(`${w.projectId}:${w.pr}`, { projectId: w.projectId, pr: w.pr });
  for (const row of rows) {
    const b = row.dependency?.blockedBy;
    if (b && "pr" in b && !row.dependency?.outcome)
      targets.set(`${b.project}:${b.pr}`, { projectId: b.project, pr: b.pr });
  }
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

  for (const [projectId, prs] of byProject) {
    const project = Option.getOrUndefined(
      yield* projects
        .getById(ProjectId.make(projectId))
        .pipe(Effect.orElseSucceed(() => Option.none())),
    ) as { readonly workspaceRoot: string; readonly title: string } | undefined;
    if (project === undefined) continue;
    const cwd = project.workspaceRoot;
    const split = project.title.toLowerCase() === "usa-rs" || /\/usa-rs\/?$/.test(cwd);
    if (prs.every((t) => t.row?.state === "held")) continue;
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
        "100",
        "--json",
        "databaseId,workflowName,displayTitle,headSha,event,updatedAt,url",
      ],
      cwd,
    );
    const runs = runsJson
      ? yield* decodeRuns(runsJson).pipe(Effect.orElseSucceed(() => undefined))
      : undefined;
    // Unreadable is not "no production deploy".
    if (runs === undefined) continue;
    const deploys = runs
      .filter(isProductionRun)
      .map((run) => ({
        ...run,
        updatedAt: DateTime.make(run.updatedAt ?? "").pipe(
          Option.map(DateTime.formatIso),
          Option.getOrUndefined,
        ),
      }))
      .toSorted((a, b) => (b.updatedAt ?? "").localeCompare(a.updatedAt ?? ""))
      .filter(
        (run, i, all) =>
          all.slice(0, i).filter((other) => !split || component(other) === component(run)).length <
          NEWEST_DEPLOYS,
      )
      // Later runs usually contain the PR too. Prefer the first matching run
      // in the existing lookback, using undated runs only as a fallback.
      .sort((a, b) => (a.updatedAt ?? "9999").localeCompare(b.updatedAt ?? "9999"));
    const byHand = deploys.length === 0;

    /**
     * The PR that brought a commit into the default branch. `null`: no other PR holds it.
     * `undefined`: not known yet, because another one still can bring it in or GitHub didn't answer.
     */
    const carrierOf = Effect.fn("t4.carrierOf")(function* (sha: string, pr: number) {
      const json = yield* gh(["api", `repos/{owner}/{repo}/commits/${sha}/pulls`], cwd);
      if (!json) return undefined;
      const holders = yield* decodeCommitPrs(json).pipe(Effect.orElseSucceed(() => undefined));
      if (holders === undefined) return undefined;
      const carrier = holders.find((other) => other.merged_at && other.base.ref === defaultBranch);
      if (carrier) return carrier;
      return holders.some(
        (other) => other.number !== pr && (other.state === "open" || other.merged_at),
      )
        ? undefined
        : null;
    });

    for (const { pr, row } of prs) {
      // Held is the release manager's call (a user-gated promotion, a revert, a wait on staff):
      // the watch never overrides it.
      if (row?.state === "held") continue;
      if (!row && (yield* store.releaseOutcome({ projectId, pr }))) continue;
      const key = T4Store.releaseWatchKey({ projectId, pr });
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
      if (
        (cache.mergeSha === null ||
          // Looked up while no production deploy was among the newest runs.
          (!byHand && cache.mergedAt === null) ||
          (split && !cache.components)) &&
        !cache.closed &&
        now - cache.lookedAt >= LOOKUP_EVERY_MS
      ) {
        cache = { ...cache, lookedAt: now };
        const viewJson = yield* gh(
          [
            "pr",
            "view",
            String(pr),
            "--json",
            "state,mergedAt,baseRefName,mergeCommit,headRefOid" +
              (split ? ",files,changedFiles" : ""),
          ],
          cwd,
        );
        const view = viewJson
          ? yield* decodePrView(viewJson).pipe(Effect.orElseSucceed(() => undefined))
          : undefined;
        if (view?.state === "CLOSED" && view.headRefOid) {
          const carrier = yield* carrierOf(view.headRefOid, pr);
          if (carrier === null || (carrier && foreignPr(row, carrier.merged_at)))
            cache = { ...cache, closed: true };
          else if (carrier)
            cache = {
              ...cache,
              mergeSha: carrier.merge_commit_sha,
              mergedAt: carrier.merged_at,
              viaPr: carrier.number,
              ...(split ? { components: requiredComponents(view) } : {}),
            };
        } else if (view?.state === "MERGED" && view.mergeCommit && foreignPr(row, view.mergedAt)) {
          // Merged long before it was queued: the same number in this repo, not the owner's PR
          // (another repo's PR filed in this queue). Never look at it again.
          cache = { ...cache, closed: true };
        } else if (view?.state === "MERGED" && view.mergeCommit) {
          if (split) cache = { ...cache, components: requiredComponents(view) };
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
          if (byHand && cache.mergeSha !== null) {
            // "Contained in a shipped commit" proves nothing here: t4 #1095 (docs) was live at once,
            // while #1093 and #1094 in the same commit still waited for a rollout.
            const carrier = yield* carrierOf(cache.mergeSha, pr);
            cache = {
              ...cache,
              mergeSha: carrier ? cache.mergeSha : null,
              viaPr: carrier && carrier.number !== pr ? carrier.number : null,
            };
          }
        }
        // The guard reads a merge time as "waits for a production deploy".
        if (byHand) cache = { ...cache, mergedAt: null };
      }

      if (cache.closed && row === undefined) {
        yield* store.dropRelease({
          projectId,
          pr,
          observedAbsent: true,
          notice: { batch: `closed:${projectId}:${pr}:${now}` },
        });
        continue;
      }

      let shippedBy: Run | undefined;
      if (cache.mergeSha !== null && (!split || cache.components)) {
        const remaining = new Set(cache.components ?? ["all"]);
        const mergedMs = cache.mergedAt ? Date.parse(cache.mergedAt) : 0;
        for (const run of deploys) {
          if (run.updatedAt && Date.parse(run.updatedAt) < mergedMs) continue;
          const part = split ? component(run) : "all";
          if (part !== "all" && !remaining.has(part)) continue;
          const head = deployedSha(run);
          if (head.length === 0) continue;
          const pair = `${cache.mergeSha}...${head}`;
          let inside = head === cache.mergeSha || contains.get(projectId + ":" + pair);
          if (inside === undefined) {
            const status = yield* gh(
              ["api", `repos/{owner}/{repo}/compare/${pair}`, "--jq", ".status"],
              cwd,
            );
            if (status === undefined) continue;
            inside = status === "ahead" || status === "identical";
            contains.set(projectId + ":" + pair, inside);
          }
          if (inside) {
            if (part !== "all") {
              remaining.delete(part);
              if (remaining.size) continue;
            }
            shippedBy = run;
            break;
          }
        }
      }

      const liveWithCarrier =
        byHand &&
        cache.viaPr !== null &&
        (yield* store.releaseOutcome({ projectId, pr: cache.viaPr })) === "shipped";

      if (shippedBy !== undefined || liveWithCarrier) {
        const release =
          shippedBy === undefined
            ? {
                releaseId: `with:${cache.viaPr}`,
                note: `went out with PR #${cache.viaPr} (seen by t4)`,
              }
            : {
                releaseId:
                  shippedBy.databaseId === undefined
                    ? `revision:${deployedSha(shippedBy)}`
                    : `run:${shippedBy.databaseId}`,
                deployedSha: deployedSha(shippedBy),
                deployedAt: shippedBy.updatedAt,
                note: `live in "${shippedBy.workflowName ?? "production"}" (seen by t4)`,
              };
        yield* store.updateRelease({
          projectId,
          pr,
          state: "shipped",
          observed: row ?? null,
          notice: {
            batch: `deploy:${projectId}:${pr}:${release.releaseId}:${now}`,
            body: shippedText(pr, cache.viaPr, shippedBy),
          },
          ...release,
          at: DateTime.formatIso(DateTime.makeUnsafe(now)),
        });
        yield* Effect.logInfo("t4.release-watch-shipped", {
          projectId,
          pr,
          deploy: shippedBy?.workflowName ?? null,
          via: cache.viaPr,
          owner: row?.ownerThreadId ? shortId(row.ownerThreadId) : null,
          waiters: waiters.filter((w) => w.projectId === projectId && w.pr === pr).length,
        });
        continue;
      }

      const text = yield* encodeCache(cache).pipe(Effect.orElseSucceed(() => undefined));
      if (text !== undefined && text !== stored)
        yield* store.setMeta(key, text).pipe(Effect.ignore);
    }
  }
  yield* T4Releases.deliverReleases();
}).pipe(Effect.ignoreCause({ log: true }));
