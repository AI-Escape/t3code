/**
 * t4 fork: wake a thread when a GitHub Actions run finishes, so agents end their turn instead of
 * blocking in `gh run watch`. Watches live in t4_meta and end after six hours. Each lookup is one
 * `gh api` call: every client's token shares one REST quota, and `gh run list` / `gh run view` cost
 * two or three calls each (AI-544).
 */
import { type OrchestrationV2ThreadShell, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../project/ProjectService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import { deployedSha, isProductionRun } from "./T4ReleaseWatch.ts";
import { hasBlockingRuntimeRequest, isRetired, stateOf } from "./T4Threads.ts";
import { releaseManagerBriefFor } from "./rmBrief.ts";
import * as T4Store from "./T4Store.ts";
// t4 fork (AI-770): never execute local gh run-watch checks inside a remote Session Box worktreePath.
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

const META_KEY = "workflow-run-watches";
const MAX_AGE_MS = 6 * 3600_000;
/** Hard ceiling past MAX_AGE_MS so an undeliverable watch never polls GitHub forever (AI-470). */
const HARD_MAX_AGE_MS = 8 * 3600_000;
const RATE_LIMIT_BACKOFF_MS = 5 * 60_000;
const MAX_PER_THREAD = 10;
/**
 * A commit watch with nothing running is looked at every 5 minutes, not every minute: it only waits
 * for a later run or its quiet spell to end (AI-544). The slack keeps it on the 5th sweep, not the 6th.
 */
const IDLE_CHECK_MS = 5 * 60_000;
const SWEEP_SLACK_MS = 5_000;

const isRateLimitText = (text: string) => /rate limit|secondary rate limit/i.test(text);

const Watch = Schema.Struct({
  threadId: Schema.String,
  runId: Schema.String,
  repository: Schema.NullOr(Schema.String),
  cwd: Schema.NullOr(Schema.String),
  note: Schema.NullOr(Schema.String),
  since: Schema.Number,
  /** The run's name and URL when the watch began, for the dashboard. */
  name: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
});
type Watch = typeof Watch.Type;
const Watches = Schema.fromJsonString(Schema.Array(Watch));
const decodeWatches = Schema.decodeUnknownEffect(Watches);
const encodeWatches = Schema.encodeEffect(Watches);

/**
 * A watch on every run for a commit, including runs that start later - a
 * release train's staging run triggers its production run only when it ends,
 * so a watch on the staging run alone left the release manager with nothing
 * to wake it for production but a half-hourly wake (usa-rs, 2026-10-30).
 */
const CommitWatch = Schema.Struct({
  threadId: Schema.String,
  commit: Schema.String,
  repository: Schema.NullOr(Schema.String),
  cwd: Schema.NullOr(Schema.String),
  note: Schema.NullOr(Schema.String),
  since: Schema.Number,
  /** Runs already reported finished. */
  reported: Schema.Array(Schema.String),
  /** When a run last finished or started; the watch ends after a quiet spell. */
  lastActivity: Schema.Number,
  /**
   * Finished runs not posted yet. Successes, skips and cancellations wait
   * until nothing is running for the commit or a run fails: posting each one
   * woke usa-rs's release manager 216 times in 18 h, 115 of them only to say
   * "still running" (2026-10-30).
   */
  held: Schema.optional(Schema.Array(Schema.String)),
  /** Skipped runs (and cancelled ones a newer push replaced) folded into the next message as a count. */
  quietRuns: Schema.optional(Schema.Number),
  /** Whether this watch has posted to its thread yet. */
  posted: Schema.optional(Schema.Boolean),
  /**
   * Runs (`runKey`) this thread was told of by its own watch on them, also runs of other commits.
   * Apart from `reported`, so a commit whose runs never start still says so (AI-910).
   */
  told: Schema.optional(Schema.Array(Schema.String)),
  backendPending: Schema.optional(Schema.Boolean),
  /** With nothing running, when GitHub is next asked (AI-544); absent, at the next sweep. */
  nextCheckAt: Schema.optional(Schema.Number),
});
type CommitWatch = typeof CommitWatch.Type;
const CommitWatches = Schema.fromJsonString(Schema.Array(CommitWatch));
const decodeCommitWatches = Schema.decodeEffect(CommitWatches);
const encodeCommitWatches = Schema.encodeEffect(CommitWatches);
const COMMIT_META_KEY = "workflow-commit-watches";
/** With nothing running for this long after the last run ended, the chain is done. */
const COMMIT_QUIET_MS = 20 * 60_000;
/**
 * `gh run list --commit` matches only a full SHA: a watch on a short one saw no
 * runs, ended quiet and woke nobody (usa-rs USA-1948 waited 32 h, 2026-11-09).
 */
const FULL_SHA = /^[0-9a-f]{40}$/i;

/** A workflow run as GitHub's REST API names its fields, cut down by `--jq` to what is read here. */
const ApiRun = Schema.Struct({
  id: Schema.Number,
  name: Schema.optional(Schema.NullOr(Schema.String)),
  display_title: Schema.optional(Schema.NullOr(Schema.String)),
  head_branch: Schema.optional(Schema.NullOr(Schema.String)),
  head_sha: Schema.optional(Schema.NullOr(Schema.String)),
  event: Schema.optional(Schema.NullOr(Schema.String)),
  status: Schema.optional(Schema.NullOr(Schema.String)),
  conclusion: Schema.optional(Schema.NullOr(Schema.String)),
  html_url: Schema.optional(Schema.NullOr(Schema.String)),
  run_attempt: Schema.optional(Schema.NullOr(Schema.Number)),
  workflow_id: Schema.optional(Schema.NullOr(Schema.Number)),
  /** The repository's `owner/name`. */
  repository: Schema.optional(Schema.NullOr(Schema.String)),
});
const RUN_FIELDS =
  "{id, name, display_title, head_branch, head_sha, event, status, conclusion, html_url, run_attempt, workflow_id, repository: .repository.full_name}";
const decodeApiRuns = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Array(ApiRun)));
const decodeApiRun = Schema.decodeUnknownEffect(Schema.fromJsonString(ApiRun));
const decodeWorkflows = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(Schema.Struct({ id: Schema.Number, name: Schema.String }))),
);
/**
 * A repo's workflow names are read again after six hours, or after ten minutes when a run names a
 * workflow not among them. A run's `name` is its `run-name` when the workflow sets one, and
 * production deploys are told apart by their workflow's name.
 */
const WORKFLOW_NAMES_MS = 6 * 3600_000;
const WORKFLOW_NAMES_RETRY_MS = 10 * 60_000;
const decodeJobs = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Array(
      Schema.Struct({
        name: Schema.optional(Schema.NullOr(Schema.String)),
        conclusion: Schema.optional(Schema.NullOr(Schema.String)),
      }),
    ),
  ),
);

/** A run in the shape `gh run list --json` printed, which the watch code reads. */
interface RunItem {
  readonly databaseId: number;
  readonly headSha?: string | undefined;
  readonly headBranch?: string | undefined;
  readonly event?: string | undefined;
  readonly name?: string | undefined;
  readonly workflowName?: string | undefined;
  readonly displayTitle?: string | undefined;
  readonly status?: string | undefined;
  readonly conclusion?: string | undefined;
  readonly url?: string | undefined;
  readonly attempt?: number | undefined;
  readonly repository?: string | undefined;
}
const runItem = (
  run: typeof ApiRun.Type,
  workflows?: ReadonlyMap<number, string> | undefined,
): RunItem => ({
  databaseId: run.id,
  headSha: run.head_sha ?? undefined,
  headBranch: run.head_branch ?? undefined,
  event: run.event ?? undefined,
  name: run.name ?? undefined,
  workflowName:
    (run.workflow_id == null ? undefined : workflows?.get(run.workflow_id)) ??
    run.name ??
    undefined,
  displayTitle: run.display_title ?? undefined,
  status: run.status ?? undefined,
  conclusion: run.conclusion ?? "",
  url: run.html_url ?? undefined,
  attempt: run.run_attempt ?? undefined,
  repository: run.repository ?? undefined,
});

/**
 * A run's key in a commit watch's `reported`: a re-run keeps its run id and
 * counts up `attempt`, so each attempt is its own finish (AI-103). The first
 * attempt keeps the bare id, which is what watches stored before this.
 */
const runKey = (run: { readonly databaseId: number; readonly attempt?: number | undefined }) =>
  run.attempt !== undefined && run.attempt > 1
    ? `${run.databaseId}#${run.attempt}`
    : String(run.databaseId);

/** How a commit's message names a run, after its title. */
const runLabel = (run: RunItem) =>
  `#${run.databaseId}${run.attempt !== undefined && run.attempt > 1 ? ` (re-run, attempt ${run.attempt})` : ""}:`;

export interface WorkflowRun {
  /** The run and its attempt (`runKey`). */
  readonly key: string;
  readonly name: string;
  readonly title: string;
  readonly branch: string;
  readonly url: string;
  readonly status: string;
  readonly conclusion: string;
  readonly failedJobs: ReadonlyArray<string>;
  readonly cancelledJobs: ReadonlyArray<string>;
}

const FAILED = new Set(["failure", "timed_out", "startup_failure", "action_required"]);
/** Runs that did nothing worth reading on their own (a train decision that declined). */
const QUIET = new Set(["skipped", "neutral", "stale"]);
/**
 * A cancelled run is a result, not quiet (AI-148: usa-rs USA-3143's only run
 * ended cancelled, nothing was posted, the thread slept 7 hours). Quiet only
 * when the thread has since watched a newer commit in the same checkout.
 */
const CANCELLED_NOTE =
  "A cancelled job usually hit its time limit or was stopped by hand (`ci logs` shows which). If these are a PR's checks, they are not green until it passes.";

/** " (failed: a; cancelled: b)" for a run's jobs, or "". */
const jobsDetail = (run: Pick<WorkflowRun, "failedJobs" | "cancelledJobs"> | null) => {
  if (run === null) return "";
  const parts = [
    run.failedJobs.length > 0 ? `failed: ${run.failedJobs.join(", ")}` : null,
    run.cancelledJobs.length > 0 ? `cancelled: ${run.cancelledJobs.join(", ")}` : null,
  ].filter((part) => part !== null);
  return parts.length > 0 ? ` (${parts.join("; ")})` : "";
};

/** The message a finished run posts into its thread. */
const finishedMessage = (watch: Watch, run: WorkflowRun) =>
  [
    `WORKFLOW RUN finished: ${run.name || "run"} #${watch.runId}${run.branch ? ` on ${run.branch}` : ""} - ${run.conclusion || run.status}.`,
    run.title ? `"${run.title}"` : null,
    run.url || null,
    run.failedJobs.length > 0 ? `Failed jobs: ${run.failedJobs.join(", ")}.` : null,
    run.cancelledJobs.length > 0 ? `Cancelled jobs: ${run.cancelledJobs.join(", ")}.` : null,
    run.conclusion === "cancelled" ? CANCELLED_NOTE : null,
    watch.note ? `Your note: ${watch.note}` : null,
  ]
    .filter((line) => line !== null)
    .join("\n");

export class T4RunWatchError extends Schema.TaggedError<T4RunWatchError>()("T4RunWatchError", {
  message: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {}

const noRun = new T4RunWatchError({ message: "GitHub returned no run" });
const noRuns = new T4RunWatchError({ message: "GitHub returned no runs" });
const noJobs = new T4RunWatchError({ message: "GitHub returned no jobs" });

export interface T4RunWatchShape {
  /** Reads the run; watches it unless it already finished. */
  readonly watch: (input: {
    readonly threadId: string;
    readonly runId: string;
    readonly repository: string | null;
    readonly cwd: string | null;
    readonly note: string | null;
  }) => Effect.Effect<{ readonly run: WorkflowRun; readonly watching: boolean }, T4RunWatchError>;
  /** Watches every run for a commit, those that start later included. */
  readonly watchCommit: (input: {
    readonly threadId: string;
    readonly commit: string;
    readonly repository: string | null;
    readonly cwd: string | null;
    readonly note: string | null;
  }) => Effect.Effect<
    {
      /** The full SHA watched (a short one is resolved on GitHub). */
      readonly commit: string;
      readonly runs: ReadonlyArray<{
        readonly runId: string;
        readonly name: string;
        readonly status: string;
      }>;
    },
    T4RunWatchError
  >;
  /** Posts finished runs into their threads; drops stale watches. */
  readonly sweep: Effect.Effect<void>;
  /** The threads with at least one run watched; fails when the list can't be read. */
  readonly watchingThreads: Effect.Effect<ReadonlySet<string>, T4RunWatchError>;
  /** Every watched run, for the dashboard: a thread waiting on one is working. */
  readonly watches: Effect.Effect<
    ReadonlyArray<{
      readonly threadId: string;
      readonly runId: string;
      readonly name: string | null;
      readonly url: string | null;
      readonly since: string;
    }>,
    T4RunWatchError
  >;
}

export class T4RunWatch extends Context.Service<T4RunWatch, T4RunWatchShape>()(
  "t3/t4/T4RunWatch",
) {}

const make = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const processes = yield* ProcessRunner.ProcessRunner;
  // The tool adds while the job removes; one writer at a time.
  const lock = yield* Semaphore.make(1);
  // Pause sweeps briefly when GitHub reports REST rate-limit exhaustion (AI-470).
  const rateLimitedUntil = yield* Ref.make(0);
  const noteRateLimit = (text: string) =>
    isRateLimitText(text)
      ? Clock.currentTimeMillis.pipe(
          Effect.flatMap((now) => Ref.set(rateLimitedUntil, now + RATE_LIMIT_BACKOFF_MS)),
        )
      : Effect.void;

  // AI-837: a list that can't be read is not an empty one - saving over it would end every watch.
  const readList = (key: string) =>
    store.meta(key).pipe(
      Effect.mapError(
        (cause) =>
          new T4RunWatchError({
            message: "the watched runs can't be read now - try again",
            cause,
          }),
      ),
    );
  const saveList = <E>(key: string, encoded: Effect.Effect<string, E>) =>
    encoded.pipe(
      Effect.flatMap((text) => store.setMeta(key, text)),
      Effect.mapError(
        (cause) =>
          new T4RunWatchError({ message: "the watch could not be saved now - try again", cause }),
      ),
    );
  const unreadable = (cause: unknown) =>
    Effect.logError("t4.run-watch-unreadable", { cause }).pipe(Effect.as([]));
  const load = readList(META_KEY).pipe(
    Effect.flatMap((text) =>
      text === undefined
        ? Effect.succeed<ReadonlyArray<Watch>>([])
        : decodeWatches(text).pipe(Effect.catch(unreadable)),
    ),
  );
  const save = (watches: ReadonlyArray<Watch>) => saveList(META_KEY, encodeWatches(watches));

  // t4 fork (AI-770): resolve Session Box worktree paths to mserv's project workspaceRoot.
  const resolveLocalGhCwd = Effect.fn("t4.T4RunWatch.resolveLocalGhCwd")(function* (
    cwd: string | null,
  ) {
    if (cwd === null) return null;
    const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
    if (Option.isNone(boxesOpt)) return cwd;
    const remoteBox = yield* boxesOpt.value.getBoxForPath(cwd);
    if (remoteBox === null) return cwd;
    const projectsOpt = yield* Effect.serviceOption(Project.ProjectService);
    if (Option.isNone(projectsOpt)) return null;
    const proj = yield* projectsOpt.value
      .getById(remoteBox.projectId as Parameters<typeof projectsOpt.value.getById>[0])
      .pipe(
        Effect.map(Option.getOrUndefined),
        Effect.orElseSucceed(() => undefined),
      );
    return proj?.workspaceRoot ?? null;
  });

  /** `gh api` with one REST call; its output after `--jq`, or the error it printed. */
  const ghApi = Effect.fn("t4.T4RunWatch.ghApi")(function* (
    path: string,
    jq: string,
    repository: string | null,
    cwd: string | null,
  ) {
    const effectiveCwd = yield* resolveLocalGhCwd(cwd);
    const result = yield* processes
      .run({
        command: "gh",
        args: ["api", `repos/${repository ?? "{owner}/{repo}"}/${path}`, "--jq", jq],
        ...(effectiveCwd === null ? {} : { cwd: effectiveCwd }),
        timeout: "30 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.mapError((cause) => new T4RunWatchError({ message: String(cause) })));
    if (result.timedOut || result.code !== 0) {
      const message =
        (result.stderr || result.stdout).trim().slice(0, 400) || `gh api ${path} failed`;
      yield* noteRateLimit(message);
      return yield* new T4RunWatchError({ message });
    }
    return result.stdout;
  });

  /** A finished run's failed and cancelled jobs (its latest attempt). */
  const jobsOf = Effect.fn("t4.T4RunWatch.jobsOf")(function* (
    runId: string,
    repository: string | null,
    cwd: string | null,
  ) {
    const jobs = yield* ghApi(
      `actions/runs/${runId}/jobs?per_page=100`,
      "[.jobs[] | {name, conclusion}]",
      repository,
      cwd,
    ).pipe(Effect.flatMap((text) => decodeJobs(text).pipe(Effect.mapError(() => noJobs))));
    return {
      failedJobs: jobs
        .filter((job) => FAILED.has(job.conclusion ?? ""))
        .map((job) => job.name ?? "job"),
      cancelledJobs: jobs
        .filter((job) => job.conclusion === "cancelled")
        .map((job) => job.name ?? "job"),
    };
  });

  /** A run, with its failed and cancelled jobs once it finished other than green. */
  const view = Effect.fn("t4.T4RunWatch.view")(function* (
    runId: string,
    repository: string | null,
    cwd: string | null,
  ) {
    const run = yield* ghApi(`actions/runs/${runId}`, RUN_FIELDS, repository, cwd).pipe(
      Effect.flatMap((text) => decodeApiRun(text).pipe(Effect.mapError(() => noRun))),
      // As `gh run view --json name` did: the run's own name stands for its workflow's here.
      Effect.map((run) => runItem(run)),
    );
    const jobs =
      run.status === "completed" && run.conclusion !== "success"
        ? yield* jobsOf(runId, repository, cwd)
        : { failedJobs: [], cancelledJobs: [] };
    return {
      key: runKey(run),
      name: run.name ?? "",
      title: run.displayTitle ?? "",
      branch: run.headBranch ?? "",
      url: run.url ?? "",
      status: run.status ?? "",
      conclusion: run.conclusion ?? "",
      ...jobs,
    } satisfies WorkflowRun;
  });

  const loadCommits = readList(COMMIT_META_KEY).pipe(
    Effect.flatMap((text) =>
      text === undefined
        ? Effect.succeed<ReadonlyArray<CommitWatch>>([])
        : decodeCommitWatches(text).pipe(Effect.catch(unreadable)),
    ),
  );
  const saveCommits = (list: ReadonlyArray<CommitWatch>) =>
    saveList(COMMIT_META_KEY, encodeCommitWatches(list));

  const workflowNames = new Map<
    string,
    { readonly at: number; readonly names: ReadonlyMap<number, string> }
  >();
  /** The names of the runs' workflows, read once in a while per repo (what `gh run list` re-read every time). */
  const namesFor = Effect.fn("t4.T4RunWatch.namesFor")(function* (
    runs: ReadonlyArray<typeof ApiRun.Type>,
    repository: string | null,
    cwd: string | null,
  ) {
    const key = runs.find((run) => run.repository)?.repository ?? repository ?? cwd ?? "";
    const cached = workflowNames.get(key);
    const now = yield* Clock.currentTimeMillis;
    const known = runs.every(
      (run) => run.workflow_id == null || cached?.names.has(run.workflow_id),
    );
    if (
      cached !== undefined &&
      now - cached.at < (known ? WORKFLOW_NAMES_MS : WORKFLOW_NAMES_RETRY_MS)
    ) {
      return cached.names;
    }
    if (runs.length === 0) return cached?.names;
    const names = yield* ghApi(
      "actions/workflows?per_page=100",
      "[.workflows[] | {id, name}]",
      repository,
      cwd,
    ).pipe(
      Effect.flatMap((text) => decodeWorkflows(text).pipe(Effect.mapError(() => noRuns))),
      Effect.map((list) => new Map(list.map((w) => [w.id, w.name] as const))),
      // Stale names beat none; with none, the lookup fails like `gh run list` did.
      Effect.catch((error) => (cached ? Effect.succeed(cached.names) : Effect.fail(error))),
    );
    if (names !== cached?.names) workflowNames.set(key, { at: now, names });
    return names;
  });

  /** The runs for a commit, or (no commit) the latest dispatched ones. */
  const listRuns = (commit: string | null, repository: string | null, cwd: string | null) =>
    ghApi(
      commit
        ? `actions/runs?head_sha=${commit}&per_page=50`
        : "actions/runs?event=workflow_dispatch&per_page=100",
      `[.workflow_runs[] | ${RUN_FIELDS}]`,
      repository,
      cwd,
    ).pipe(
      Effect.flatMap((text) => decodeApiRuns(text).pipe(Effect.mapError(() => noRuns))),
      Effect.flatMap((runs) =>
        namesFor(runs, repository, cwd).pipe(
          Effect.map((names) => runs.map((run) => runItem(run, names))),
        ),
      ),
    );

  const headRuns = (commit: string, repository: string | null, cwd: string | null) =>
    listRuns(commit, repository, cwd).pipe(
      Effect.map((runs) =>
        runs.filter(
          (run) => !isProductionRun(run) || !deployedSha(run) || deployedSha(run) === commit,
        ),
      ),
    );
  const sameRepo = (
    a: Pick<CommitWatch, "repository" | "cwd">,
    b: Pick<CommitWatch, "repository" | "cwd">,
  ) => a.repository === b.repository && (a.repository !== null || a.cwd === b.cwd);
  const sameWatch = (
    a: CommitWatch,
    b: Pick<CommitWatch, "commit" | "threadId" | "repository" | "cwd">,
  ) => a.threadId === b.threadId && a.commit === b.commit && sameRepo(a, b);

  /** Verify a commit exists on GitHub and return its full 40-character SHA. */
  const verifyCommitOnGitHub = Effect.fn("t4.T4RunWatch.verifyCommitOnGitHub")(function* (
    commit: string,
    repository: string | null,
    cwd: string | null,
  ) {
    const effectiveCwd = yield* resolveLocalGhCwd(cwd);
    const result = yield* processes
      .run({
        command: "gh",
        args: ["api", `repos/${repository ?? "{owner}/{repo}"}/commits/${commit}`, "--jq", ".sha"],
        ...(effectiveCwd === null ? {} : { cwd: effectiveCwd }),
        timeout: "30 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.mapError((cause) => new T4RunWatchError({ message: String(cause) })));
    const sha = result.stdout.trim();
    if (result.timedOut || result.code !== 0 || !FULL_SHA.test(sha)) {
      const why = (result.stderr || result.stdout).trim().slice(0, 300);
      const notFound = /\b(?:404|422|Not Found|No commit found)\b/i.test(why);
      return yield* new T4RunWatchError({
        message: notFound
          ? `GitHub found no commit ${commit}${repository ? ` in ${repository}` : ""}${why ? ` (${why})` : ""}. Push the commit first, pass the pushed/merge commit SHA, or pass \`repository\` if watching another repo.`
          : `GitHub could not verify commit ${commit}${why ? ` (${why})` : ""}`,
      });
    }
    return sha.toLowerCase();
  });

  const watchCommit: T4RunWatchShape["watchCommit"] = Effect.fn("t4.T4RunWatch.watchCommit")(
    function* (given: Parameters<T4RunWatchShape["watchCommit"]>[0]) {
      // t4 fork (AI-561): verify short SHAs immediately; for 40-char SHAs, check runs first and
      // verify commit existence on GitHub whenever zero runs exist so unpushed SHAs fail fast.
      let sha: string;
      let runs: ReadonlyArray<RunItem>;
      if (FULL_SHA.test(given.commit)) {
        sha = given.commit.toLowerCase();
        runs = yield* headRuns(sha, given.repository, given.cwd);
        if (runs.length === 0) {
          sha = yield* verifyCommitOnGitHub(sha, given.repository, given.cwd);
        }
      } else {
        sha = yield* verifyCommitOnGitHub(given.commit, given.repository, given.cwd);
        runs = yield* headRuns(sha, given.repository, given.cwd);
      }
      const input = { ...given, commit: sha };
      const now = yield* Clock.currentTimeMillis;
      yield* lock.withPermits(1)(
        Effect.gen(function* () {
          const list = yield* loadCommits;
          const previous = list.find((w) => sameWatch(w, input));
          const reported =
            previous?.reported ?? runs.filter((run) => run.status === "completed").map(runKey);
          const { nextCheckAt: _checkedLater, ...kept } = previous ?? {};
          yield* saveCommits([
            ...list.filter((w) => !sameWatch(w, input)),
            { ...kept, ...input, since: previous?.since ?? now, reported, lastActivity: now },
          ]);
        }),
      );
      return {
        commit: input.commit,
        runs: runs.map((run) => ({
          runId: String(run.databaseId),
          name: run.displayTitle || run.name || run.workflowName || "run",
          status: run.status === "completed" ? run.conclusion || "completed" : run.status || "",
        })),
      };
    },
  );

  const sweepCommits = Effect.gen(function* () {
    const list = yield* loadCommits;
    if (list.length === 0) return;
    const now = yield* Clock.currentTimeMillis;
    const next: Array<CommitWatch> = [];
    // One lookup per repo (dispatched runs) and per commit each sweep, however many watches share it.
    const dispatches = new Map<string, ReadonlyArray<RunItem> | null>();
    const heads = new Map<string, ReadonlyArray<RunItem> | null>();
    const jobs = new Map<
      string,
      { failedJobs: Array<string>; cancelledJobs: Array<string> } | null
    >();
    for (const w of list) {
      const expired = now - w.since > MAX_AGE_MS;
      const hardExpired = now - w.since > HARD_MAX_AGE_MS;
      // Already expired with finished runs held: retry delivery without re-polling GitHub (AI-470).
      if (expired && (w.held?.length ?? 0) > 0) {
        const accepted = yield* post(
          w,
          [
            `WORKFLOW RUNS finished for commit ${w.commit.slice(0, 10)}:`,
            ...(w.held ?? []),
            (w.quietRuns ?? 0) > 0 ? `(${w.quietRuns} more skipped or cancelled.)` : null,
            "The watch ended after six hours. Check unfinished runs before continuing.",
            w.note ? `Your note: ${w.note}` : null,
          ]
            .filter((line) => line !== null)
            .join("\n"),
          w.reported.join(","),
        );
        if (!accepted && !hardExpired) next.push(w);
        continue;
      }
      if (now < (yield* Ref.get(rateLimitedUntil))) {
        if (!hardExpired) next.push(w);
        continue;
      }
      if (!expired && (w.nextCheckAt ?? 0) > now) {
        next.push(w);
        continue;
      }
      const headKey = `${w.repository ?? w.cwd ?? ""}:${w.commit}`;
      if (!heads.has(headKey)) {
        heads.set(
          headKey,
          yield* headRuns(w.commit, w.repository, w.cwd).pipe(Effect.orElseSucceed(() => null)),
        );
      }
      const head = heads.get(headKey) ?? null;
      // Watches from different worktrees of one repo share its lookup (AI-544).
      const repo = head?.find((run) => run.repository)?.repository ?? w.repository ?? w.cwd ?? "";
      if (head && !dispatches.has(repo)) {
        const recent = yield* listRuns(null, w.repository, w.cwd).pipe(
          Effect.orElseSucceed(() => null),
        );
        dispatches.set(repo, recent?.filter(isProductionRun) ?? null);
      }
      const dispatched = dispatches.get(repo);
      if (!head) {
        if (!expired) {
          next.push(w);
        } else {
          const accepted = yield* post(
            w,
            `The watch on every run for commit ${w.commit.slice(0, 10)} ended after six hours: GitHub's run list for it could not be read. Check it with \`ci runs\` and watch again if it should still be followed.`,
            "unreadable",
          );
          if (!accepted && !hardExpired) next.push(w);
        }
        continue;
      }
      const matching = dispatched?.filter((run) => deployedSha(run) === w.commit) ?? [];
      const runs = [...new Map([...head, ...matching].map((run) => [runKey(run), run])).values()];
      const hasBackend = runs.some(
        (run) =>
          isProductionRun(run) && /^automatic-backend-production:/.test(run.displayTitle ?? ""),
      );
      const backendPending =
        !hasBackend &&
        (w.backendPending ||
          runs.some(
            (run) =>
              isProductionRun(run) &&
              /^automatic-(dashboard|panda|frontend)-production:/.test(run.displayTitle ?? ""),
          ));
      const finished = runs.filter(
        (run) => run.status === "completed" && !w.reported.includes(runKey(run)),
      );
      const running = runs.filter((run) => run.status !== "completed");
      // The thread hears of these from its own watch on the run, with its note: not again from
      // here (AI-910). Read after GitHub's list, so a run watched meanwhile counts.
      const asked = new Set(
        (yield* load).filter((run) => run.threadId === w.threadId).map((run) => run.runId),
      );
      const own = runs.filter(
        (run) =>
          run.status === "completed" &&
          (asked.has(String(run.databaseId)) || w.told?.includes(runKey(run))),
      );
      // Every minute while a run is going (or none has started in the watch's first minutes);
      // otherwise the watch only waits for a later run, so every 5 minutes (AI-544).
      const nextCheckAt =
        running.length > 0 || (runs.length === 0 && now - w.since < IDLE_CHECK_MS)
          ? undefined
          : now + IDLE_CHECK_MS - SWEEP_SLACK_MS;
      let lastActivity = w.lastActivity;
      // One may have been held here just before its own watch was saved.
      const held = (w.held ?? []).filter(
        (line) => !own.some((run) => line.includes(` ${runLabel(run)} `)),
      );
      let quietRuns = w.quietRuns ?? 0;
      let failed = false;
      let cancelled = false;
      // A newer commit this thread watches in the same checkout replaced this one.
      const replaced = list.some(
        (other) =>
          other.threadId === w.threadId &&
          other.commit !== w.commit &&
          other.since > w.since &&
          other.repository === w.repository &&
          other.cwd === w.cwd,
      );
      if (finished.length > 0) lastActivity = now;
      for (const run of finished) {
        if (own.includes(run)) continue;
        const conclusion = run.conclusion || "completed";
        if (QUIET.has(conclusion) || (conclusion === "cancelled" && replaced)) {
          quietRuns += 1;
          continue;
        }
        const jobsKey = `${repo}:${runKey(run)}`;
        if (conclusion !== "success" && !jobs.has(jobsKey)) {
          jobs.set(
            jobsKey,
            yield* jobsOf(String(run.databaseId), w.repository, w.cwd).pipe(
              Effect.orElseSucceed(() => null),
            ),
          );
        }
        const detail = jobs.get(jobsKey) ?? null;
        // A cancelled run posts at once when a job in it failed (a PR gate);
        // otherwise it waits like a success for the stage to end.
        if (conclusion === "cancelled") {
          cancelled = true;
          if (detail !== null && detail.failedJobs.length > 0) failed = true;
        } else if (conclusion !== "success") failed = true;
        held.push(
          `- ${run.displayTitle || run.name || run.workflowName} ${runLabel(run)} ${conclusion}${jobsDetail(detail)} ${run.url ?? ""}`.trim(),
        );
      }
      const reported = [...w.reported, ...finished.map(runKey)];
      // The last run to end wakes the thread by its own watch; with others still going, their end does.
      let posted =
        w.posted === true || (running.length === 0 && finished.some((run) => own.includes(run)));
      // Post on a failure, or once nothing for the commit is running (a
      // stage of the release is over); hold everything in between.
      if (held.length > 0 && (failed || running.length === 0 || expired)) {
        const accepted = yield* post(
          w,
          [
            `WORKFLOW RUNS finished for commit ${w.commit.slice(0, 10)}:`,
            ...held,
            quietRuns > 0 ? `(${quietRuns} more skipped or cancelled.)` : null,
            cancelled ? CANCELLED_NOTE : null,
            expired
              ? "The watch ended after six hours. Check unfinished runs before continuing."
              : running.length > 0
                ? `Still running: ${running.map((run) => `${run.displayTitle || run.name} #${run.databaseId}`).join("; ")} - you will be woken when they finish or one fails.`
                : backendPending
                  ? "The backend deployment is still watched."
                  : "Nothing else is running for this commit; a run it triggers later is still watched for 20 minutes.",
            w.note ? `Your note: ${w.note}` : null,
          ]
            .filter((line) => line !== null)
            .join("\n"),
          reported.join(","),
        );
        if (!accepted) {
          if (!hardExpired) {
            next.push({
              ...w,
              reported,
              held,
              quietRuns,
              lastActivity,
              backendPending: !!backendPending,
              nextCheckAt,
            });
          }
          continue;
        }
        posted = true;
        held.length = 0;
        quietRuns = 0;
      }
      // Every run skipped and nothing posted yet: the thread still waits on
      // this watch, so say so rather than end without a word (AI-148). Not for
      // a commit a newer push replaced - that watch wakes the thread.
      if (!posted && !replaced && held.length === 0 && quietRuns > 0 && running.length === 0) {
        const accepted = yield* post(
          w,
          [
            `WORKFLOW RUNS finished for commit ${w.commit.slice(0, 10)}: ${quietRuns} skipped or cancelled, ${own.length > 0 ? "no other" : "none"} passed or failed.`,
            `${own.length > 0 ? "Nothing else is running" : "Nothing ran to completion"} for this commit; \`ci\` shows the runs. A run it triggers later is still watched for 20 minutes.`,
            w.note ? `Your note: ${w.note}` : null,
          ]
            .filter((line) => line !== null)
            .join("\n"),
          "skipped:" + reported.join(","),
        );
        if (!accepted) {
          if (!hardExpired) next.push({ ...w, reported, quietRuns, lastActivity, nextCheckAt });
          continue;
        }
        posted = true;
        quietRuns = 0;
      }
      const quiet =
        running.length === 0 &&
        !backendPending &&
        dispatched !== null &&
        now - lastActivity > COMMIT_QUIET_MS;
      if (quiet || expired) {
        if (
          !replaced &&
          ((!posted && own.length === 0) ||
            (expired && (running.length || backendPending) && !finished.length))
        ) {
          const accepted = yield* post(
            w,
            [
              expired
                ? `The watch for ${w.commit.slice(0, 10)} ended after six hours. Check outstanding workflows before continuing.`
                : runs.length === 0
                  ? `No workflow run started for commit ${w.commit.slice(0, 10)} within 20 minutes, so the watch on it ended.`
                  : `The watch for ${w.commit.slice(0, 10)} ended after 20 quiet minutes. Only previously completed runs were found.`,
              "Check the deployed revision or watch the specific workflow run.",
              w.note ? `Your note: ${w.note}` : null,
            ]
              .filter(Boolean)
              .join("\n"),
            "timeout",
          );
          if (!accepted && !hardExpired) next.push(w);
        }
        continue;
      }
      next.push({
        ...w,
        backendPending: !!backendPending,
        reported,
        held,
        quietRuns,
        posted,
        lastActivity: running.length > 0 ? now : lastActivity,
        nextCheckAt,
      });
    }
    yield* lock.withPermits(1)(
      Effect.gen(function* () {
        // Keep watches added while this sweep ran.
        const latest = yield* loadCommits;
        yield* saveCommits(
          latest.flatMap((current) => {
            if (!list.some((w) => sameWatch(w, current) && w.lastActivity === current.lastActivity))
              return [current];
            const updated = next.find((w) => sameWatch(w, current));
            return updated ? [{ ...updated, told: current.told }] : [];
          }),
        );
      }),
    );
  });

  const watch: T4RunWatchShape["watch"] = Effect.fn("t4.T4RunWatch.watch")(function* (
    input: Parameters<T4RunWatchShape["watch"]>[0],
  ) {
    const run = yield* view(input.runId, input.repository, input.cwd);
    if (run.status === "completed") return { run, watching: false };
    const now = yield* Clock.currentTimeMillis;
    yield* lock.withPermits(1)(
      Effect.gen(function* () {
        const watches = yield* load;
        const others = watches.filter(
          (w) => !(w.threadId === input.threadId && w.runId === input.runId),
        );
        if (others.filter((w) => w.threadId === input.threadId).length >= MAX_PER_THREAD) {
          return yield* new T4RunWatchError({
            message: `this thread already watches ${MAX_PER_THREAD} runs`,
          });
        }
        yield* save([...others, { ...input, since: now, name: run.name, url: run.url }]);
      }),
    );
    return { run, watching: true };
  });

  // t4 fork: a release manager's wake carries its queue and debts, so it starts the turn without
  // reading them (AI-93); a finished run waits for a running turn instead of cutting its command.
  const ledger = Option.getOrUndefined(yield* Effect.serviceOption(T4Ledger.T4Ledger));
  const briefFor = (target: OrchestrationV2ThreadShell) =>
    ledger === undefined
      ? Effect.succeed("")
      : Effect.gen(function* () {
          // Fast check: 99% of workflow watches belong to non-RM threads and need no snapshot.
          const rms = yield* store.releaseManagers();
          const probeWorld: T4Ledger.T4World = {
            threads: [target],
            byId: new Map([[target.id, target]]),
            releaseManagers: new Set(rms.values()),
            open: [],
            live: [],
          };
          if (!ledger.isReleaseManager(probeWorld, target)) return "";
          const world = yield* ledger.world([target]);
          return yield* releaseManagerBriefFor(target, world);
        }).pipe(
          Effect.provideService(T4Store.T4Store, store),
          Effect.orElseSucceed(() => ""),
        );
  const post = Effect.fn("t4.T4RunWatch.post")(
    function* (w: Watch | CommitWatch, text: string, key: string) {
      const target = yield* threads.getThreadShell(ThreadId.make(w.threadId));
      if (!target || target.deletedAt !== null || isRetired(target)) return "gone";
      if (
        hasBlockingRuntimeRequest(target) ||
        stateOf(target, yield* Clock.currentTimeMillis) === "snoozed"
      )
        return false;
      const id = "commit" in w ? w.commit : w.runId;
      yield* delivery.deliver({
        target,
        text: (yield* briefFor(target)) + text,
        force: true,
        patient: true,
        deliveryKey: `workflow:${w.repository ?? w.cwd}:${id}:${w.since}:${key}`,
        createdBy: "system",
        creationSource: "server",
      });
      return "told";
    },
    Effect.orElseSucceed(() => false),
  );

  const sweepRuns = Effect.gen(function* () {
    const watches = yield* load;
    if (watches.length === 0) return;
    const now = yield* Clock.currentTimeMillis;
    const done = new Set<Watch>();
    const told = new Map<string, Array<string>>();
    for (const w of watches) {
      const hardExpired = now - w.since > HARD_MAX_AGE_MS;
      if (now < (yield* Ref.get(rateLimitedUntil))) {
        if (hardExpired) done.add(w);
        continue;
      }
      const run = yield* view(w.runId, w.repository, w.cwd).pipe(Effect.orElseSucceed(() => null));
      if (!run || run.status !== "completed") {
        if (now - w.since > MAX_AGE_MS) {
          const accepted = yield* post(
            w,
            `WORKFLOW RUN #${w.runId} did not finish within six hours. Check it with \`ci run ${w.runId}\` and watch again if needed.`,
            "timeout",
          );
          if (accepted || hardExpired) done.add(w);
        }
        continue;
      }
      const accepted = yield* post(w, finishedMessage(w, run), "complete");
      if (!accepted) {
        if (hardExpired) done.add(w);
        continue;
      }
      done.add(w);
      if (accepted === "told") told.set(w.threadId, [...(told.get(w.threadId) ?? []), run.key]);
      yield* Effect.logInfo("t4.workflow-run-finished", {
        threadId: w.threadId,
        runId: w.runId,
        conclusion: run.conclusion,
        watchedFor: DateTime.formatIso(DateTime.makeUnsafe(w.since)),
      });
    }
    if (done.size === 0) return;
    yield* lock.withPermits(1)(
      Effect.gen(function* () {
        // Before the run's watch goes, so a commit watch always finds one or the other.
        const commits = yield* loadCommits;
        if (commits.some((w) => told.has(w.threadId))) {
          yield* saveCommits(
            commits.map((w) => {
              const keys = told.get(w.threadId);
              return keys ? { ...w, told: [...new Set([...(w.told ?? []), ...keys])] } : w;
            }),
          );
        }
        const latest = yield* load;
        yield* save(
          latest.filter(
            (w) =>
              ![...done].some(
                (d) => d.threadId === w.threadId && d.runId === w.runId && d.since === w.since,
              ),
          ),
        );
      }),
    );
  });

  // The runs first: a thread reads the run it asked for before its commit's list.
  const sweep: T4RunWatchShape["sweep"] = Effect.all(
    [
      sweepRuns.pipe(Effect.ignoreCause({ log: true })),
      sweepCommits.pipe(Effect.ignoreCause({ log: true })),
    ],
    { discard: true },
  );

  const watchingThreads = Effect.all([load, loadCommits]).pipe(
    Effect.map(
      ([watches, commits]) =>
        new Set([...watches, ...commits].map((w) => w.threadId)) as ReadonlySet<string>,
    ),
  );

  const watches = Effect.all([load, loadCommits]).pipe(
    Effect.map(([list, commits]) => [
      ...list.map((w) => ({
        threadId: w.threadId,
        runId: w.runId,
        name: w.name ?? null,
        url: w.url ?? null,
        since: DateTime.formatIso(DateTime.makeUnsafe(w.since)),
      })),
      ...commits.map((w) => ({
        threadId: w.threadId,
        runId: `commit ${w.commit.slice(0, 10)}`,
        name: `every run for commit ${w.commit.slice(0, 10)}`,
        url: null,
        since: DateTime.formatIso(DateTime.makeUnsafe(w.since)),
      })),
    ]),
  );

  return T4RunWatch.of({ watch, watchCommit, sweep, watchingThreads, watches });
});

export const layer = Layer.effect(T4RunWatch, make);
