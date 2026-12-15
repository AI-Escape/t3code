/**
 * t4 fork: wake a thread when a GitHub Actions run finishes, so agents end their turn instead of
 * blocking in `gh run watch` (a message to a running Codex turn lands only after the call returns).
 * Each watched run is checked every 30 s and one message posted when it completes. Watches live in
 * t4_meta (a handful at a time); one older than six hours is dropped with a note.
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
import * as ProcessRunner from "../processRunner.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import { deployedSha, isProductionRun } from "./T4ReleaseWatch.ts";
import { hasBlockingRuntimeRequest, isRetired, stateOf } from "./T4Threads.ts";
import * as T4Releases from "./T4Releases.ts";
import * as T4Store from "./T4Store.ts";

const META_KEY = "workflow-run-watches";
const MAX_AGE_MS = 6 * 3600_000;
/** Hard ceiling past MAX_AGE_MS so an undeliverable watch never polls GitHub forever (AI-470). */
const HARD_MAX_AGE_MS = 8 * 3600_000;
const RATE_LIMIT_BACKOFF_MS = 5 * 60_000;
const MAX_PER_THREAD = 10;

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
  backendPending: Schema.optional(Schema.Boolean),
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

const RunListItem = Schema.Struct({
  databaseId: Schema.Number,
  headSha: Schema.optional(Schema.String),
  event: Schema.optional(Schema.String),
  name: Schema.optional(Schema.String),
  workflowName: Schema.optional(Schema.String),
  displayTitle: Schema.optional(Schema.String),
  status: Schema.optional(Schema.String),
  conclusion: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
  attempt: Schema.optional(Schema.Number),
});
const decodeRunList = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Array(RunListItem)));

/**
 * A run's key in a commit watch's `reported`: a re-run keeps its run id and
 * counts up `attempt`, so each attempt is its own finish (AI-103). The first
 * attempt keeps the bare id, which is what watches stored before this.
 */
const runKey = (run: { readonly databaseId: number; readonly attempt?: number | undefined }) =>
  run.attempt !== undefined && run.attempt > 1
    ? `${run.databaseId}#${run.attempt}`
    : String(run.databaseId);

export interface WorkflowRun {
  readonly name: string;
  readonly title: string;
  readonly branch: string;
  readonly headSha: string;
  readonly url: string;
  readonly status: string;
  readonly conclusion: string;
  readonly failedJobs: ReadonlyArray<string>;
  readonly cancelledJobs: ReadonlyArray<string>;
}

const RunView = Schema.Struct({
  event: Schema.optional(Schema.String),
  name: Schema.optional(Schema.String),
  displayTitle: Schema.optional(Schema.String),
  headBranch: Schema.optional(Schema.String),
  headSha: Schema.optional(Schema.String),
  url: Schema.optional(Schema.String),
  status: Schema.optional(Schema.String),
  conclusion: Schema.optional(Schema.String),
  jobs: Schema.optional(
    Schema.Array(
      Schema.Struct({
        name: Schema.optional(Schema.String),
        conclusion: Schema.optional(Schema.String),
      }),
    ),
  ),
});
const decodeRunView = Schema.decodeUnknownEffect(Schema.fromJsonString(RunView));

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
const jobsDetail = (run: WorkflowRun | null) => {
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
}) {}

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
  /** The threads with at least one run watched. */
  readonly watchingThreads: Effect.Effect<ReadonlySet<string>>;
  /** Every watched run, for the dashboard: a thread waiting on one is working. */
  readonly watches: Effect.Effect<
    ReadonlyArray<{
      readonly threadId: string;
      readonly runId: string;
      readonly name: string | null;
      readonly url: string | null;
      readonly since: string;
    }>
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

  const load = store.meta(META_KEY).pipe(
    Effect.flatMap((text) => (text === undefined ? Effect.succeed([]) : decodeWatches(text))),
    Effect.orElseSucceed((): ReadonlyArray<Watch> => []),
  );
  const save = (watches: ReadonlyArray<Watch>) =>
    encodeWatches(watches).pipe(
      Effect.flatMap((text) => store.setMeta(META_KEY, text)),
      Effect.ignore,
    );

  const view = Effect.fn("t4.T4RunWatch.view")(function* (
    runId: string,
    repository: string | null,
    cwd: string | null,
  ) {
    const result = yield* processes
      .run({
        command: "gh",
        args: [
          "run",
          "view",
          runId,
          ...(repository === null ? [] : ["--repo", repository]),
          "--json",
          "name,displayTitle,headBranch,headSha,url,status,conclusion,jobs,event",
        ],
        ...(cwd === null ? {} : { cwd }),
        timeout: "30 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.mapError((cause) => new T4RunWatchError({ message: String(cause) })));
    if (result.timedOut || result.code !== 0) {
      const message = (result.stderr || result.stdout).trim().slice(0, 400) || "gh run view failed";
      yield* noteRateLimit(message);
      return yield* new T4RunWatchError({ message });
    }
    const run = yield* decodeRunView(result.stdout).pipe(
      Effect.mapError(() => new T4RunWatchError({ message: "gh run view returned no run" })),
    );
    const deployment = { ...run, workflowName: run.name };
    return {
      name: run.name ?? "",
      title: run.displayTitle ?? "",
      branch: run.headBranch ?? "",
      headSha: isProductionRun(deployment) ? deployedSha(deployment) : (run.headSha ?? ""),
      url: run.url ?? "",
      status: run.status ?? "",
      conclusion: run.conclusion ?? "",
      failedJobs: (run.jobs ?? [])
        .filter((job) => FAILED.has(job.conclusion ?? ""))
        .map((job) => job.name ?? "job"),
      cancelledJobs: (run.jobs ?? [])
        .filter((job) => job.conclusion === "cancelled")
        .map((job) => job.name ?? "job"),
    } satisfies WorkflowRun;
  });

  const loadCommits = store.meta(COMMIT_META_KEY).pipe(
    Effect.flatMap((text) => (text === undefined ? Effect.succeed([]) : decodeCommitWatches(text))),
    Effect.orElseSucceed((): ReadonlyArray<CommitWatch> => []),
  );
  const saveCommits = (list: ReadonlyArray<CommitWatch>) =>
    encodeCommitWatches(list).pipe(
      Effect.flatMap((text) => store.setMeta(COMMIT_META_KEY, text)),
      Effect.ignore,
    );

  const listRuns = Effect.fn("t4.T4RunWatch.listRuns")(function* (
    commit: string | null,
    repository: string | null,
    cwd: string | null,
  ) {
    const result = yield* processes
      .run({
        command: "gh",
        args: [
          "run",
          "list",
          ...(commit ? ["--commit", commit] : ["--event", "workflow_dispatch"]),
          ...(repository === null ? [] : ["--repo", repository]),
          "--limit",
          commit ? "50" : "100",
          "--json",
          "databaseId,name,workflowName,displayTitle,status,conclusion,url,attempt,headSha,event",
        ],
        ...(cwd === null ? {} : { cwd }),
        timeout: "30 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.mapError((cause) => new T4RunWatchError({ message: String(cause) })));
    if (result.timedOut || result.code !== 0) {
      const message = (result.stderr || result.stdout).trim().slice(0, 400) || "gh run list failed";
      yield* noteRateLimit(message);
      return yield* new T4RunWatchError({ message });
    }
    return yield* decodeRunList(result.stdout).pipe(
      Effect.mapError(() => new T4RunWatchError({ message: "gh run list returned no runs" })),
    );
  });

  const headRuns = (commit: string, repository: string | null, cwd: string | null) =>
    listRuns(commit, repository, cwd).pipe(
      Effect.map((runs) =>
        runs.filter(
          (run) => !isProductionRun(run) || !deployedSha(run) || deployedSha(run) === commit,
        ),
      ),
    );
  type RunItem = typeof RunListItem.Type;
  const sameRepo = (
    a: Pick<CommitWatch, "repository" | "cwd">,
    b: Pick<CommitWatch, "repository" | "cwd">,
  ) => a.repository === b.repository && (a.repository !== null || a.cwd === b.cwd);
  const sameWatch = (
    a: CommitWatch,
    b: Pick<CommitWatch, "commit" | "threadId" | "repository" | "cwd">,
  ) => a.threadId === b.threadId && a.commit === b.commit && sameRepo(a, b);

  /** The full SHA for a short one (or a ref), from GitHub. */
  const fullSha = Effect.fn("t4.T4RunWatch.fullSha")(function* (
    commit: string,
    repository: string | null,
    cwd: string | null,
  ) {
    if (FULL_SHA.test(commit)) return commit.toLowerCase();
    const result = yield* processes
      .run({
        command: "gh",
        args: ["api", `repos/${repository ?? "{owner}/{repo}"}/commits/${commit}`, "--jq", ".sha"],
        ...(cwd === null ? {} : { cwd }),
        timeout: "30 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.mapError((cause) => new T4RunWatchError({ message: String(cause) })));
    const sha = result.stdout.trim();
    if (result.timedOut || result.code !== 0 || !FULL_SHA.test(sha)) {
      const why = (result.stderr || result.stdout).trim().slice(0, 300);
      return yield* new T4RunWatchError({
        message: `GitHub found no commit ${commit}${why ? ` (${why})` : ""}; pass the full 40-character SHA`,
      });
    }
    return sha.toLowerCase();
  });

  const watchCommit: T4RunWatchShape["watchCommit"] = Effect.fn("t4.T4RunWatch.watchCommit")(
    function* (given: Parameters<T4RunWatchShape["watchCommit"]>[0]) {
      const input = {
        ...given,
        commit: yield* fullSha(given.commit, given.repository, given.cwd),
      };
      const runs = yield* headRuns(input.commit, input.repository, input.cwd);
      const now = yield* Clock.currentTimeMillis;
      yield* lock.withPermits(1)(
        Effect.gen(function* () {
          const list = yield* loadCommits;
          const previous = list.find((w) => sameWatch(w, input));
          const reported =
            previous?.reported ?? runs.filter((run) => run.status === "completed").map(runKey);
          yield* saveCommits([
            ...list.filter((w) => !sameWatch(w, input)),
            { ...previous, ...input, since: previous?.since ?? now, reported, lastActivity: now },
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
    const dispatches = new Map<string, ReadonlyArray<RunItem> | null>();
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
      const repo = w.repository ?? w.cwd ?? "";
      const head = yield* headRuns(w.commit, w.repository, w.cwd).pipe(
        Effect.orElseSucceed(() => null),
      );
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
      let lastActivity = w.lastActivity;
      const held = [...(w.held ?? [])];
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
        const conclusion = run.conclusion || "completed";
        if (QUIET.has(conclusion) || (conclusion === "cancelled" && replaced)) {
          quietRuns += 1;
          continue;
        }
        const detail =
          conclusion === "success"
            ? null
            : yield* view(String(run.databaseId), w.repository, w.cwd).pipe(
                Effect.orElseSucceed(() => null),
              );
        // A cancelled run posts at once when a job in it failed (a PR gate);
        // otherwise it waits like a success for the stage to end.
        if (conclusion === "cancelled") {
          cancelled = true;
          if (detail !== null && detail.failedJobs.length > 0) failed = true;
        } else if (conclusion !== "success") failed = true;
        held.push(
          `- ${run.displayTitle || run.name || run.workflowName} #${run.databaseId}${run.attempt !== undefined && run.attempt > 1 ? ` (re-run, attempt ${run.attempt})` : ""}: ${conclusion}${jobsDetail(detail)} ${run.url ?? ""}`.trim(),
        );
      }
      const reported = [...w.reported, ...finished.map(runKey)];
      let posted = w.posted ?? false;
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
            `WORKFLOW RUNS finished for commit ${w.commit.slice(0, 10)}: ${quietRuns} skipped or cancelled, none passed or failed.`,
            "Nothing ran to completion for this commit; `ci` shows the runs. A run it triggers later is still watched for 20 minutes.",
            w.note ? `Your note: ${w.note}` : null,
          ]
            .filter((line) => line !== null)
            .join("\n"),
          "skipped:" + reported.join(","),
        );
        if (!accepted) {
          if (!hardExpired) next.push({ ...w, reported, quietRuns, lastActivity });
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
          (!posted || (expired && (running.length || backendPending) && !finished.length))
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
            return updated ? [updated] : [];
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
    // Already followed by this thread's watch on the run's commit: a second
    // watch only posts the same finish twice (46 duplicates on 2026-10-30).
    const commits = yield* loadCommits;
    if (
      run.headSha !== "" &&
      commits.some(
        (w) =>
          w.threadId === input.threadId &&
          sameRepo(w, input) &&
          (run.headSha.startsWith(w.commit) || w.commit.startsWith(run.headSha)),
      )
    ) {
      return { run, watching: true };
    }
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
      : ledger.world().pipe(
          Effect.flatMap((world) =>
            ledger.isReleaseManager(world, target)
              ? T4Releases.releaseManagerBriefFor(target, world)
              : Effect.succeed(""),
          ),
          Effect.provideService(T4Store.T4Store, store),
          Effect.orElseSucceed(() => ""),
        );
  const post = Effect.fn("t4.T4RunWatch.post")(
    function* (w: Watch | CommitWatch, text: string, key: string) {
      const target = yield* threads.getThreadShell(ThreadId.make(w.threadId));
      if (!target || target.deletedAt !== null || isRetired(target)) return true;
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
      return true;
    },
    Effect.orElseSucceed(() => false),
  );

  const sweep: T4RunWatchShape["sweep"] = Effect.gen(function* () {
    yield* sweepCommits.pipe(Effect.ignoreCause({ log: true }));
    const watches = yield* load;
    if (watches.length === 0) return;
    const now = yield* Clock.currentTimeMillis;
    const done = new Set<Watch>();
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
      if (!(yield* post(w, finishedMessage(w, run), "complete"))) {
        if (hardExpired) done.add(w);
        continue;
      }
      done.add(w);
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
  }).pipe(Effect.ignoreCause({ log: true }));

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
