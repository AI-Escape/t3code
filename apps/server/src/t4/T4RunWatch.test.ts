import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId, type OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

/** Test runs name a short commit; GitHub knows it by this full SHA. */
const full = (commit: string) => commit.padEnd(40, "0");

/** Workflow ids by name, as GitHub numbers them. */
const workflowIds = new Map<string, number>();
const workflowId = (name: string) =>
  workflowIds.get(name) ?? workflowIds.set(name, workflowIds.size + 1).get(name)!;

/**
 * A test run as GitHub's REST API names its fields (`gh api ... --jq`). Dispatched runs carry a
 * `run-name`, which GitHub reports as the run's `name` (usa-rs's trains).
 */
const apiRun = (id: string, r: Record<string, unknown>) => ({
  id: Number(id),
  name:
    (r.event === "workflow_dispatch" ? r.displayTitle : undefined) ??
    r.name ??
    r.workflowName ??
    null,
  workflow_id: workflowId(String(r.workflowName ?? r.name ?? "CI")),
  display_title: r.displayTitle ?? null,
  head_branch: r.headBranch ?? null,
  head_sha: r.headSha ?? (r.commit === undefined ? null : full(String(r.commit))),
  event: r.event ?? "push",
  status: r.status ?? null,
  conclusion: r.conclusion || null,
  html_url: r.url ?? null,
  run_attempt: r.attempt ?? 1,
  repository: r.repository ?? "AI-Escape/usa-rs",
});

const harness = () => {
  const meta = new Map<string, string>();
  const delivered: Array<{ threadId: string; text: string }> = [];
  const runs = new Map<string, Record<string, unknown>>();
  const listed: Array<string> = [];
  const calls: Array<string> = [];
  const settled = new Set<string>();
  const pendingByThread = new Map<string, Record<string, unknown>>();
  const state = {
    listFails: false,
    listError: "failed to determine base repo",
    deliveryFailures: 0,
    storeFails: false,
    /** Runs just before GitHub answers with a commit's runs. */
    beforeList: () => {},
  };
  const layer = T4RunWatch.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(T4Store.T4Store)({
          meta: (key: string) =>
            Effect.suspend(() =>
              state.storeFails
                ? Effect.fail(new Error("database is locked") as never)
                : Effect.succeed(meta.get(key)),
            ),
          setMeta: (key: string, value: string) => Effect.sync(() => void meta.set(key, value)),
        }),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (input) =>
            Effect.gen(function* () {
              if (state.deliveryFailures > 0) {
                state.deliveryFailures--;
                return yield* new T4Delivery.T4DeliveryError({ message: "offline" });
              }
              delivered.push({ threadId: input.target.id, text: input.text });
              return { delivery: "started", how: "" } as never;
            }),
        }),
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: (id) =>
            Effect.succeed({
              id,
              deletedAt: null,
              archivedAt: null,
              settledOverride: null,
              settledAt: settled.has(id) ? "2026-11-10T00:00:00.000Z" : null,
              pendingRuntimeRequest: pendingByThread.get(id) ?? null,
            } as never),
        }),
        Layer.mock(ProcessRunner.ProcessRunner)({
          // Every lookup is one `gh api` call (AI-544); its `--jq` keeps GitHub's field names.
          run: (input) => {
            const reply = (stdout: string, stderr = "", code = 0) =>
              Effect.succeed({ stdout, stderr, code, timedOut: false } as never);
            const path = String(input.args[1]);
            calls.push(path);
            if (input.args[0] !== "api") return reply("", `unexpected gh ${input.args[0]}`, 1);
            if (path.includes("/commits/")) {
              const commit = path.split("/commits/")[1] ?? "";
              return commit === "0000000" || commit === full("deadbeef")
                ? reply("", `gh: No commit found for SHA: ${commit} (HTTP 422)`, 1)
                : reply(`${full(commit)}\n`);
            }
            const query = new URLSearchParams(path.split("?")[1] ?? "");
            if (path.includes("/actions/workflows?")) {
              if (state.listFails) return reply("", state.listError, 1);
              return reply(JSON.stringify([...workflowIds].map(([name, id]) => ({ id, name }))));
            }
            if (/\/actions\/runs\?/.test(path)) {
              const commit = query.get("head_sha");
              if (commit !== null) {
                listed.push(commit);
                state.beforeList();
              }
              if (state.listFails) return reply("", state.listError, 1);
              const list = [...runs.entries()]
                .filter(([, r]) =>
                  commit === null
                    ? r.event === query.get("event")
                    : full(String(r.commit)) === commit,
                )
                .map(([id, r]) => apiRun(id, r));
              return reply(JSON.stringify(list));
            }
            const [, id, jobs] = /\/actions\/runs\/(\d+)(\/jobs)?/.exec(path) ?? [];
            const run = runs.get(String(id));
            if (run === undefined) return reply("", "gh: Not Found (HTTP 404)", 1);
            return reply(JSON.stringify(jobs ? (run.jobs ?? []) : apiRun(String(id), run)));
          },
        }),
      ),
    ),
  );
  // One service for the whole test, as the server has: its workflow-name cache lives in memory.
  let built: Context.Context<T4RunWatch.T4RunWatch> | undefined;
  const use = <A, E>(f: (watch: T4RunWatch.T4RunWatchShape) => Effect.Effect<A, E>) =>
    Effect.gen(function* () {
      built ??= yield* Effect.scoped(Layer.build(layer));
      return yield* T4RunWatch.T4RunWatch.pipe(Effect.flatMap(f), Effect.provide(built));
    });
  /** Ends a run. */
  const end = (id: string, conclusion = "success") =>
    void runs.set(id, { ...runs.get(id), status: "completed", conclusion });
  /** Sweeps once a minute, as the job does. */
  const sweepFor = (minutes: number) =>
    Effect.gen(function* () {
      for (let minute = 0; minute < minutes; minute++) {
        yield* TestClock.adjust("1 minute");
        yield* use((w) => w.sweep);
      }
    });
  return {
    meta,
    delivered,
    runs,
    listed,
    calls,
    settled,
    pendingByThread,
    state,
    use,
    end,
    sweepFor,
  };
};

const input = { threadId: "t4-rm", repository: null, cwd: "/srv/Code/usa-rs", note: null };

describe("t4 watch_workflow_run", () => {
  it.effect("reports a finished run at once, watches a running one, and posts when it ends", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("1", { name: "Deploy", status: "completed", conclusion: "success", jobs: [] });
      h.runs.set("2", {
        name: "Production",
        headBranch: "main",
        url: "https://github.com/o/r/actions/runs/2",
        status: "in_progress",
        jobs: [],
      });

      const done = yield* h.use((w) => w.watch({ ...input, runId: "1" }));
      expect(done.watching).toBe(false);
      expect(h.meta.get("workflow-run-watches")).toBeUndefined();

      const watched = yield* h.use((w) => w.watch({ ...input, runId: "2", note: "notify owners" }));
      expect(watched.watching).toBe(true);

      yield* h.use((w) => w.sweep);
      expect(h.delivered).toEqual([]);

      h.runs.set("2", {
        ...h.runs.get("2"),
        status: "completed",
        conclusion: "failure",
        jobs: [
          { name: "build", conclusion: "success" },
          { name: "e2e", conclusion: "failure" },
        ],
      });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.threadId).toBe("t4-rm");
      expect(h.delivered[0]!.text).toContain(
        "WORKFLOW RUN finished: Production #2 on main - failure.",
      );
      expect(h.delivered[0]!.text).toContain("Failed jobs: e2e.");
      expect(h.delivered[0]!.text).toContain("Your note: notify owners");
      expect(JSON.parse(h.meta.get("workflow-run-watches")!)).toEqual([]);
    }),
  );

  it.effect("a list it can't read ends no watch (AI-837)", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("2", { name: "Production", status: "in_progress", jobs: [] });
      h.runs.set("3", { name: "Staging", status: "in_progress", jobs: [] });
      yield* h.use((w) => w.watch({ ...input, runId: "2" }));
      h.state.storeFails = true;
      const exit = yield* Effect.exit(h.use((w) => w.watch({ ...input, runId: "3" })));
      expect(Exit.isFailure(exit)).toBe(true);
      h.state.storeFails = false;
      expect((yield* h.use((w) => w.watches)).map((w) => w.runId)).toEqual(["2"]);
    }),
  );

  it.effect("refuses a run gh cannot read", () =>
    Effect.gen(function* () {
      const h = harness();
      const exit = yield* Effect.exit(h.use((w) => w.watch({ ...input, runId: "404" })));
      expect(Exit.isFailure(exit)).toBe(true);
    }),
  );

  it.effect(
    "follows every run for a commit, including one that starts after the first finishes",
    () =>
      Effect.gen(function* () {
        const h = harness();
        h.runs.set("10", {
          commit: "abc1234",
          name: "Staging train",
          displayTitle: "staging",
          status: "in_progress",
        });
        const { runs } = yield* h.use((w) => w.watchCommit({ ...input, commit: "abc1234" }));
        expect(runs).toHaveLength(1);

        h.runs.set("10", { ...h.runs.get("10"), status: "completed", conclusion: "success" });
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]!.text).toContain("staging #10: success");

        // The production deploy the staging train triggers starts afterwards. With nothing
        // running, GitHub is asked every 5 minutes, not every minute (AI-544).
        h.runs.set("11", {
          commit: "abc1234",
          name: "Production",
          displayTitle: "production",
          status: "in_progress",
        });
        const calls = h.calls.length;
        for (let minute = 1; minute <= 4; minute++) {
          yield* TestClock.adjust("1 minute");
          yield* h.use((w) => w.sweep);
        }
        expect(h.calls.length).toBe(calls);
        yield* TestClock.adjust("1 minute");
        yield* h.use((w) => w.sweep);
        expect(h.calls.length).toBe(calls + 2);
        expect(h.delivered).toHaveLength(1);
        h.runs.set("11", { ...h.runs.get("11"), status: "completed", conclusion: "success" });
        yield* h.use((w) => w.sweep);
        expect(h.delivered).toHaveLength(2);
        expect(h.delivered[1]!.text).toContain("production #11: success");
        expect(yield* h.use((w) => w.watchingThreads)).toEqual(new Set(["t4-rm"]));
      }),
  );

  it.effect("holds runs that finish while others still run, and posts a failure at once", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("20", { commit: "def5678", displayTitle: "staging", status: "in_progress" });
      h.runs.set("21", {
        commit: "def5678",
        displayTitle: "train decision",
        status: "in_progress",
      });
      h.runs.set("22", { commit: "def5678", displayTitle: "dashboard", status: "in_progress" });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "def5678" }));

      // A decision succeeds and another is cancelled while staging runs: no wake.
      // (Cancelled with no failed job waits for the stage like a success.)
      h.runs.set("21", { ...h.runs.get("21"), status: "completed", conclusion: "success" });
      h.runs.set("23", {
        commit: "def5678",
        displayTitle: "train decision",
        status: "completed",
        conclusion: "cancelled",
      });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toEqual([]);

      // A failure posts with what was held, while staging still runs.
      h.runs.set("22", {
        ...h.runs.get("22"),
        status: "completed",
        conclusion: "failure",
        jobs: [],
      });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("train decision #21: success");
      expect(h.delivered[0]!.text).toContain("dashboard #22: failure");
      expect(h.delivered[0]!.text).toContain("train decision #23: cancelled");
      expect(h.delivered[0]!.text).toContain("Still running: staging #20");

      h.runs.set("20", { ...h.runs.get("20"), status: "completed", conclusion: "success" });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).toContain("staging #20: success");
      expect(h.delivered[1]!.text).not.toContain("#21");
    }),
  );

  it.effect("posts a cancelled run at once when a job in it failed (AI-148)", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("50", {
        commit: "fff6666",
        displayTitle: "Keep each state's certificate",
        status: "in_progress",
        jobs: [],
      });
      yield* h.use((w) =>
        w.watchCommit({ ...input, threadId: "t4-owner", commit: "fff6666", note: "hand off" }),
      );
      // usa-rs USA-3143: a shard cancelled at its time limit, the PR gate failed.
      h.runs.set("50", {
        ...h.runs.get("50"),
        status: "completed",
        conclusion: "cancelled",
        jobs: [
          { name: "Tests (Shard 2/2)", conclusion: "success" },
          { name: "Tests (Shard 1/2)", conclusion: "cancelled" },
          { name: "PR Gate", conclusion: "failure" },
        ],
      });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.threadId).toBe("t4-owner");
      expect(h.delivered[0]!.text).toContain(
        "Keep each state's certificate #50: cancelled (failed: PR Gate; cancelled: Tests (Shard 1/2))",
      );
      expect(h.delivered[0]!.text).toContain("not green until it passes");
      expect(h.delivered[0]!.text).toContain("Your note: hand off");

      yield* TestClock.adjust("21 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(JSON.parse(h.meta.get("workflow-commit-watches")!)).toEqual([]);
    }),
  );

  it.effect("posts a cancelled run with no failed job once nothing else runs", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("51", { commit: "fff7777", displayTitle: "PR checks", status: "in_progress" });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "fff7777" }));
      h.runs.set("51", {
        ...h.runs.get("51"),
        status: "completed",
        conclusion: "cancelled",
        jobs: [{ name: "Tests", conclusion: "cancelled" }],
      });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("PR checks #51: cancelled (cancelled: Tests)");
    }),
  );

  it.effect("stays quiet about a run a newer push of the same thread cancelled", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("60", { commit: "aaa0001", displayTitle: "PR checks", status: "in_progress" });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "aaa0001" }));
      yield* TestClock.adjust("2 minutes");
      h.runs.set("61", { commit: "aaa0002", displayTitle: "PR checks", status: "in_progress" });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "aaa0002" }));
      h.runs.set("60", { ...h.runs.get("60"), status: "completed", conclusion: "cancelled" });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toEqual([]);

      h.runs.set("61", { ...h.runs.get("61"), status: "completed", conclusion: "success" });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("for commit aaa0002000");
      expect(h.delivered[0]!.text).toContain("PR checks #61: success");
    }),
  );

  it.effect("tells the thread when every run for the commit was skipped", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("70", { commit: "abc0070", displayTitle: "checks", status: "in_progress" });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "abc0070", note: "then hand off" }));
      h.runs.set("70", { ...h.runs.get("70"), status: "completed", conclusion: "skipped" });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain(
        "WORKFLOW RUNS finished for commit abc0070000: 1 skipped or cancelled, none passed or failed.",
      );
      expect(h.delivered[0]!.text).toContain("Your note: then hand off");

      // Said once; the watch then ends quietly.
      yield* h.use((w) => w.sweep);
      yield* TestClock.adjust("21 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(JSON.parse(h.meta.get("workflow-commit-watches")!)).toEqual([]);
    }),
  );

  it.effect("tells a run once when its commit is already watched", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("30", {
        commit: "aaa1111",
        headSha: full("aaa1111"),
        displayTitle: "staging",
        status: "in_progress",
        jobs: [],
      });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "aaa1111" }));
      const watched = yield* h.use((w) => w.watch({ ...input, runId: "30" }));
      expect(watched.watching).toBe(true);
      h.end("30");
      yield* h.sweepFor(30);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("WORKFLOW RUN finished: run #30 - success.");
      expect(yield* h.use((w) => w.watches)).toEqual([]);
    }),
  );

  it.effect("wakes the thread when a run it reported failed is re-run and finishes", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("40", {
        commit: "eee5555",
        headSha: full("eee5555"),
        displayTitle: "PR checks",
        status: "in_progress",
        attempt: 1,
        jobs: [],
      });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "eee5555" }));
      h.runs.set("40", {
        ...h.runs.get("40"),
        status: "completed",
        conclusion: "failure",
        jobs: [{ name: "Tests (Shard 1/2)", conclusion: "failure" }],
      });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("PR checks #40: failure");

      // `gh run rerun 40 --failed`: same run id, next attempt.
      h.runs.set("40", {
        ...h.runs.get("40"),
        status: "queued",
        conclusion: "",
        attempt: 2,
        jobs: [],
      });
      const watched = yield* h.use((w) => w.watch({ ...input, runId: "40", note: "merge it" }));
      expect(watched.watching).toBe(true);

      // Longer than the commit watch's quiet spell: a running re-run keeps it.
      yield* TestClock.adjust("30 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);

      h.end("40");
      yield* h.sweepFor(6);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).toContain("WORKFLOW RUN finished: run #40 - success.");
      expect(h.delivered[1]!.text).toContain("Your note: merge it");

      // Nobody asked for the next attempt by its id: the commit watch tells it.
      h.runs.set("40", { ...h.runs.get("40"), attempt: 3 });
      yield* h.sweepFor(6);
      expect(h.delivered).toHaveLength(3);
      expect(h.delivered[2]!.text).toContain("PR checks #40 (re-run, attempt 3): success");
    }),
  );

  it.effect("watches a short commit by its full SHA and refuses one GitHub can't find", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("40", { commit: "cbdc633e1", displayTitle: "tests", status: "in_progress" });
      const watched = yield* h.use((w) => w.watchCommit({ ...input, commit: "cbdc633e1" }));
      expect(watched.commit).toBe(full("cbdc633e1"));
      expect(watched.runs).toHaveLength(1);
      expect(h.listed).toEqual([full("cbdc633e1")]);
      expect(JSON.parse(h.meta.get("workflow-commit-watches")!)[0].commit).toBe(full("cbdc633e1"));

      const exit = yield* Effect.exit(h.use((w) => w.watchCommit({ ...input, commit: "0000000" })));
      expect(Exit.isFailure(exit)).toBe(true);
    }),
  );

  it.effect("tells the thread when no run ever starts for the commit", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* h.use((w) =>
        w.watchCommit({ ...input, commit: "bbb2222", note: "hand it to release" }),
      );
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toEqual([]);

      yield* TestClock.adjust("21 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("No workflow run started for commit bbb2222000");
      expect(h.delivered[0]!.text).toContain("Your note: hand it to release");
      expect(JSON.parse(h.meta.get("workflow-commit-watches")!)).toEqual([]);
    }),
  );

  it.effect("ends a watch GitHub can't read after six hours, quietly for a settled thread", () =>
    Effect.gen(function* () {
      const h = harness();
      yield* h.use((w) => w.watchCommit({ ...input, commit: "ccc3333" }));
      yield* h.use((w) => w.watchCommit({ ...input, threadId: "t4-done", commit: "ddd4444" }));
      h.settled.add("t4-done");
      h.state.listFails = true;

      yield* TestClock.adjust("5 hours");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toEqual([]);
      expect(JSON.parse(h.meta.get("workflow-commit-watches")!)).toHaveLength(2);

      yield* TestClock.adjust("2 hours");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.threadId).toBe("t4-rm");
      expect(h.delivered[0]!.text).toContain("ended after six hours");
      expect(JSON.parse(h.meta.get("workflow-commit-watches")!)).toEqual([]);
    }),
  );
});

describe("a run watched by its id beside its commit (AI-910)", () => {
  // usa-rs's release manager, Jan 1 2027: the check ended 15 minutes before the thread heard of it.
  const commit = full("b1ebe0552a");
  const other = full("e49d7ad3fe");
  const check = "53241100423";
  const deploy = "53233179602";
  const dispatched = { commit, headSha: commit, event: "workflow_dispatch", status: "in_progress" };
  const combinedCheck = {
    ...dispatched,
    workflowName: "Combined check",
    displayTitle: `Combined check on ${commit}`,
  };
  const backendDeploy = (ships: string) => ({
    ...dispatched,
    workflowName: "Build & Deploy backend (ECR → ECS)",
    displayTitle: `automatic-backend-production:${ships}:1:1`,
  });
  const note = "merge #8855";
  const watchCommit = (h: ReturnType<typeof harness>) =>
    h.use((w) => w.watchCommit({ ...input, commit, note: "verify production" }));
  const watchRun = (h: ReturnType<typeof harness>, runId: string) =>
    h.use((w) => w.watch({ ...input, runId, note }));
  const expectToldOnce = (h: ReturnType<typeof harness>, runId: string) => {
    expect(h.delivered).toHaveLength(1);
    expect(h.delivered[0]!.text).toContain("WORKFLOW RUN finished:");
    expect(h.delivered[0]!.text).toContain(`#${runId} - success.`);
    expect(h.delivered[0]!.text).toContain(`Your note: ${note}`);
  };

  it.effect("is told when it ends, while the commit's deploy still runs", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      h.runs.set(deploy, backendDeploy(commit));
      yield* watchCommit(h);
      yield* watchRun(h, check);
      h.end(check);
      yield* h.sweepFor(1);
      expectToldOnce(h, check);

      h.end(deploy);
      yield* h.sweepFor(30);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).toContain(`#${deploy}: success`);
      expect(h.delivered[1]!.text).toContain("Your note: verify production");
      expect(h.delivered[1]!.text).not.toContain(check);
    }),
  );

  it.effect("is told when it ships another commit than the one it started from", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      h.runs.set(deploy, backendDeploy(other));
      yield* watchCommit(h);
      yield* watchRun(h, deploy);
      h.end(deploy);
      yield* h.sweepFor(1);
      expectToldOnce(h, deploy);
    }),
  );

  it.effect("is told once when it was watched before its commit", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      yield* watchRun(h, check);
      yield* watchCommit(h);
      h.end(check);
      yield* h.sweepFor(30);
      expectToldOnce(h, check);
      expect(yield* h.use((w) => w.watches)).toEqual([]);
    }),
  );

  it.effect("is told once when the commit is looked at only after its own watch is gone", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("1", { commit, displayTitle: "staging", status: "completed" });
      yield* watchCommit(h);
      yield* h.sweepFor(1);
      // Nothing runs, so GitHub is asked for the commit's runs again only in five minutes.
      const looks = h.listed.length;
      h.runs.set(check, combinedCheck);
      yield* watchRun(h, check);
      h.end(check);
      yield* h.sweepFor(1);
      expect(h.listed).toHaveLength(looks);
      expectToldOnce(h, check);

      yield* h.sweepFor(40);
      expect(h.listed.length).toBeGreaterThan(looks);
      expect(h.delivered).toHaveLength(1);
      expect(yield* h.use((w) => w.watches)).toEqual([]);
    }),
  );

  it.effect("is told once when it ends between a sweep's two lookups", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      yield* watchCommit(h);
      yield* watchRun(h, check);
      h.state.beforeList = () => h.end(check);
      yield* h.sweepFor(1);
      expect(h.delivered).toEqual([]);
      yield* h.sweepFor(1);
      expectToldOnce(h, check);
      yield* h.sweepFor(30);
      expect(h.delivered).toHaveLength(1);
    }),
  );

  it.effect("waits with its note for a thread that can't take messages yet", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      yield* watchCommit(h);
      yield* watchRun(h, check);
      h.pendingByThread.set(input.threadId, { id: "req-cmd", kind: "command", blocking: true });
      h.end(check);
      yield* h.sweepFor(30);
      expect(h.delivered).toEqual([]);
      h.pendingByThread.clear();
      yield* h.sweepFor(1);
      expectToldOnce(h, check);
      yield* h.sweepFor(30);
      expect(h.delivered).toHaveLength(1);
    }),
  );

  it.effect("leaves the commit's list when it was held there before its own watch was saved", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      h.runs.set(deploy, backendDeploy(commit));
      yield* watchCommit(h);
      // The sweep sees it finished while `watch()` still has the answer "in progress".
      h.end(check);
      yield* h.sweepFor(1);
      h.runs.set(check, combinedCheck);
      yield* watchRun(h, check);
      h.end(check);
      yield* h.sweepFor(1);
      expectToldOnce(h, check);

      h.end(deploy);
      yield* h.sweepFor(1);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).not.toContain(check);
    }),
  );

  it.effect("does not silence another commit whose runs never start (AI-80)", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      yield* h.use((w) => w.watchCommit({ ...input, commit: other }));
      yield* watchRun(h, check);
      h.end(check);
      yield* h.sweepFor(1);
      expectToldOnce(h, check);
      yield* h.sweepFor(30);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).toContain("No workflow run started for commit e49d7ad3fe");
    }),
  );

  it.effect("the commit's stage still ends with a message when its other runs were skipped", () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set(check, combinedCheck);
      h.runs.set("1", { commit, displayTitle: "train decision", status: "in_progress" });
      yield* watchCommit(h);
      yield* watchRun(h, check);
      h.end(check);
      yield* h.sweepFor(1);
      expectToldOnce(h, check);
      h.end("1", "skipped");
      yield* h.sweepFor(30);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).toContain("1 skipped or cancelled, no other passed or failed.");
    }),
  );
});

it.effect(
  "matches a dispatched backend revision after a quiet frontend, retries a failed wake and reports once",
  () =>
    Effect.gen(function* () {
      const h = harness();
      const commit = "4021596a3152f3b7423baec5b6780c4801dade6e";
      const head = "3d38f751301d0f6806094353463201f175b25596";
      const backend = {
        commit: head,
        headSha: head,
        event: "workflow_dispatch",
        workflowName: "Build & Deploy backend (ECR → ECS)",
        displayTitle: `automatic-backend-production:${commit}:49340094082:1`,
        status: "completed",
        conclusion: "success",
      };
      h.runs.set("1", {
        commit,
        headSha: commit,
        event: "workflow_dispatch",
        workflowName: "Deploy Frontend Dashboard Production",
        displayTitle: `automatic-dashboard-production:${commit}:1:1`,
        status: "completed",
        conclusion: "success",
      });
      yield* h.use((w) =>
        w.watchCommit({ ...input, threadId: "t-owner", commit, note: "Verify backend" }),
      );
      yield* TestClock.adjust("21 minutes");
      yield* h.use((w) => w.sweep);
      expect(yield* h.use((w) => w.watchingThreads)).toContain("t-owner");
      h.runs.set("49347194410", backend);
      h.runs.set("4", {
        ...backend,
        commit,
        displayTitle: `automatic-backend-production:${head}:1:1`,
      });
      h.runs.set("5", { ...backend, event: "push" });
      h.state.deliveryFailures = 1;
      // Nothing is running, so each look is 5 minutes after the last.
      for (let look = 0; look < 3; look++) {
        yield* TestClock.adjust("5 minutes");
        yield* h.use((w) => w.sweep);
      }
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("#49347194410: success");
      expect(h.delivered[0]!.text).not.toMatch(/#4:|#5:/);
    }),
);

it.effect(
  "reports an expired quiet watch even when only older runs were visible on registration",
  () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("31", {
        commit: "a117777",
        displayTitle: "checks",
        status: "completed",
        conclusion: "success",
      });
      yield* h.use((w) => w.watchCommit({ ...input, commit: "a117777" }));
      yield* TestClock.adjust("21 minutes");
      h.state.deliveryFailures = 1;
      yield* h.use((w) => w.sweep);
      expect(yield* h.use((w) => w.watchingThreads)).toContain(input.threadId);
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.text).toContain("watch");
      expect(yield* h.use((w) => w.watchingThreads)).toEqual(new Set());
    }),
);

it.effect(
  "delivers wakes while a secret card is open, holds on blocking approvals, and drops past hard expiry (AI-470)",
  () =>
    Effect.gen(function* () {
      const h = harness();
      h.runs.set("81", { commit: "1b796c1", displayTitle: "PR #54 CI", status: "in_progress" });
      h.pendingByThread.set("t-secret", {
        id: "turn-item:secret-request:td43",
        kind: "user_input",
        blocking: true,
        userOnly: true,
      });
      yield* h.use((w) => w.watchCommit({ ...input, threadId: "t-secret", commit: "1b796c1" }));
      h.runs.set("81", { ...h.runs.get("81"), status: "completed", conclusion: "success" });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      expect(h.delivered[0]!.threadId).toBe("t-secret");
      expect(h.delivered[0]!.text).toContain("PR #54 CI #81: success");

      // Truly blocking approval holds delivery, stops polling GitHub once expired with held results,
      // and drops unconditionally past the 8-hour hard ceiling.
      h.runs.set("82", { commit: "2c8a7d2", displayTitle: "PR #55 CI", status: "in_progress" });
      h.pendingByThread.set("t-blocked", {
        id: "req-cmd",
        kind: "command",
        blocking: true,
      });
      yield* h.use((w) => w.watchCommit({ ...input, threadId: "t-blocked", commit: "2c8a7d2" }));
      h.runs.set("82", { ...h.runs.get("82"), status: "completed", conclusion: "success" });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);
      const blockedCommit = full("2c8a7d2");
      const listedBeforeExpiry = h.listed.filter((c) => c === blockedCommit).length;

      yield* TestClock.adjust("370 minutes");
      yield* h.use((w) => w.sweep);
      // Retried delivery directly from held results without re-polling GitHub for t-blocked.
      expect(h.listed.filter((c) => c === blockedCommit).length).toBe(listedBeforeExpiry);
      expect(yield* h.use((w) => w.watchingThreads)).toContain("t-blocked");

      yield* TestClock.adjust("120 minutes");
      yield* h.use((w) => w.sweep);
      expect(yield* h.use((w) => w.watchingThreads)).not.toContain("t-blocked");
    }),
);

it.effect("backs off sweeps for 5 minutes when GitHub reports rate limit exceeded (AI-470)", () =>
  Effect.gen(function* () {
    const h = harness();
    h.runs.set("90", { commit: "3d9b8e3", displayTitle: "CI", status: "in_progress" });
    yield* h.use((w) =>
      Effect.gen(function* () {
        yield* w.watchCommit({ ...input, commit: "3d9b8e3" });
        h.state.listFails = true;
        h.state.listError = "gh: API rate limit exceeded for user ID 1005359 (HTTP 403)";
        const before = h.listed.length;
        yield* w.sweep;
        expect(h.listed.length).toBe(before + 1);

        // Within 5 minutes, sweep skips gh calls completely.
        yield* TestClock.adjust("2 minutes");
        yield* w.sweep;
        expect(h.listed.length).toBe(before + 1);

        // After 5 minutes, sweeps resume normally.
        h.state.listFails = false;
        h.runs.set("90", { ...h.runs.get("90"), status: "completed", conclusion: "success" });
        yield* TestClock.adjust("4 minutes");
        yield* w.sweep;
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]!.text).toContain("CI #90: success");
      }),
    );
  }),
);

it.effect("asks GitHub once per repo and commit each sweep, and one call per lookup (AI-544)", () =>
  Effect.gen(function* () {
    const h = harness();
    h.runs.set("100", { commit: "c0ffee1", displayTitle: "deploy", status: "in_progress" });
    // The release manager and the owner watch the same merge; another thread, from its own
    // worktree, watches a second commit of the same repo.
    yield* h.use((w) => w.watchCommit({ ...input, commit: "c0ffee1" }));
    yield* h.use((w) => w.watchCommit({ ...input, threadId: "t-owner", commit: "c0ffee1" }));
    h.runs.set("101", { commit: "c0ffee2", displayTitle: "checks", status: "in_progress" });
    yield* h.use((w) =>
      w.watchCommit({
        ...input,
        threadId: "t-other",
        cwd: "/t3/worktrees/usa-1",
        commit: "c0ffee2",
      }),
    );
    h.calls.length = 0;
    yield* h.use((w) => w.sweep);
    // One lookup per commit, one list of dispatched runs for the repo.
    expect(h.calls.toSorted()).toEqual([
      `repos/{owner}/{repo}/actions/runs?event=workflow_dispatch&per_page=100`,
      `repos/{owner}/{repo}/actions/runs?head_sha=${full("c0ffee1")}&per_page=50`,
      `repos/{owner}/{repo}/actions/runs?head_sha=${full("c0ffee2")}&per_page=50`,
    ]);

    // A failed run's jobs are read once for both its watches; a green run's never.
    h.runs.set("100", {
      ...h.runs.get("100"),
      status: "completed",
      conclusion: "failure",
      jobs: [{ name: "migrate", conclusion: "failure" }],
    });
    h.runs.set("101", { ...h.runs.get("101"), status: "completed", conclusion: "success" });
    h.calls.length = 0;
    yield* h.use((w) => w.sweep);
    expect(h.calls.filter((path) => !path.includes("?head_sha="))).toEqual([
      "repos/{owner}/{repo}/actions/runs?event=workflow_dispatch&per_page=100",
      "repos/{owner}/{repo}/actions/runs/100/jobs?per_page=100",
    ]);
    expect(h.delivered.map((d) => d.threadId).toSorted()).toEqual(["t-other", "t-owner", "t4-rm"]);
    expect(h.delivered.find((d) => d.threadId === "t4-rm")!.text).toContain(
      "deploy #100: failure (failed: migrate)",
    );

    // Nothing runs now: no call until 5 minutes have passed.
    h.calls.length = 0;
    yield* TestClock.adjust("4 minutes");
    yield* h.use((w) => w.sweep);
    expect(h.calls).toEqual([]);
    yield* TestClock.adjust("1 minute");
    yield* h.use((w) => w.sweep);
    expect(h.calls).toHaveLength(3);
  }),
);

it.effect("a watched run costs one call a minute while it runs (AI-544)", () =>
  Effect.gen(function* () {
    const h = harness();
    h.runs.set("200", { name: "Deploy", status: "in_progress", jobs: [] });
    yield* h.use((w) => w.watch({ ...input, runId: "200" }));
    h.calls.length = 0;
    yield* h.use((w) => w.sweep);
    expect(h.calls).toEqual(["repos/{owner}/{repo}/actions/runs/200"]);
  }),
);

it.effect(
  "rejects unpushed 40-char commit SHAs with an actionable error while skipping extra lookups when runs exist (AI-561)",
  () =>
    Effect.gen(function* () {
      const h = harness();
      const unpushed = full("deadbeef");
      const err = yield* Effect.flip(h.use((w) => w.watchCommit({ ...input, commit: unpushed })));
      expect(err.message).toContain("Push the commit first");
      expect(h.meta.get("workflow-commit-watches")).toBeUndefined();

      // When a 40-char SHA already has workflow runs on GitHub, no extra /commits/<sha> call is made.
      const pushed = full("1234abcd");
      h.runs.set("301", { commit: "1234abcd", name: "CI", status: "in_progress" });
      h.calls.length = 0;
      const watched = yield* h.use((w) => w.watchCommit({ ...input, commit: pushed }));
      expect(watched.commit).toBe(pushed);
      expect(h.calls.some((path) => path.includes("/commits/"))).toBe(false);
    }),
);

it.effect(
  "skips getShellSnapshot for non-RM workflow completions and scopes RM briefs to direct peers (AI-770)",
  () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("proj-1");
      const ownerShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("t4-owner")),
        projectId,
        title: "USA-100 Feature",
      };
      const rmShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("t4-rm")),
        projectId,
        title: "Release manager — app",
      };
      const byId = new Map<string, OrchestrationV2ThreadShell>([
        [ownerShell.id, ownerShell],
        [rmShell.id, rmShell],
      ]);
      const snapshotCalls: Array<unknown> = [];
      const delivered: Array<{ readonly threadId: string; readonly text: string }> = [];
      const runStates = new Map<string, Record<string, unknown>>([
        ["501", { name: "CI", status: "in_progress", jobs: [] }],
        ["502", { name: "Deploy", status: "in_progress", jobs: [] }],
      ]);

      const storeLayer = T4Store.layer.pipe(
        Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer)),
      );
      const threadMgmt = Layer.mock(ThreadManagementService.ThreadManagementService)({
        getThreadShell: (id) => Effect.succeed(byId.get(id) ?? null),
        getShellSnapshot: (options) =>
          Effect.sync(() => {
            snapshotCalls.push(options);
            const wanted = options?.threadIds ? new Set<string>(options.threadIds) : null;
            return {
              threads: [...byId.values()].filter((t) => !wanted || wanted.has(t.id)),
              archivedThreads: [],
            } as never;
          }),
      });
      const base = Layer.mergeAll(
        storeLayer,
        threadMgmt,
        Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (d) =>
            Effect.sync(() => {
              delivered.push({ threadId: d.target.id, text: d.text });
              return { delivery: "started", how: "" } as never;
            }),
        }),
        Layer.mock(ProcessRunner.ProcessRunner)({
          run: (cmd) => {
            const path = String(cmd.args[1]);
            const [, id] = /\/actions\/runs\/(\d+)/.exec(path) ?? [];
            return Effect.succeed({
              stdout: JSON.stringify(apiRun(String(id), runStates.get(String(id)) ?? {})),
              stderr: "",
              code: 0,
              timedOut: false,
            } as never);
          },
        }),
      );
      const ledgerLayer = T4Ledger.layer.pipe(Layer.provide(base));
      const fullLayer = Layer.mergeAll(
        base,
        ledgerLayer,
        T4RunWatch.layer.pipe(Layer.provide(Layer.merge(base, ledgerLayer))),
      );

      yield* Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const watch = yield* T4RunWatch.T4RunWatch;
        yield* store.setReleaseManager(projectId, rmShell.id);
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: ownerShell.id,
          fromTitle: ownerShell.title,
          toThreadId: rmShell.id,
          projectId,
          summary: "PR #99 ready",
        });

        // 1. Non-RM watch completes: 0 getShellSnapshot calls, no RM brief prepended.
        yield* watch.watch({
          threadId: ownerShell.id,
          repository: null,
          cwd: "/srv/Code/app",
          note: null,
          runId: "501",
        });
        runStates.set("501", {
          name: "CI",
          status: "completed",
          conclusion: "success",
          jobs: [],
        });
        yield* watch.sweep;
        expect(snapshotCalls).toEqual([]);
        expect(delivered).toHaveLength(1);
        expect(delivered[0]!.threadId).toBe(ownerShell.id);
        expect(delivered[0]!.text).not.toContain("Your queue");

        // 2. RM watch completes: only fetches direct open-handoff peer (ownerShell), prepends brief.
        yield* watch.watch({
          threadId: rmShell.id,
          repository: null,
          cwd: "/srv/Code/app",
          note: null,
          runId: "502",
        });
        runStates.set("502", {
          name: "Deploy",
          status: "completed",
          conclusion: "success",
          jobs: [],
        });
        yield* watch.sweep;
        expect(snapshotCalls).toEqual([{ location: "active", threadIds: [ownerShell.id] }]);
        expect(delivered).toHaveLength(2);
        expect(delivered[1]!.threadId).toBe(rmShell.id);
        expect(delivered[1]!.text).toContain("You owe 1 thread an answer");
      }).pipe(Effect.provide(fullLayer));
    }),
);
