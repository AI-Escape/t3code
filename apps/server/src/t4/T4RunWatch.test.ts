import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Store from "./T4Store.ts";

/** Test runs name a short commit; GitHub knows it by this full SHA. */
const full = (commit: string) => commit.padEnd(40, "0");

const harness = () => {
  const meta = new Map<string, string>();
  const delivered: Array<{ threadId: string; text: string }> = [];
  const runs = new Map<string, Record<string, unknown>>();
  const listed: Array<string> = [];
  const settled = new Set<string>();
  const pendingByThread = new Map<string, Record<string, unknown>>();
  const state = {
    listFails: false,
    listError: "failed to determine base repo",
    deliveryFailures: 0,
  };
  const layer = T4RunWatch.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(T4Store.T4Store)({
          meta: (key: string) => Effect.sync(() => meta.get(key)),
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
          run: (input) => {
            if (input.args[0] === "api") {
              const commit = String(input.args[1]).split("/commits/")[1] ?? "";
              const known = commit !== "0000000";
              return Effect.succeed({
                stdout: known ? `${full(commit)}\n` : "",
                stderr: known ? "" : "gh: No commit found for SHA: 0000000 (HTTP 422)",
                code: known ? 0 : 1,
                timedOut: false,
              } as never);
            }
            if (input.args[1] === "list") {
              if (input.args[2] === "--commit") listed.push(String(input.args[3]));
              if (state.listFails)
                return Effect.succeed({
                  stdout: "",
                  stderr: state.listError,
                  code: 1,
                  timedOut: false,
                } as never);
              const list = [...runs.entries()]
                .filter(([, r]) =>
                  input.args[2] === "--event"
                    ? r.event === input.args[3]
                    : full(String(r.commit)) === input.args[3],
                )
                .map(([id, r]) => ({ databaseId: Number(id), ...r }));
              return Effect.succeed({
                stdout: JSON.stringify(list),
                stderr: "",
                code: 0,
                timedOut: false,
              } as never);
            }
            const run = runs.get(String(input.args[2]));
            return Effect.succeed({
              stdout: run === undefined ? "" : JSON.stringify(run),
              stderr: run === undefined ? "run not found" : "",
              code: run === undefined ? 1 : 0,
              timedOut: false,
            } as never);
          },
        }),
      ),
    ),
  );
  const use = <A, E>(f: (watch: T4RunWatch.T4RunWatchShape) => Effect.Effect<A, E>) =>
    T4RunWatch.T4RunWatch.pipe(Effect.flatMap(f), Effect.provide(layer));
  return { meta, delivered, runs, listed, settled, pendingByThread, state, use };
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

        // The production deploy the staging train triggers starts afterwards.
        h.runs.set("11", {
          commit: "abc1234",
          name: "Production",
          displayTitle: "production",
          status: "in_progress",
        });
        yield* h.use((w) => w.sweep);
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

  it.effect("does not watch a run twice when its commit is already watched", () =>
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
      expect(h.meta.get("workflow-run-watches")).toBeUndefined();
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
      // The run-id watch the agent makes is covered by the commit watch.
      const watched = yield* h.use((w) => w.watch({ ...input, runId: "40" }));
      expect(watched.watching).toBe(true);
      expect(h.meta.get("workflow-run-watches")).toBeUndefined();

      // Longer than the commit watch's quiet spell: a running re-run keeps it.
      yield* TestClock.adjust("30 minutes");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(1);

      h.runs.set("40", { ...h.runs.get("40"), status: "completed", conclusion: "success" });
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(2);
      expect(h.delivered[1]!.text).toContain("PR checks #40 (re-run, attempt 2): success");
      yield* h.use((w) => w.sweep);
      expect(h.delivered).toHaveLength(2);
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
      yield* h.use((w) => w.sweep);
      yield* h.use((w) => w.sweep);
      yield* h.use((w) => w.sweep);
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
