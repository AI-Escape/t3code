import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as Project from "../project/ProjectService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReleaseGuard from "./T4ReleaseGuard.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import { pacificWorkHours } from "./T4Comms.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4ReleaseWatch from "./T4ReleaseWatch.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const MERGE = "a".repeat(40);
const LATER = "b".repeat(40);

describe("t4 release watch: which runs ship to production", () => {
  it("reads usa-rs's dispatched production deploys and skips staging, candidates and rollbacks", () => {
    const backend = {
      workflowName: "Build & Deploy backend (ECR → ECS)",
      displayTitle: `automatic-backend-production:${MERGE}:46716040262:1`,
      headSha: LATER,
      event: "workflow_dispatch",
    };
    expect(T4ReleaseWatch.isProductionRun(backend)).toBe(true);
    // The commit it shipped is the one its title names, not the branch head it ran on.
    expect(T4ReleaseWatch.deployedSha(backend)).toBe(MERGE);
    expect(
      T4ReleaseWatch.isProductionRun({
        workflowName: "Deploy Frontend Dashboard Production",
        displayTitle: `automatic-dashboard-production:${MERGE}:1:2:1`,
        event: "workflow_dispatch",
      }),
    ).toBe(true);
    expect(
      T4ReleaseWatch.isProductionRun({ workflowName: "Deploy Production", event: "push" }),
    ).toBe(true);
    for (const run of [
      {
        workflowName: "Deploy backend to staging",
        displayTitle: "canonical-backend-staging-train:x",
        event: "workflow_dispatch",
      },
      { workflowName: "Activate production runtime secret candidate", event: "workflow_dispatch" },
      { workflowName: "Rollback Production", event: "workflow_dispatch" },
      { workflowName: "Roll back backend ECS release", event: "workflow_dispatch" },
      { workflowName: "Backend Quality Checks", event: "push" },
      // A commit message is never read: a push run's title is the head commit's message.
      {
        workflowName: "Deploy Frontend Panda",
        displayTitle: "Merge PR: deploy production fix",
        event: "push",
      },
    ])
      expect(T4ReleaseWatch.isProductionRun(run)).toBe(false);
    expect(
      T4ReleaseWatch.deployedSha({ headSha: LATER, displayTitle: `x ${MERGE}`, event: "push" }),
    ).toBe(LATER);
  });

  it("nudges about a missed card only in Pacific weekday working hours", () => {
    expect(pacificWorkHours(Date.parse("2026-12-01T17:30:00Z"))).toBe(true); // Tue 9:30 AM PT
    expect(pacificWorkHours(Date.parse("2026-12-01T15:30:00Z"))).toBe(false); // Tue 7:30 AM PT
    expect(pacificWorkHours(Date.parse("2026-12-06T18:00:00Z"))).toBe(false); // Sat
  });
});

const harness = (opts: {
  runs: ReadonlyArray<object>;
  compare?: string;
  prState?: object;
  prList?: ReadonlyArray<object>;
  row?: Partial<T4Store.T4ReleaseRow>;
  store?: Layer.Layer<T4Store.T4Store>;
  project?: { workspaceRoot: string; title: string };
  /** Answers a `gh` call instead of the options above; `null` is a failed one. */
  github?: (args: string) => string | null | undefined;
}) => {
  const meta = new Map<string, string>();
  const delivered: Array<{ to: string; text: string }> = [];
  const updates: Array<T4Store.T4ReleaseUpdate> = [];
  const pending: T4Store.ReleaseNotice[] = [];
  const settled: Array<object> = [];
  const removed: Array<object> = [];
  const gh: Array<string> = [];
  const row: T4Store.T4ReleaseRow = {
    projectId: "p1",
    pr: 4181,
    title: "USA-3144 docs",
    ownerThreadId: "t-owner",
    ownerTitle: "USA-3144 Docs",
    issue: "USA-3144",
    state: "failed",
    commitSha: null,
    note: "deploy job timed out",
    queuedAt: "2026-12-01T10:00:00.000Z",
    mergedAt: "2026-12-01T10:05:00.000Z",
    stagedAt: null,
    shippedAt: null,
    updatedAt: "2026-12-01T10:30:00.000Z",
    ...opts.row,
  };
  const rm = {
    id: "t-rm",
    projectId: "p1",
    archivedAt: null,
    deletedAt: null,
    settledOverride: null,
    settledAt: null,
    pendingRuntimeRequest: null,
    updatedAt: DateTime.makeUnsafe(0),
    createdAt: DateTime.makeUnsafe(0),
    latestUserMessageAt: null,
  } as never;
  const layer = Layer.mergeAll(
    Layer.mock(T4Ledger.T4Ledger)({
      world: () =>
        Effect.succeed({ threads: [rm], byId: new Map([["t-rm", rm]]), live: [] } as never),
      worldForOpenHandoffs: () =>
        Effect.succeed({ threads: [rm], byId: new Map([["t-rm", rm]]), live: [] } as never),
      isReleaseManager: () => true,
      facts: () => ({ isReleaseManager: true, owes: 0, owedBy: 0 }),
    }),
    Layer.mock(ScheduledTasks.ScheduledTaskService)({
      pendingWakes: () => Effect.succeed([]),
    }),
    Layer.mock(T4RunWatch.T4RunWatch)({ watchingThreads: Effect.succeed(new Set<string>()) }),
    opts.store ??
      Layer.mock(T4Store.T4Store)({
        metaValues: () => Effect.succeed(meta),
        releaseQueue: () => Effect.succeed([row]),
        releaseWaiters: () =>
          Effect.succeed([{ projectId: "p1", pr: row.pr, threadId: "t-waiter" }]),
        releaseManagers: () => Effect.succeed(new Map([["p1", "t-rm"]])),
        meta: (key: string) => Effect.succeed(meta.get(key)),
        setMeta: (key: string, value: string) => Effect.sync(() => void meta.set(key, value)),
        deleteMeta: (prefix: string) =>
          Effect.sync(() => {
            for (const key of meta.keys()) if (key.startsWith(prefix)) meta.delete(key);
          }),
        reconcileReleaseWaiters: Effect.void,
        releaseOutcome: () => Effect.undefined,
        pendingReleaseNotices: () => Effect.sync(() => pending.slice()),
        updateRelease: (update) =>
          Effect.sync(() => {
            updates.push(update);
            if (update.notice) {
              for (const threadId of ["t-owner", "t-waiter"])
                pending.push({
                  ...row,
                  threadId,
                  batch: update.notice.batch,
                  owner: threadId === "t-owner" ? 1 : 0,
                  at: update.at!,
                  body: update.notice.body ?? null,
                  sender: null,
                  state: "shipped",
                });
            }
            return row;
          }),
        finishReleaseNotices: (rows, manager) =>
          Effect.sync(() => {
            for (const n of rows) {
              pending.splice(pending.indexOf(n), 1);
              if (n.owner) settled.push({ fromThreadId: n.threadId, toThreadId: manager });
              else removed.push({ projectId: n.projectId, pr: n.pr, threadId: n.threadId });
            }
          }),
        settleHandoffs: (input) => Effect.sync(() => void settled.push(input)) as never,
        removeReleaseWaiter: (w) => Effect.sync(() => (removed.push(w), true)),
      }),
    Layer.mock(T4Delivery.T4Delivery)({
      deliver: (input) =>
        Effect.sync(() => {
          delivered.push({ to: input.target.id, text: input.text });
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
          settledAt: null,
        } as never),
    }),
    Layer.mock(Project.ProjectService)({
      getById: () =>
        Effect.succeed(
          Option.some(
            opts.project ?? { workspaceRoot: "/srv/Code/usa-rs", title: "usa-rs" },
          ) as never,
        ),
    }),
    Layer.mock(ProcessRunner.ProcessRunner)({
      run: (input) =>
        Effect.sync(() => {
          const args = input.args.join(" ");
          gh.push(args);
          const answer = opts.github?.(args);
          if (answer === null) return { stdout: "", stderr: "HTTP 502", code: 1 } as never;
          if (answer !== undefined) return { stdout: answer, stderr: "", code: 0 } as never;
          const stdout = args.startsWith("repo view")
            ? "main"
            : args.startsWith("run list")
              ? JSON.stringify(opts.runs)
              : args.startsWith("pr list")
                ? JSON.stringify(opts.prList ?? [])
                : args.startsWith("pr view")
                  ? JSON.stringify(
                      opts.prState ?? {
                        state: "MERGED",
                        mergedAt: "2026-12-01T10:05:00Z",
                        baseRefName: "main",
                        mergeCommit: { oid: MERGE },
                      },
                    )
                  : args.startsWith("api")
                    ? (opts.compare ?? "ahead")
                    : "";
          return { stdout, stderr: "", code: 0, timedOut: false } as never;
        }),
    }),
  );
  return { meta, delivered, updates, settled, removed, gh, layer };
};

describe("t4 release watch: sweep", () => {
  it.effect("marks a PR shipped once a production deploy contains it, after a failed train", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-12-01T19:10:00Z"));
      const h = harness({
        runs: [
          { workflowName: "Deploy Production", headSha: MERGE },
          {
            databaseId: 802,
            workflowName: "Deploy Production",
            headSha: MERGE,
            updatedAt: "2026-12-01T19:06:00Z",
          },
          {
            databaseId: 801,
            workflowName: "Build & Deploy backend (ECR → ECS)",
            displayTitle: `automatic-backend-production:${LATER}:1:1`,
            headSha: LATER,
            event: "workflow_dispatch",
            updatedAt: "2026-12-01T19:02:36Z",
          },
        ],
      });
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
      expect(h.updates).toMatchObject([
        {
          projectId: "p1",
          pr: 4181,
          state: "shipped",
          releaseId: "run:801",
          deployedSha: LATER,
          deployedAt: "2026-12-01T19:02:36.000Z",
          at: "2026-12-01T19:10:00.000Z",
        },
      ]);
      expect(h.settled).toEqual([{ fromThreadId: "t-owner", toThreadId: "t-rm" }]);
      expect(h.delivered.map((d) => d.to)).toEqual(["t-owner", "t-waiter"]);
      expect(h.delivered[0]!.text).toContain("shipped: PR #4181 is live in production");
      expect(h.delivered[1]!.text).toContain(
        "is live in production. You are no longer waiting on it",
      );
      expect(h.removed).toEqual([{ projectId: "p1", pr: 4181, threadId: "t-waiter" }]);
      expect(h.gh.some((a) => a.includes(`compare/${MERGE}...${LATER}`))).toBe(true);
    }),
  );

  it.effect("keeps a deploy with no run time as a confirmation and still tells its owner", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-12-01T19:10:00Z"));
      const h = harness({
        runs: [{ workflowName: "Deploy Production", headSha: MERGE, updatedAt: "unavailable" }],
      });
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
      expect(h.updates).toMatchObject([
        { releaseId: `revision:${MERGE}`, deployedAt: undefined, at: "2026-12-01T19:10:00.000Z" },
      ]);
      expect(h.delivered.map((d) => d.to)).toEqual(["t-owner", "t-waiter"]);
    }),
  );

  it.effect("tells no one while no deploy contains it, then the release manager after 24 h", () =>
    Effect.gen(function* () {
      const runs = [
        {
          workflowName: "Build & Deploy backend (ECR → ECS)",
          displayTitle: `automatic-backend-production:${"c".repeat(40)}:1:1`,
          event: "workflow_dispatch",
          updatedAt: "2026-12-01T19:02:36Z",
        },
      ];
      yield* TestClock.setTime(Date.parse("2026-12-01T19:10:00Z"));
      const h = harness({ runs, compare: "diverged" });
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
      yield* T4ReleaseGuard.sweep.pipe(Effect.provide(h.layer));
      expect(h.delivered).toEqual([]);
      expect(h.updates).toEqual([]);
      yield* TestClock.setTime(Date.parse("2026-12-02T10:10:00Z"));
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
      yield* T4ReleaseGuard.sweep.pipe(Effect.provide(h.layer));
      expect(h.delivered.map((d) => d.to)).toEqual(["t-rm"]);
      expect(h.delivered[0]!.text).toContain("no production deploy contains it yet");
      // Once.
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
      yield* T4ReleaseGuard.sweep.pipe(Effect.provide(h.layer));
      expect(h.delivered).toHaveLength(1);
    }),
  );

  it.effect("a PR into a release branch waits for a promotion merged after it", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-12-01T19:10:00Z"));
      const h = harness({
        runs: [
          {
            workflowName: "Deploy Production",
            event: "push",
            headSha: LATER,
            updatedAt: "2026-12-01T18:15:00Z",
          },
        ],
        prState: {
          state: "MERGED",
          mergedAt: "2026-12-01T18:09:00Z",
          baseRefName: "staging",
          mergeCommit: { oid: MERGE },
        },
        prList: [
          {
            number: 520,
            state: "MERGED",
            mergedAt: "2026-12-01T17:00:00Z",
            mergeCommit: { oid: LATER },
          },
        ],
      });
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
      // The only promotion predates the PR: not live, however much later deploys ran.
      expect(h.delivered).toEqual([]);
      expect(h.updates).toEqual([]);
    }),
  );

  it.effect("leaves held rows and another repo's PR numbers alone (usa-rs, 12-02)", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse("2026-12-02T21:46:00Z"));
      const runs = [
        {
          workflowName: "Build & Deploy backend (ECR → ECS)",
          displayTitle: `automatic-backend-production:${LATER}:1:1`,
          event: "workflow_dispatch",
          updatedAt: "2026-12-02T21:32:00Z",
        },
      ];
      // Held for a staff decision: its code is live, the release manager still holds it.
      const held = harness({ runs, row: { pr: 4424, state: "held" } });
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(held.layer));
      expect(held.updates).toEqual([]);
      expect(held.delivered).toEqual([]);
      expect(held.gh.some((a) => a.startsWith("pr view"))).toBe(false);
      // A theme-repo PR queued in November; this repo's PR of that number merged in August.
      const foreign = harness({
        runs,
        row: { pr: 741, state: "queued", queuedAt: "2026-11-24T19:15:00.000Z" },
        prState: {
          state: "MERGED",
          mergedAt: "2026-08-04T23:17:57Z",
          baseRefName: "main",
          mergeCommit: { oid: MERGE },
        },
      });
      yield* T4ReleaseWatch.sweep.pipe(Effect.provide(foreign.layer));
      expect(foreign.updates).toEqual([]);
      expect(foreign.delivered).toEqual([]);
      expect(
        T4ReleaseWatch.foreignPr({ queuedAt: "2026-11-21T06:12:00Z" }, "2026-11-21T02:42:19Z"),
      ).toBe(false);
    }),
  );
});

/** GitHub's own answers of Jan 2, 2027: t4 #993 and #998 went in with #1024, #1094 by itself. */
const PR_1024 = {
  number: 1024,
  state: "closed",
  merged_at: "2027-01-02T11:38:41Z",
  merge_commit_sha: "0f5f4e6a5d9bafaff8c098a776e176cbabdb56fc",
  base: { ref: "main" },
};
const PR_1094 = {
  number: 1094,
  state: "closed",
  merged_at: "2027-01-02T16:53:14Z",
  merge_commit_sha: "ab219bd1ea0374f478818ec96157595b3bc3a048",
  base: { ref: "main" },
};
const PR_1096 = {
  number: 1096,
  state: "open",
  merged_at: null,
  merge_commit_sha: "0e396724851467af6b0e04f49aabbff1a8d29137",
  base: { ref: "main" },
};
const MERGED_993 = "f078a56fd895d3eb2c4bece1cd448b25ae991c13";
const HEAD_998 = "0f6076551073a936e8f074b45de50cdf9b948e11";
const merged = (oid: string, mergedAt: string, baseRefName = "main") => ({
  state: "MERGED",
  mergedAt,
  baseRefName,
  mergeCommit: { oid },
  headRefOid: LATER,
});
const closed = (headRefOid: string) => ({
  state: "CLOSED",
  mergedAt: null,
  baseRefName: "main",
  mergeCommit: null,
  headRefOid,
});
const VIEW_993 = merged(MERGED_993, "2027-01-02T11:38:43Z");

/** A repository that is released by hand, on the real store. `null` is a read that fails. */
const byHand = (github: {
  view: object;
  commits?: Record<string, ReadonlyArray<object> | null>;
  promotions?: ReadonlyArray<object>;
  runs?: ReadonlyArray<object> | null;
  project?: { workspaceRoot: string; title: string };
}) =>
  harness({
    runs: [],
    project: github.project ?? { workspaceRoot: "/srv/Code/t4", title: "t4" },
    store: T4Store.layer.pipe(
      Layer.provide(T4Sql.layerMemory),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
    github: (args) => {
      const json = (value: unknown) => (value === null ? null : JSON.stringify(value));
      if (args.startsWith("run list"))
        return json(
          github.runs === undefined ? [{ workflowName: "CI", event: "push" }] : github.runs,
        );
      if (args.startsWith("pr view")) return json(github.view);
      if (args.startsWith("pr list")) return json(github.promotions ?? []);
      const sha = /commits\/(\w+)\/pulls$/.exec(args)?.[1];
      return sha === undefined ? undefined : json(github.commits?.[sha] ?? null);
    },
  });

const START = Date.parse("2027-01-02T17:00:00Z");
const OWNER = { ownerThreadId: "t-owner", state: "queued" } as const;
const LIVE_TO_OWNER = (pr: number, via: number) =>
  `shipped: PR #${pr} is live in production. Verify, close your Linear. It went out with PR #${via}.`;
const LIVE_TO_WAITER = (pr: number, via: number, title = "t4") =>
  `release: PR #${pr} in ${title}, which you were waiting on, is live in production. You are no longer waiting on it. It went out with PR #${via}.`;

describe("t4 release watch: a repository released by hand (AI-966)", () => {
  for (const { name, pr, via, owned, github } of [
    {
      name: "merged inside another one",
      pr: 993,
      via: 1024,
      owned: true,
      github: { view: VIEW_993, commits: { [MERGED_993]: [PR_1024] } },
    },
    {
      name: "closed, its commits went in with another one",
      pr: 998,
      via: 1024,
      owned: false,
      github: { view: closed(HEAD_998), commits: { [HEAD_998]: [PR_1024] } },
    },
    {
      // home-dashboard #392, into a train branch that #391 brought in.
      name: "merged into a branch that was promoted",
      pr: 392,
      via: 391,
      owned: false,
      github: {
        view: merged(MERGE, "2026-12-26T10:00:00Z", "t3/train-40"),
        promotions: [{ number: 391, ...merged(LATER, "2026-12-26T11:00:00Z") }],
        commits: {
          [LATER]: [{ ...PR_1024, number: 391, merge_commit_sha: LATER }],
          [MERGE]: [{ ...PR_1024, number: 392, base: { ref: "t3/train-40" } }],
        },
      },
    },
    {
      // A promotion that itself went in with another one, as t4 #1008 did.
      name: "merged into a branch whose promotion went in with another one",
      pr: 1007,
      via: 1024,
      owned: false,
      github: {
        view: merged(MERGE, "2027-01-02T02:00:00Z", "feat/parent"),
        promotions: [{ number: 1008, ...merged(LATER, "2027-01-02T11:38:43Z") }],
        commits: { [LATER]: [PR_1024] },
      },
    },
  ])
    it.effect(`tells its people once, when that one is recorded live: ${name}`, () => {
      const h = byHand(github);
      return Effect.gen(function* () {
        yield* TestClock.setTime(START);
        const store = yield* T4Store.T4Store;
        const key = { projectId: "p1", pr };
        if (owned) yield* store.updateRelease({ ...key, ...OWNER });
        yield* store.waitForRelease({ ...key, threadId: "t-waiter" });
        yield* T4ReleaseWatch.sweep;
        yield* T4ReleaseWatch.sweep;
        expect(h.delivered).toEqual([]);

        yield* store.updateRelease({ projectId: "p1", pr: via, state: "shipped" });
        yield* T4ReleaseWatch.sweep;
        yield* T4ReleaseWatch.sweep;
        expect(h.delivered).toEqual([
          ...(owned
            ? [{ to: "t-owner", text: expect.stringContaining(LIVE_TO_OWNER(pr, via)) }]
            : []),
          { to: "t-waiter", text: LIVE_TO_WAITER(pr, via) },
        ]);
        expect(yield* store.releaseOutcome(key)).toBe("shipped");
        expect(yield* store.releaseWaiters({})).toEqual([]);
        // One look was enough, and nothing of it stays behind.
        expect(h.gh.filter((args) => args.startsWith("pr view"))).toHaveLength(1);
        expect(yield* store.metaByPrefix("release-watch:")).toEqual(new Map());
      }).pipe(Effect.provide(h.layer));
    });

  it.effect("says that a closed PR was dropped when no other one holds its commits", () => {
    const h = byHand({ view: closed(LATER), commits: { [LATER]: [] } });
    return Effect.gen(function* () {
      yield* TestClock.setTime(START);
      const store = yield* T4Store.T4Store;
      yield* store.waitForRelease({ projectId: "p1", pr: 1039, threadId: "t-waiter" });
      yield* T4ReleaseWatch.sweep;
      yield* T4ReleaseWatch.sweep;
      expect(h.delivered).toEqual([
        { to: "t-waiter", text: expect.stringContaining("PR #1039 in t4") },
      ]);
      expect(h.delivered[0]!.text).toContain("will not ship from it");
      expect(yield* store.releaseWaiters({})).toEqual([]);
    }).pipe(Effect.provide(h.layer));
  });

  for (const { name, pr, github } of [
    {
      // #1095, docs, was live at once. Its commit contains #1094, which waited for a rollout.
      name: "it was merged by itself and a later one is live",
      pr: 1094,
      github: {
        view: merged(PR_1094.merge_commit_sha, PR_1094.merged_at),
        commits: { [PR_1094.merge_commit_sha]: [PR_1094] },
      },
    },
    {
      name: "it was closed and an open one holds its commits",
      pr: 1090,
      github: { view: closed(HEAD_998), commits: { [HEAD_998]: [PR_1096] } },
    },
    {
      name: "it was closed and its commits wait in a train branch",
      pr: 1090,
      github: {
        view: closed(HEAD_998),
        commits: { [HEAD_998]: [{ ...PR_1024, base: { ref: "t3/train-40" } }] },
      },
    },
    {
      // Another repository's PR, filed in this queue: here the number is an old one.
      name: "its number is another repository's",
      pr: 741,
      github: {
        view: closed(HEAD_998),
        commits: { [HEAD_998]: [{ ...PR_1024, merged_at: "2026-08-04T23:17:57Z" }] },
      },
    },
  ])
    it.effect(`tells nobody while ${name}`, () => {
      const h = byHand(github);
      return Effect.gen(function* () {
        yield* TestClock.setTime(START);
        const store = yield* T4Store.T4Store;
        for (const shipped of [1024, 1095])
          yield* store.updateRelease({ projectId: "p1", pr: shipped, state: "shipped" });
        yield* store.updateRelease({ projectId: "p1", pr, ...OWNER });
        yield* store.waitForRelease({ projectId: "p1", pr, threadId: "t-waiter" });
        yield* T4ReleaseWatch.sweep;
        yield* TestClock.adjust("10 minutes");
        yield* T4ReleaseWatch.sweep;
        expect(h.delivered).toEqual([]);
        expect(yield* store.releaseWaiters({})).toHaveLength(1);
      }).pipe(Effect.provide(h.layer));
    });

  for (const view of [VIEW_993, closed(MERGED_993)])
    it.effect(`reads a failed GitHub answer again after 10 minutes (${view.state})`, () => {
      const commits: Record<string, ReadonlyArray<object> | null> = { [MERGED_993]: null };
      const github: Parameters<typeof byHand>[0] = { view, commits, runs: null };
      const h = byHand(github);
      return Effect.gen(function* () {
        yield* TestClock.setTime(START);
        const store = yield* T4Store.T4Store;
        yield* store.updateRelease({ projectId: "p1", pr: 1024, state: "shipped" });
        yield* store.waitForRelease({ projectId: "p1", pr: 993, threadId: "t-waiter" });
        // Without the list of runs nobody knows how this repository is released.
        yield* T4ReleaseWatch.sweep;
        expect(h.gh.some((args) => args.startsWith("pr view"))).toBe(false);
        delete github.runs;
        yield* T4ReleaseWatch.sweep;
        commits[MERGED_993] = [PR_1024];
        yield* T4ReleaseWatch.sweep;
        expect(h.delivered).toEqual([]);
        yield* TestClock.adjust("10 minutes");
        yield* T4ReleaseWatch.sweep;
        expect(h.delivered).toEqual([{ to: "t-waiter", text: LIVE_TO_WAITER(993, 1024) }]);
      }).pipe(Effect.provide(h.layer));
    });

  it.effect("reminds of a missing production deploy only where there are such deploys", () => {
    const runs: Array<object> = [];
    const h = byHand({ view: VIEW_993, commits: { [MERGED_993]: [PR_1024] }, runs });
    return Effect.gen(function* () {
      yield* TestClock.setTime(START);
      const store = yield* T4Store.T4Store;
      yield* store.updateRelease({ projectId: "p1", pr: 993, state: "merged" });
      yield* T4ReleaseWatch.sweep;
      yield* TestClock.adjust("25 hours");
      yield* T4ReleaseWatch.sweep;
      yield* T4ReleaseGuard.sweep;
      expect(h.delivered).toEqual([]);
      // Deploys that were only missing from the newest runs.
      runs.push({
        workflowName: "Deploy Production",
        headSha: MERGE,
        updatedAt: "2027-01-02T10:00:00Z",
      });
      yield* T4ReleaseWatch.sweep;
      yield* T4ReleaseGuard.sweep;
      expect(h.delivered).toEqual([
        {
          to: "t-rm",
          text: expect.stringContaining("#993 merged and no production deploy contains it yet"),
        },
      ]);
    }).pipe(Effect.provide(h.layer));
  });

  it.effect("follows a closed PR to the deploy of the one that holds its commits", () => {
    const h = byHand({
      project: { workspaceRoot: "/srv/Code/usa-rs", title: "usa-rs" },
      view: { ...closed(HEAD_998), files: [{ path: "backend/app/lookup.py" }], changedFiles: 1 },
      commits: { [HEAD_998]: [PR_1024] },
      runs: [
        {
          databaseId: 802,
          workflowName: "Build & Deploy backend (ECR → ECS)",
          displayTitle: `automatic-backend-production:${PR_1024.merge_commit_sha}:1:1`,
          event: "workflow_dispatch",
          updatedAt: "2027-01-02T12:00:00Z",
        },
      ],
    });
    return Effect.gen(function* () {
      yield* TestClock.setTime(START);
      const store = yield* T4Store.T4Store;
      yield* store.waitForRelease({ projectId: "p1", pr: 998, threadId: "t-waiter" });
      yield* T4ReleaseWatch.sweep;
      expect(h.delivered).toEqual([{ to: "t-waiter", text: LIVE_TO_WAITER(998, 1024, "usa-rs") }]);
    }).pipe(Effect.provide(h.layer));
  });
});

it.effect("waits for the backend revision when a frontend ran first on the same train", () =>
  Effect.gen(function* () {
    const revision = "4021596a3152f3b7423baec5b6780c4801dade6e";
    const head = "3d38f751301d0f6806094353463201f175b25596";
    const runs: object[] = [
      {
        databaseId: 27,
        workflowName: "Deploy Frontend Dashboard Production",
        headSha: revision,
        event: "workflow_dispatch",
        displayTitle: `automatic-dashboard-production:${revision}:2:1`,
      },
    ];
    const h = harness({
      runs,
      row: { pr: 6441 },
      prState: {
        state: "MERGED",
        mergedAt: "2026-12-01T10:05:00Z",
        baseRefName: "main",
        mergeCommit: { oid: revision },
        files: [{ path: "backend/app/lookup.py" }],
      },
    });
    yield* TestClock.setTime(Date.parse("2026-12-01T12:00:00Z"));
    yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
    expect(h.updates).toEqual([]);
    expect(h.delivered).toEqual([]);
    runs.push({
      databaseId: 49347194410,
      workflowName: "Build & Deploy backend (ECR → ECS)",
      headSha: head,
      event: "workflow_dispatch",
      displayTitle: `automatic-backend-production:${revision}:49340094082:1`,
    });
    yield* T4ReleaseWatch.sweep.pipe(Effect.provide(h.layer));
    expect(h.updates).toMatchObject([
      { pr: 6441, releaseId: "run:49347194410", deployedSha: revision },
    ]);
    expect(h.delivered.map((d) => d.to)).toEqual(["t-owner", "t-waiter"]);
  }),
);
