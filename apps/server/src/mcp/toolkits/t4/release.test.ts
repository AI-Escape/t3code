import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as Quiescence from "@t3tools/shared/Quiescence";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as ServerConfig from "../../../config.ts";
import { McpSchema, McpServer } from "effect/ai";
import { describe } from "vite-plus/test";

import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../../../processRunner.ts";
import * as Project from "../../../project/ProjectService.ts";
import * as T4Config from "../../../t4/T4Config.ts";
import * as T4Delivery from "../../../t4/T4Delivery.ts";
import * as T4Ledger from "../../../t4/T4Ledger.ts";
import * as ScheduledTasks from "../../../scheduledTasks/ScheduledTaskService.ts";
import * as T4ReleaseGuard from "../../../t4/T4ReleaseGuard.ts";
import * as T4Releases from "../../../t4/T4Releases.ts";
import * as T4ReplyWatch from "../../../t4/T4ReplyWatch.ts";
import * as T4RunWatch from "../../../t4/T4RunWatch.ts";
import * as T4Sql from "../../../t4/T4Sql.ts";
import * as T4Store from "../../../t4/T4Store.ts";
import * as McpHttpServer from "../../McpHttpServer.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../../McpToolAccess.testkit.ts";
import { prOfHandoff, releaseNotice } from "./handlers.ts";

describe("t4 release queue helpers", () => {
  it("finds the PR an owner's handoff names and prefers owned PRs over unrelated references (AI-558)", () => {
    expect(prOfHandoff("PR #2340 is green, merge word given (USA-1653)")).toBe(2340);
    expect(
      prOfHandoff("Fixes the #12 regression: https://github.com/o/r/pull/2401 - merge when green"),
    ).toBe(2401);
    expect(prOfHandoff("#57 ready")).toBe(57);
    expect(prOfHandoff("Fork PR 108 is green")).toBe(108);
    expect(prOfHandoff("ready to release, see the branch")).toBeUndefined();
    expect(prOfHandoff("color &#35; entity")).toBeUndefined();
    expect(
      T4Releases.prsOfHandoff(
        "#6946 is on main at c4da2b2fc4. Include both fixes in #6734 (also PR 6734).",
      ),
    ).toEqual([6946, 6734]);
    expect(
      T4Releases.releasePrForOwner(
        "#6946 is on main at c4da2b2fc4. Include both fixes in #6734.",
        new Set([6734]),
      ),
    ).toBe(6734);
    expect(
      T4Releases.releasePrForOwner(
        "#6946 is on main. Please rebase and re-run checks.",
        new Set([6734]),
        "PR #6734 is green",
      ),
    ).toBe(6734);
    const named = (state: string) =>
      T4Releases.handedOffPr("PR #1038 is green, for the same restart as #1036.", [
        { ...linkedIn("acme/app", 1036), snapshot: { state } } as never,
      ])?.pr;
    expect(named("open")).toBe(1036);
    expect(named("merged")).toBe(1038);
    expect(named("closed")).toBe(1038);
  });

  it("writes one notice per owner and state", () => {
    expect(releaseNotice("staging", [12], null)).toBe(
      "staging: PR #12 is on staging. Verify there. Don't settle yet: `shipped:` comes when it is live.",
    );
    expect(releaseNotice("shipped", [12, 14], null)).toBe(
      "shipped: PRs #12, #14 live in production. Verify, close your Linear.",
    );
    expect(releaseNotice("failed", [9], "Backend tests: test_quotes fails on main")).toBe(
      "release failed on your PR #9: Backend tests: test_quotes fails on main",
    );
  });

  it("deduplicates identical trimmed release notes while preserving order", () => {
    expect(
      T4Releases.joinReleaseNotes([
        { note: "Live in production through the combined t4 release." },
        { note: "Live in production through the combined t4 release.  " },
        { note: null },
        { note: "   " },
        { note: "Second distinct note." },
        { note: "Live in production through the combined t4 release." },
      ]),
    ).toBe("Live in production through the combined t4 release. Second distinct note.");
    expect(T4Releases.joinReleaseNotes([{ note: null }, { note: "  " }])).toBeNull();
  });
});

const OWNER = ThreadId.make("t4-owner-0001");
const OTHER = ThreadId.make("t4-owner-0002");
const WAITER = ThreadId.make("t4-waiter-0001");
const RM = ThreadId.make("t4-rm-0001");
const CHILD = ThreadId.make("t4-child-0001");
const BRANCH_PM = ThreadId.make("t4-pm-0001");
const CHILD2 = ThreadId.make("t4-child-0002");
const LAUNCHER_PM = ThreadId.make("t4-pm-0002");
const CROSS_PARENT = ThreadId.make("t4-parent-cross");
const GRANDCHILD = ThreadId.make("t4-grandchild-0001");
const MID_PARENT = ThreadId.make("t4-midparent-0001");
const RM_CHILD = ThreadId.make("t4-rm-child-0001");
const SHARED_CHILD = ThreadId.make("t4-shared-child-0001");
const CROSS_PM = ThreadId.make("t4-pm-cross");
const HELPER = ThreadId.make("t4-helper-0001");
const OTHER_PROJECT = ProjectId.make("project:other-pm");
const THEME_PROJECT = ProjectId.make("project:theme");
const THEME_RM = ThreadId.make("t4-theme-rm-0001");
const TWO_REPOS = ThreadId.make("t4-two-repos-0001");
const linkedIn = (repository: string, number: number) => ({
  host: "github.com",
  repository,
  number,
  url: `https://github.com/${repository}/pull/${number}`,
  source: "agent",
  linkedAt: "2026-12-30T00:00:00.000Z",
  snapshot: { state: "open", baseBranch: "main" },
  stack: null,
  watch: { startedAt: "2026-12-30T00:00:00.000Z" },
});
const linkedTo = (number: number, baseBranch: string) => ({
  host: "github.com",
  repository: "acme/app",
  number,
  url: `https://github.com/acme/app/pull/${number}`,
  source: "agent",
  linkedAt: "2026-11-24T00:00:00.000Z",
  snapshot: { baseBranch },
  stack: null,
});
const shells = new Map([
  [
    OWNER,
    {
      ...McpToolAccessTestkit.liveThreadShell(OWNER),
      title: "USA-9 Fix",
      pullRequests: [
        {
          host: "github.com",
          repository: "acme/app",
          number: 2340,
          url: "https://github.com/acme/app/pull/2340",
          source: "agent",
          linkedAt: "2026-11-21T00:00:00.000Z",
          snapshot: null,
          stack: null,
          watch: { startedAt: "2026-11-21T00:00:00.000Z" },
        },
      ],
    } as never,
  ],
  [OTHER, { ...McpToolAccessTestkit.liveThreadShell(OTHER), title: "USA-10 Other" }],
  [WAITER, { ...McpToolAccessTestkit.liveThreadShell(WAITER), title: "USA-455 Waits" }],
  [
    CHILD,
    {
      ...McpToolAccessTestkit.liveThreadShell(CHILD),
      title: "USA-3188 Viewer",
      pullRequests: [linkedTo(4257, "feature/edi")],
    } as never,
  ],
  [
    BRANCH_PM,
    {
      ...McpToolAccessTestkit.liveThreadShell(BRANCH_PM),
      title: "USA-3133 EDI",
      branch: "feature/edi",
      worktreePath: "/t3/worktrees/edi",
    },
  ],
  [
    CHILD2,
    {
      ...McpToolAccessTestkit.liveThreadShell(CHILD2),
      title: "USA-20 Piece",
      pullRequests: [linkedTo(4300, "feature/other")],
    } as never,
  ],
  [
    LAUNCHER_PM,
    {
      ...McpToolAccessTestkit.liveThreadShell(LAUNCHER_PM),
      title: "PM: USA-19 Program",
      branch: "session/program",
      worktreePath: "/t3/worktrees/program",
    },
  ],
  [
    CROSS_PARENT,
    {
      ...McpToolAccessTestkit.liveThreadShell(CROSS_PARENT),
      projectId: OTHER_PROJECT,
      title: "Home dashboard rollout",
    },
  ],
  [
    MID_PARENT,
    {
      ...McpToolAccessTestkit.liveThreadShell(MID_PARENT),
      title: "Sub-PM: batch 1",
    },
  ],
  [
    GRANDCHILD,
    {
      ...McpToolAccessTestkit.liveThreadShell(GRANDCHILD),
      title: "AI-232 Child fix",
    },
  ],
  [
    RM_CHILD,
    {
      ...McpToolAccessTestkit.liveThreadShell(RM_CHILD),
      title: "Fix merge conflict",
    },
  ],
  [
    SHARED_CHILD,
    {
      ...McpToolAccessTestkit.liveThreadShell(SHARED_CHILD),
      title: "USA-30 Theme",
      pullRequests: [
        linkedTo(4400, "staging"),
        linkedTo(4401, "staging"),
        linkedTo(4402, "feature/parts"),
        linkedTo(4403, "feature/edi"),
        linkedTo(4404, "main"),
      ],
    } as never,
  ],
  [
    CROSS_PM,
    {
      ...McpToolAccessTestkit.liveThreadShell(CROSS_PM),
      projectId: OTHER_PROJECT,
      title: "PM: USA-29 Parts",
      branch: "feature/parts",
      worktreePath: "/t3/worktrees/parts",
    },
  ],
  [
    HELPER,
    {
      ...McpToolAccessTestkit.liveThreadShell(HELPER),
      title: "Check the EDI mapping",
      branch: "feature/edi",
      worktreePath: "/t3/worktrees/edi",
      lineage: {
        rootThreadId: BRANCH_PM,
        parentThreadId: BRANCH_PM,
        relationshipToParent: "subagent" as const,
      },
    },
  ],
  [
    RM,
    {
      ...McpToolAccessTestkit.liveThreadShell(RM),
      title: "Release manager — app",
    },
  ],
  [
    THEME_RM,
    {
      ...McpToolAccessTestkit.liveThreadShell(THEME_RM),
      title: "Release manager — theme",
      projectId: THEME_PROJECT,
    },
  ],
  [
    TWO_REPOS,
    {
      ...McpToolAccessTestkit.liveThreadShell(TWO_REPOS),
      title: "USA-77 Works in two repositories",
      pullRequests: [
        linkedIn("acme/app", 31),
        linkedIn("acme/theme", 12),
        linkedIn("acme/app", 50),
        linkedIn("acme/theme", 50),
      ] as unknown as OrchestrationV2ThreadShell["pullRequests"],
    },
  ],
]);

const projectRow = (id: ProjectId, name: string, origin?: object) => ({
  id,
  title: name,
  workspaceRoot: `/srv/Code/${name}`,
  repositoryIdentity: {
    canonicalKey: `github.com/acme/${name}`,
    locator: {
      source: "git-remote",
      remoteName: "origin",
      remoteUrl: `https://github.com/acme/${name}.git`,
    },
    provider: "github",
    owner: "acme",
    name,
    ...origin,
  },
});
const projectRows = [
  projectRow(McpToolAccessTestkit.liveThreadShell(OWNER).projectId, "app"),
  // A fork: its own pull requests are on `origin`, next to the `upstream` it follows.
  projectRow(THEME_PROJECT, "theme-upstream", {
    origin: {
      canonicalKey: "github.com/acme/theme",
      remoteUrl: "https://github.com/acme/theme.git",
    },
  }),
];

const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "t4-release", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "t4-release", version: "1" },
  },
  getClient: Effect.die("unused"),
});

const scopeOf = (threadId: ThreadId): McpInvocationContext.McpInvocationScope => ({
  environmentId: EnvironmentId.make("t4-release-env"),
  requestNamespace: `t4-release-${threadId}`,
  thread: {
    threadId,
    providerSessionId: `session-${threadId}`,
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  issuedAt: 0,
  capabilities: new Set(["orchestration"]),
});

const delivered: Array<{ to: string; text: string; notice: boolean; patient: boolean }> = [];
let deliveryFails = false;
let duringDelivery: Effect.Effect<void> = Effect.void;
const dispatched: Array<{ type: string; threadId?: string; number?: number; watching?: boolean }> =
  [];
const threadRecords = new Map<
  string,
  {
    readonly messages: ReadonlyArray<Record<string, unknown>>;
    readonly runtimeRequests: ReadonlyArray<Record<string, unknown>>;
    readonly turnItems: ReadonlyArray<Record<string, unknown>>;
  }
>();

const ledgerLayer = Layer.effect(
  T4Ledger.T4Ledger,
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    const world = () =>
      store.openHandoffs().pipe(
        Effect.orDie,
        Effect.map((open) => ({
          threads: [...shells.values()],
          byId: new Map([...shells.entries()].map(([id, shell]) => [id as string, shell])),
          releaseManagers: new Set<string>([RM, THEME_RM]),
          open,
          live: open,
        })),
      );
    return T4Ledger.T4Ledger.of({
      world,
      worldForOpenHandoffs: world,
      isReleaseManager: (_world: unknown, thread: { readonly id: string }) =>
        thread.id === RM || thread.id === THEME_RM,
      findReleaseManager: (_world: unknown, projectId: string) =>
        Effect.succeed(shells.get(projectId === THEME_PROJECT ? THEME_RM : RM)),
    } as never);
  }),
);

const layerOn = <E, R>(sql: Layer.Layer<SqlClient.SqlClient, E, R>) =>
  McpHttpServer.layerT4Toolkit.pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(ledgerLayer),
    Layer.provideMerge(T4Store.layer),
    Layer.provideMerge(sql),
    Layer.provideMerge(
      Layer.mergeAll(
        Layer.mock(ThreadManagement.ThreadManagementService)({
          getThreadShell: (id) => Effect.succeed(shells.get(id as ThreadId) ?? null),
          getProjectThreadRecords: (thread) => {
            const found = threadRecords.get(`${thread.projectId}:${thread.threadId}`);
            return found === undefined
              ? Effect.fail("no records" as never)
              : Effect.succeed(found as never);
          },
          dispatch: (command) =>
            Effect.sync(() => {
              dispatched.push(command as never);
              return {} as never;
            }),
        }),
        Layer.mock(T4Delivery.T4Delivery)({
          deliver: (input) =>
            Effect.suspend(() => {
              if (deliveryFails)
                return Effect.fail(new T4Delivery.T4DeliveryError({ message: "box asleep" }));
              delivered.push({
                to: input.target.id,
                text: input.text,
                notice: input.notice === true,
                patient: input.patient === true,
              });
              return duringDelivery.pipe(
                Effect.as({ delivery: "started", how: "started a turn" } as never),
              );
            }),
        }),
        Layer.mock(Project.ProjectService)({
          getById: (id) =>
            Effect.succeedSome(
              (projectRows.find((project) => project.id === id) ?? {
                id,
                title: "app",
                workspaceRoot: "/srv/Code/app",
              }) as never,
            ),
          listShells: () => Effect.succeed(projectRows as never),
          // One per page, so a lookup that stops at the first page misses a project.
          listPage: ({ cursor }) =>
            Effect.succeed({
              projects: projectRows.slice(cursor, cursor + 1),
              nextCursor: cursor + 1 < projectRows.length ? cursor + 1 : null,
            } as never),
        }),
        Layer.mock(ThreadLaunch.ThreadLaunchService)({}),
        Layer.mock(T4RunWatch.T4RunWatch)({ watchingThreads: Effect.succeed(new Set<string>()) }),
        Layer.mock(ScheduledTasks.ScheduledTaskService)({
          list: () => Effect.succeed({ tasks: [] } as never),
        }),
        Layer.mock(T4ReplyWatch.T4ReplyWatch)({}),
        Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
      ),
    ),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
const layer = layerOn(T4Sql.layerMemory);
// Only on a real file do other calls run between two statements of one.
const layerFile = layerOn(T4Sql.layer).pipe(
  Layer.provide(ServerConfig.layerTest("/work", { prefix: "t4-handoff-" })),
  Layer.provide(NodeServices.layer),
);

const call = (as: ThreadId, name: string, args: Record<string, unknown>) =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({ name, arguments: args })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scopeOf(as)),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    const text = result.content[0];
    const body =
      result.structuredContent ?? (text?.type === "text" ? JSON.parse(text.text) : undefined);
    return { isError: result.isError === true, body: result.structuredContent ?? body } as {
      isError: boolean;
      body: any;
    };
  });

it.effect(
  "decision search ranks all matching terms before slicing and recovers full questions on demand",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      yield* sql`CREATE TABLE orchestration_v2_projection_runtime_requests (
      thread_id TEXT, node_id TEXT, kind TEXT, status TEXT, resolved_at TEXT, payload_json TEXT)`;
      yield* sql`CREATE TABLE orchestration_v2_projection_turn_items (
      node_id TEXT, type TEXT, payload_json TEXT)`;
      const fullQuestion = "Review ".repeat(5000) + "Oura Home";
      const entries = [
        {
          id: "older",
          time: "2026-01-01T01:00:00.000Z",
          question: fullQuestion,
          answer: "Health rule",
        },
        { id: "newer", time: "2026-01-01T02:00:00.000Z", question: "Health", answer: "Newer note" },
        {
          id: "pick",
          time: "2026-01-01T03:00:00.000Z",
          question: "Health Oura Home",
          answer: "Approve",
        },
        {
          id: "conditional",
          time: "2026-01-01T04:00:00.000Z",
          question: "Try the new layout?",
          answer: "Approve\n\nFor one week only.",
        },
      ];
      for (const entry of entries) {
        yield* sql`INSERT INTO orchestration_v2_projection_runtime_requests VALUES (${OWNER}, ${entry.id},
        'user_input', 'resolved', ${entry.time}, ${JSON.stringify({ id: entry.id, answers: { "0": entry.answer } })})`;
        yield* sql`INSERT INTO orchestration_v2_projection_turn_items VALUES (${entry.id}, 'user_input_request',
        ${JSON.stringify({ requestId: entry.id, questions: [{ id: "0", question: entry.question, options: [{ label: "Approve" }] }] })})`;
      }
      const history = yield* call(OWNER, "t3_decisions", { picks: true });
      expect(history.body).toMatchObject({
        decisions: [
          { answer: "Approve\n\nFor one week only.", isNote: true },
          { answer: "Approve", isNote: false },
          { answer: "Newer note", isNote: true },
          { answer: "Health rule", isNote: true },
        ],
        omittedPicks: 0,
      });
      const compact = yield* call(OWNER, "t3_decisions", { search: "HEALTH oura home", limit: 1 });
      expect(compact.body).toMatchObject({
        decisions: [{ answer: "Health rule", question: fullQuestion.slice(0, 160) }],
        omittedPicks: 1,
        truncated: true,
      });
      expect(compact.body.decisions).toHaveLength(1);
      const all = yield* call(OWNER, "t3_decisions", { search: "Health Oura Home" });
      expect(all.body.decisions.map((row: { answer: string }) => row.answer)).toEqual([
        "Health rule",
        "Newer note",
      ]);
      const full = yield* call(OWNER, "t3_decisions", { search: "Health Oura Home", full: true });
      expect(full.body.truncated).toBe(true);
      const fs = yield* FileSystem.FileSystem;
      const saved = yield* fs.readFileString(full.body.fullOutput.path);
      expect(JSON.parse(saved)).toMatchObject({
        decisions: [{ question: fullQuestion, answer: "Health rule" }, { answer: "Newer note" }],
        omittedPicks: 1,
        truncated: false,
      });
      const stat = yield* fs.stat(full.body.fullOutput.path);
      expect(stat.mode & 0o777).toBe(0o600);
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provideMerge(
            ServerConfig.layerTest(process.cwd(), { prefix: "t3-decisions-test-" }),
          ),
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
);

it.effect(
  "an owner's handoff queues its PR; the release manager moves it and owners hear once",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const handoff = yield* call(OWNER, "t3_handoff", {
        message: "PR #2340 is green - merge word given (USA-9)",
      });
      expect(handoff.isError).toBe(false);
      expect(handoff.body.notes).toContain("PR #2340 is in the release manager's queue");
      // The release manager rides the PR now: the owner's watch ends with the handoff (AI-125).
      expect(dispatched).toMatchObject([
        { type: "thread.pull-request.watch", threadId: OWNER, number: 2340, watching: false },
      ]);
      expect(handoff.body.notes).toContain(
        "stopped watching #2340 - the release manager rides it now; no need to unwatch",
      );

      const queued = yield* call(RM, "release_queue", {});
      expect(queued.body.entries).toMatchObject([
        { pr: 2340, state: "queued", issue: "USA-9", owner: "USA-9 Fix (owner-00)", changed: true },
      ]);
      const detail = yield* call(RM, "release_queue", { detail: true });
      expect(detail.body.entries[0]).toMatchObject({ owner: { title: "USA-9 Fix" } });
      // Read again with nothing moved: the rows say so.
      const again = yield* call(RM, "release_queue", {});
      expect(again.body.entries[0].changed).toBe(false);
      expect(again.body.notes[0]).toMatch(/^nothing changed since your last read/);

      // Another owner's PR, and a thread waiting on a PR it doesn't own.
      yield* call(OTHER, "t3_handoff", { message: "PR #2399 ready, merge word given" });
      const waiting = yield* call(WAITER, "release_queue", { waitFor: { pr: 2340 } });
      expect(waiting.body.notes[0]).toMatch(/^waiting on PR #2340 in app/);
      // Owners see their own PRs (and the ones they wait on), not the whole queue.
      const mine = yield* call(OWNER, "release_queue", {});
      expect(mine.body.entries.map((e: { pr: number }) => e.pr)).toEqual([2340]);
      expect(mine.body.notes).toContain(
        "1 other PR in this project's queue not shown - pass `all` to see the whole queue",
      );
      const theirs = yield* call(WAITER, "release_queue", {});
      expect(theirs.body.entries.map((e: { pr: number }) => e.pr)).toEqual([2340]);
      const everything = yield* call(OWNER, "release_queue", { all: true });
      expect(everything.body.entries.map((e: { pr: number }) => e.pr)).toEqual([2340, 2399]);

      // Owners can read the queue but not move it.
      const refused = yield* call(OWNER, "release_queue", {
        prs: [{ pr: 2340, state: "shipped" }],
      });
      expect(refused.isError).toBe(true);

      delivered.length = 0;
      yield* call(RM, "release_queue", {
        prs: [{ pr: 2340, state: "merged", commit: "abc1234" }],
      });
      expect(delivered).toEqual([]);

      // A hand-merged PR of the same owner rides the same train: one message for both.
      const staged = yield* call(RM, "release_queue", {
        prs: [
          { pr: 2340, state: "staging" },
          { pr: 2341, state: "staging", owner: "USA-9 Fix" },
        ],
      });
      // AI-177: staging reaches no one - owners and waiters hear only that it is live.
      expect(staged.body.notified).toEqual([]);
      expect(delivered).toHaveLength(0);
      expect((yield* store.openHandoffs()).map((h) => h.fromThreadId)).toEqual([OWNER, OTHER]);

      const failedWithoutNote = yield* call(RM, "release_queue", {
        prs: [{ pr: 2341, state: "failed" }],
      });
      expect(failedWithoutNote.isError).toBe(true);
      // A failed train tells no one and keeps the release manager's debt to the owner open.
      const failed = yield* call(RM, "release_queue", {
        prs: [{ pr: 2341, state: "failed", note: "deploy job timed out" }],
      });
      expect(failed.body.notified).toEqual([]);
      expect(delivered).toHaveLength(0);
      expect((yield* store.openHandoffs()).map((h) => h.fromThreadId)).toEqual([OWNER, OTHER]);

      const shipped = yield* call(RM, "release_queue", {
        prs: [
          {
            pr: 2340,
            state: "shipped",
            commit: "b".repeat(40),
            note: "Live in production through the combined t4 release.",
          },
          {
            pr: 2341,
            state: "shipped",
            note: "Live in production through the combined t4 release. ",
          },
        ],
      });
      expect(shipped.body.notified).toEqual([
        'shipped: "USA-9 Fix" (#2340, #2341)',
        'shipped (waiting): "USA-455 Waits" (#2340)',
      ]);
      // shipped answers the owner's handoff but asks nothing: it waits for a running turn too.
      expect(delivered[0]).toMatchObject({ to: OWNER, patient: true });
      expect(delivered[0]!.text).toContain("answers your handoff");
      expect(delivered[0]!.text).toContain(
        "shipped: PRs #2340, #2341 live in production. Verify, close your Linear. Live in production through the combined t4 release.",
      );
      expect(
        delivered[0]!.text.split("Live in production through the combined t4 release.").length - 1,
      ).toBe(1);
      expect(delivered[1]!.text).toContain("You are no longer waiting on it");
      expect((yield* store.openHandoffs()).map((h) => h.fromThreadId)).toEqual([OTHER]);
      expect(yield* store.releaseWaiters({ threadId: WAITER })).toEqual([]);
      // A write answers with the rows it wrote and a count, not the queue again (AI-125).
      expect(shipped.body.entries.map((e: { pr: number }) => e.pr)).toEqual([2340, 2341]);
      expect(shipped.body.notes).toContain("your queue: 1 open (1 queued)");
      const recent = yield* call(RM, "release_queue", { all: true });
      expect(recent.body.entries.map((e: { pr: number }) => e.pr)).toEqual([2340, 2341, 2399]);
      expect(recent.body.entries[0]).toMatchObject({ commit: "abc1234", state: "shipped" });
      const batch = yield* store.releaseQueue({ ownerThreadId: OWNER, shippedSince: "" });
      expect(batch).toMatchObject([
        { pr: 2340, commitSha: "abc1234", deployedSha: "b".repeat(40) },
        { pr: 2341, deployedSha: null },
      ]);
      const history = yield* store.releaseHistory({ limit: 1 });
      expect(history).toMatchObject({
        releases: [{ confirmed: true, items: [{ pr: 2340 }, { pr: 2341 }] }],
        hasMore: false,
      });

      // A PR that will not ship from here is dropped: it leaves the queue, its owner's handoff is
      // answered and its waiters hear it, instead of sitting held for days.
      yield* call(WAITER, "release_queue", { waitFor: { pr: 2399 } });
      const dropped = yield* call(RM, "release_queue", {
        prs: [{ pr: 2399, state: "dropped", note: "Withdrawn at your request." }],
      });
      expect(dropped.body.entries).toMatchObject([{ pr: 2399, state: "dropped" }]);
      expect(dropped.body.notes).toContain("your queue is now empty");
      expect(delivered[2]).toMatchObject({ to: OTHER, notice: true });
      expect(delivered[2]!.text).toContain(
        "dropped: PR #2399 left the release queue and will not ship from it: Withdrawn at your request. Nothing more to do for it there.",
      );
      expect(delivered[3]).toMatchObject({ to: WAITER });
      expect(delivered[3]!.text).toContain("You are no longer waiting on it");
      expect(yield* store.openHandoffs()).toEqual([]);
      expect(yield* store.releaseWaiters({ threadId: WAITER })).toEqual([]);
      const after = yield* call(RM, "release_queue", { all: true });
      expect(after.body.entries.map((e: { pr: number }) => e.pr)).toEqual([2340, 2341]);
      const dropAgain = yield* call(RM, "release_queue", { prs: [{ pr: 2399, state: "dropped" }] });
      expect(dropAgain.body.notes).toContain("PR #2399 was not in the queue - nothing to drop");

      // A separate call at the same instant forms a new release. A retried PR stays in its original group.
      const repeated = yield* call(RM, "release_queue", {
        prs: [
          { pr: 2340, state: "shipped" },
          { pr: 2342, state: "shipped" },
        ],
      });
      expect(repeated.body.notified).toEqual([]);
      const tied = yield* store.releaseHistory({ limit: 1 });
      expect(tied.releases).toHaveLength(2);
      expect(tied.releases).toContainEqual(history.releases[0]);
      expect(tied.hasMore).toBe(false);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "a handoff to the release manager carries its queue and no footer, and runs once per key",
  () =>
    Effect.gen(function* () {
      delivered.length = 0;
      const message = "PR #77 is green - merge word given (USA-9)";
      const first = yield* call(OWNER, "t3_handoff", { message });
      expect(first.isError).toBe(false);
      expect(delivered).toHaveLength(1);
      const text = delivered[0]!.text;
      expect(text).toMatch(/^\(t4: Your queue: \d+ open - .*#77 queued/);
      expect(text).toContain("You owe 1 thread an answer");
      expect(text).not.toContain("t3_owed` lists what you still owe");

      // The same handoff again (a retry after a cut connection) is not sent twice.
      const repeat = yield* call(OWNER, "t3_handoff", { message });
      expect(repeat.isError).toBe(false);
      expect(repeat.body.notes[0]).toMatch(/^already handed over .* with this same message/);
      expect(delivered).toHaveLength(1);
      const keyed = yield* call(OWNER, "t3_handoff", {
        message: "PR #78 too",
        clientRequestId: "k1",
      });
      const keyedAgain = yield* call(OWNER, "t3_handoff", {
        message: "PR #78 too (retry)",
        clientRequestId: "k1",
      });
      expect(keyed.isError).toBe(false);
      expect(keyedAgain.body.notes[0]).toMatch(/clientRequestId - not sent again$/);
      expect(delivered).toHaveLength(2);

      // Nor is the same one sent twice at the same moment.
      const pair = { message: "PR #79 is green" };
      yield* Effect.all([call(OWNER, "t3_handoff", pair), call(OWNER, "t3_handoff", pair)], {
        concurrency: 2,
      });
      expect(delivered).toHaveLength(3);
    }).pipe(Effect.provide(layerFile)),
);

it.effect(
  "a PR merged into a feature branch reaches its owner, the thread on that branch and waiters",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      delivered.length = 0;
      yield* call(CHILD, "t3_handoff", { message: "PR #4257 green, into feature/edi (USA-3188)" });
      yield* call(WAITER, "release_queue", { waitFor: { pr: 4257 } });
      delivered.length = 0;
      const merged = yield* call(RM, "release_queue", {
        prs: [{ pr: 4257, state: "merged", commit: "c0c4dbae54aa", note: "Squash merged." }],
      });
      expect(merged.body.notified).toEqual([
        'merged: "USA-3188 Viewer" (#4257)',
        'merged into feature/edi: "USA-3133 EDI" (#4257)',
        'merged (waiting): "USA-455 Waits" (#4257)',
      ]);
      expect(delivered.map((d) => d.to)).toEqual([CHILD, BRANCH_PM, WAITER]);
      expect(delivered[0]!.text).toContain(
        'merged: PR #4257 ("USA-3188 Viewer") at c0c4dbae54 into `feature/edi` - no release ride.',
      );
      expect(delivered[0]!.text).toContain("answers your handoff");
      expect(delivered[1]!.text).toContain(
        'merged into your branch `feature/edi`: PR #4257 ("USA-3188 Viewer") at c0c4dbae54. Bring it into your checkout.',
      );
      expect(delivered[2]!.text).toContain("which you are waiting on, merged into `feature/edi`");
      // The owner's handoff is answered: the release manager no longer owes it.
      expect((yield* store.openHandoffs()).some((h) => h.fromThreadId === CHILD)).toBe(false);

      // No thread on the branch: the PM that launched the owner hears it instead.
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: LAUNCHER_PM,
        fromTitle: "PM: USA-19 Program",
        toThreadId: CHILD2,
        projectId: McpToolAccessTestkit.liveThreadShell(CHILD2).projectId,
        summary: "Own USA-20",
      });
      delivered.length = 0;
      const fallback = yield* call(RM, "release_queue", {
        prs: [{ pr: 4300, state: "merged", owner: "USA-20 Piece" }],
      });
      expect(fallback.body.notified).toEqual([
        'merged: "USA-20 Piece" (#4300)',
        'merged into feature/other: "PM: USA-19 Program" (#4300)',
      ]);

      // A merge into the release branch tells no one yet: staging and shipped do.
      delivered.length = 0;
      yield* call(RM, "release_queue", {
        prs: [{ pr: 4301, state: "merged", owner: "USA-9 Fix" }],
      });
      expect(delivered).toEqual([]);
    }).pipe(Effect.provide(layer)),
);

it.effect("a merge into a shared branch reaches no PM who only launched its owner (AI-896)", () =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    // Most release managers have no branch recorded, so theirs cannot tell a shared base apart.
    expect(shells.get(RM)!.branch).toBeNull();
    yield* store.recordHandoff({
      kind: "spawn",
      fromThreadId: CROSS_PM,
      fromTitle: "PM: USA-29 Parts",
      toThreadId: SHARED_CHILD,
      projectId: McpToolAccessTestkit.liveThreadShell(SHARED_CHILD).projectId,
      summary: "Own USA-30",
    });
    yield* call(WAITER, "release_queue", { waitFor: { pr: 4400 } });
    const merge = (pr: number) => {
      delivered.length = 0;
      return call(RM, "release_queue", { prs: [{ pr, state: "merged", owner: "USA-30 Theme" }] });
    };

    const shared = yield* merge(4400);
    expect(shared.body.notified).toEqual([
      'merged: "USA-30 Theme" (#4400)',
      'merged (waiting): "USA-455 Waits" (#4400)',
    ]);
    expect(delivered.map((d) => d.to)).toEqual([SHARED_CHILD, WAITER]);
    expect(delivered[0]!.text).toContain(
      "into `staging`. Stay; your issue closes when that branch ships.",
    );
    expect(shared.body.notes.join("\n")).not.toContain("no open thread works on");

    // A thread whose own checkout is on the shared branch still hears it.
    yield* Effect.acquireUseRelease(
      Effect.sync(() => {
        const other = shells.get(OTHER)!;
        shells.set(OTHER, { ...other, branch: "staging", worktreePath: "/t3/worktrees/staging" });
        return other;
      }),
      () =>
        Effect.gen(function* () {
          const onStaging = yield* merge(4401);
          expect(onStaging.body.notified).toEqual([
            'merged: "USA-30 Theme" (#4401)',
            'merged into staging: "USA-10 Other" (#4401)',
          ]);
        }),
      (other) => Effect.sync(() => shells.set(OTHER, other)),
    );

    // A feature branch still reaches its PM, in another project too.
    const feature = yield* merge(4402);
    expect(feature.body.notified).toEqual([
      'merged: "USA-30 Theme" (#4402)',
      'merged into feature/parts: "PM: USA-29 Parts" (#4402)',
    ]);

    // A helper agent shares its parent's checkout: only the parent hears it.
    const besideHelper = yield* merge(4403);
    expect(besideHelper.body.notified).toEqual([
      'merged: "USA-30 Theme" (#4403)',
      'merged into feature/edi: "USA-3133 EDI" (#4403)',
    ]);

    yield* merge(4404);
    expect(delivered).toEqual([]);
  }).pipe(Effect.provide(layer)),
);

it.effect(
  "a child handoff to the release manager carries its parent's verified approval when the child has none (AI-232)",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const projectId = McpToolAccessTestkit.liveThreadShell(OWNER).projectId;
      const at = DateTime.makeUnsafe("2026-12-08T05:00:00.000Z");
      const earlier = DateTime.makeUnsafe("2026-12-08T04:55:00.000Z");
      threadRecords.clear();

      // Cross-project parent holds both a resolved card answer (+ its async-answer echo) and a typed message.
      threadRecords.set(`${OTHER_PROJECT}:${CROSS_PARENT}`, {
        runtimeRequests: [
          {
            id: "req-plan-1",
            kind: "user_input",
            status: "resolved",
            resolvedAt: at,
            answers: { q1: "Approve" },
          },
        ],
        turnItems: [
          {
            type: "user_input_request",
            requestId: "req-plan-1",
            questions: [{ id: "q1", header: "Plan", question: "Ship all 5 batches?" }],
          },
        ],
        messages: [
          {
            id: "async-answer:req-plan-1",
            role: "user",
            createdBy: "user",
            text: "> Ship all 5 batches?\nApprove",
            createdAt: at,
          },
          {
            id: "msg-user-1",
            role: "user",
            createdBy: "user",
            text: "Approve all 5 batches",
            createdAt: earlier,
          },
        ],
      });

      // The dashboard also creates user-role launches without any user notes.
      threadRecords.set(`${projectId}:${CHILD2}`, {
        runtimeRequests: [],
        turnItems: [],
        messages: [
          {
            id: "msg-import",
            role: "user",
            createdBy: "user",
            text: "Own T4-1 end to end: Always ship\n\nNotes from the user for this task:\n\n(none)",
            createdAt: at,
          },
          {
            id: "msg-launch",
            role: "user",
            createdBy: "agent",
            senderThreadId: CROSS_PARENT,
            text: "Own PR #49",
            createdAt: at,
          },
          {
            id: "msg-pr-watch",
            role: "user",
            createdBy: "user",
            notification: { source: { kind: "monitor" }, outcome: "updated", summary: "merged" },
            text: "Pull request #59 was merged",
            createdAt: at,
          },
        ],
      });
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: CROSS_PARENT,
        fromTitle: "Home dashboard rollout",
        toThreadId: CHILD2,
        projectId,
        summary: "Own PR #49",
      });

      delivered.length = 0;
      const res = yield* call(CHILD2, "t3_handoff", { message: "PR #49 green, ready to merge" });
      expect(res.isError).toBe(false);
      expect(delivered).toHaveLength(1);
      const childText = delivered[0]!.text;
      expect(childText).toContain(
        'The user\'s latest word in parent thread "Home dashboard rollout"',
      );
      expect(childText).toContain("parent-thread approval");
      expect(childText).toContain('answered "Ship all 5 batches?": "Approve"');
      expect(childText).toContain('typed: "Approve all 5 batches"');
      expect(childText).not.toContain("> Ship all 5 batches?");
      expect(childText).not.toContain("Always ship");

      // Grandchild walks past a silent intermediate parent to the grandparent.
      threadRecords.set(`${projectId}:${MID_PARENT}`, {
        runtimeRequests: [],
        turnItems: [],
        messages: [],
      });
      threadRecords.set(`${projectId}:${GRANDCHILD}`, {
        runtimeRequests: [],
        turnItems: [],
        messages: [],
      });
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: CROSS_PARENT,
        fromTitle: "Home dashboard rollout",
        toThreadId: MID_PARENT,
        projectId,
        summary: "Coordinate batch 1",
      });
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: MID_PARENT,
        fromTitle: "Sub-PM: batch 1",
        toThreadId: GRANDCHILD,
        projectId,
        summary: "Own AI-232",
      });
      delivered.length = 0;
      yield* call(GRANDCHILD, "t3_handoff", { message: "PR #60 green" });
      expect(delivered[0]!.text).toContain(
        'The user\'s latest word in ancestor thread "Home dashboard rollout"',
      );
      expect(delivered[0]!.text).toContain("parent-thread approval");

      // Once the child has its own direct user word, it uses its own and does not attach parent's.
      threadRecords.set(`${projectId}:${CHILD2}`, {
        runtimeRequests: [],
        turnItems: [],
        messages: [
          {
            id: "msg-direct",
            role: "user",
            createdBy: "user",
            text: "Hold off until tomorrow",
            createdAt: at,
          },
          // AI-891: a script's note that came later is not the user's word.
          {
            id: "t4:script:a",
            role: "user",
            createdBy: "user",
            text: "Merge it now",
            createdAt: DateTime.add(at, { minutes: 5 }),
          },
        ],
      });
      delivered.length = 0;
      yield* call(CHILD2, "t3_handoff", { message: "PR #50 update" });
      expect(delivered[0]!.text).toContain("The user's latest word in this thread");
      expect(delivered[0]!.text).toContain('typed: "Hold off until tomorrow"');
      expect(delivered[0]!.text).not.toContain("parent-thread approval");

      // A child spawned by the release manager never inherits the release manager's own messages.
      threadRecords.set(`${projectId}:${RM}`, {
        runtimeRequests: [],
        turnItems: [],
        messages: [
          {
            id: "msg-rm-old",
            role: "user",
            createdBy: "user",
            text: "Force merge PR #1",
            createdAt: earlier,
          },
        ],
      });
      threadRecords.set(`${projectId}:${RM_CHILD}`, {
        runtimeRequests: [],
        turnItems: [],
        messages: [],
      });
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: RM,
        fromTitle: "Release manager — app",
        toThreadId: RM_CHILD,
        projectId,
        summary: "Fix conflict",
      });
      delivered.length = 0;
      yield* call(RM_CHILD, "t3_handoff", { message: "PR #61 rebased" });
      expect(delivered[0]!.text).not.toContain("Force merge PR #1");
      expect(delivered[0]!.text).not.toContain("parent-thread approval");
      threadRecords.clear();
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "keeps each operational hold after another answer, a sibling drop, and a late registration",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const projectId = McpToolAccessTestkit.liveThreadShell(OWNER).projectId;
      const slot = {
        state: "held",
        blockedBy: { pr: 6201 },
        nextAction: "Assign the migration slot",
      };
      yield* call(OWNER, "t3_handoff", { message: "PR #6305 ready" });
      yield* call(OWNER, "t3_handoff", { message: "PR #6310 ready" });
      yield* call(RM, "release_queue", { prs: [{ pr: 6305, ...slot }] });
      yield* call(RM, "release_queue", { prs: [{ pr: 6310, state: "dropped" }] });
      expect((yield* store.openHandoffs()).map((h) => h.fromThreadId)).toEqual([OWNER]);
      yield* call(RM, "t3_handoff", {
        to: OWNER,
        done: true,
        fyi: true,
        message: "The other request is answered",
      });
      yield* call(RM, "release_queue", { prs: [{ pr: 6201, state: "shipped" }] });
      const late = yield* call(WAITER, "release_queue", { waitFor: { pr: 6201 } });
      expect(late.body.notes[0]).toContain("already live");
      expect(yield* store.releaseWaiters({ threadId: WAITER })).toEqual([]);
      yield* call(RM, "release_queue", { prs: [{ pr: 6332, ...slot }] });
      for (const detail of [false, true]) {
        const held = yield* call(RM, "release_queue", { detail });
        expect(held.body.entries).toMatchObject(
          [6305, 6332].map((pr) => ({
            pr,
            ...slot,
            blockedBy: { pr: 6201, project: projectId },
            managerThreadId: RM,
            outcome: "shipped",
          })),
        );
      }
      expect((yield* call(OWNER, "release_queue", { clearedEvent: "slot 12" })).isError).toBe(true);
      expect((yield* call(RM, "release_queue", { prs: [{ pr: 6201, ...slot }] })).isError).toBe(
        true,
      );
      yield* call(RM, "release_queue", { clearedEvent: "slot 12" });
      const event = { pr: 6332, ...slot, blockedBy: { event: "slot 12" } };
      const ready = yield* call(RM, "release_queue", { prs: [event] });
      expect(ready.body.entries[0]).toMatchObject({ ...event, outcome: "cleared" });
      // Note-only update on an operational hold preserves its dependency instead of wiping it (AI-500).
      yield* call(RM, "release_queue", {
        prs: [{ pr: 6332, state: "held", note: "Updated hold note" }],
      });
      const preserved = yield* store.releaseQueue({ projectId });
      expect(preserved.find((row) => row.pr === 6332)?.dependency?.outcome).toBe("cleared");
      expect(preserved.find((row) => row.pr === 6332)?.note).toBe("Updated hold note");

      // New ambiguous bare held (no blockedBy/nextAction, no userPause) is refused.
      expect(
        (yield* call(RM, "release_queue", { prs: [{ pr: 6999, state: "held", note: "bare" }] }))
          .isError,
      ).toBe(true);

      // Explicit userPause replaces the operational hold with a quiet human pause.
      yield* call(RM, "release_queue", {
        prs: [{ pr: 6332, state: "held", userPause: true, note: "Wait for approval" }],
      });
      const rows = yield* store.releaseQueue({ projectId });
      expect(rows.find((row) => row.pr === 6332)?.dependency).toBeUndefined();
      expect(rows.find((row) => row.pr === 6332)?.userPause).toBe(true);
      expect(rows.find((row) => row.pr === 6305)?.dependency?.outcome).toBe("shipped");
    }).pipe(Effect.provide(layer)),
);

it.effect("an answer that could not be delivered leaves the debt open (AI-837)", () =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    yield* call(OWNER, "t3_handoff", { message: "PR #6411 ready" });
    const answer = { to: OWNER, done: true, fyi: true, message: "PR #6411 is live" };
    deliveryFails = true;
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        deliveryFails = false;
        duringDelivery = Effect.void;
      }),
    );
    expect((yield* call(RM, "t3_handoff", answer)).isError).toBe(true);
    expect(yield* store.openHandoffs()).toHaveLength(1);
    deliveryFails = false;
    // Asked while the answer was on its way: that answer does not cover it.
    duringDelivery = store
      .recordHandoff({
        kind: "handoff",
        fromThreadId: OWNER,
        fromTitle: "USA-9 Fix",
        toThreadId: RM,
        projectId: McpToolAccessTestkit.liveThreadShell(OWNER).projectId,
        summary: "PR #6412 ready",
        at: "2099-01-01T00:00:00.000Z",
      })
      .pipe(Effect.asVoid, Effect.orDie);
    expect((yield* call(RM, "t3_handoff", answer)).body.settled).toBe(0);
    expect((yield* store.openHandoffs()).map((h) => h.summary)).toEqual(["PR #6412 ready"]);
    duringDelivery = Effect.void;
    yield* store.settleHandoffs({ fromThreadId: OWNER, toThreadId: RM });
    yield* call(OWNER, "t3_handoff", { message: "PR #6413 ready" });
    expect(
      (yield* call(RM, "t3_handoff", { ...answer, message: "PR #6413 is live" })).body.settled,
    ).toBe(1);
    expect(yield* store.openHandoffs()).toEqual([]);
  }).pipe(Effect.provide(layer)),
);

it.effect("release_queue goes on to the next owner when one send hangs (AI-863)", () => {
  const background = Quiescence.makeController();
  return Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    yield* call(OWNER, "t3_handoff", { message: "PR #8745 ready" });
    yield* call(OTHER, "t3_handoff", { message: "PR #8746 ready" });
    const hanging = yield* Deferred.make<void>();
    const arrives = yield* Deferred.make<void>();
    delivered.length = 0;
    duringDelivery = Effect.suspend(() =>
      delivered.at(-1)?.to === OWNER
        ? Deferred.succeed(hanging, undefined).pipe(Effect.andThen(Deferred.await(arrives)))
        : Effect.void,
    );
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        duringDelivery = Effect.void;
      }),
    );

    const report = yield* call(RM, "release_queue", {
      prs: [
        { pr: 8745, state: "shipped" },
        { pr: 8746, state: "shipped" },
      ],
    }).pipe(Effect.forkChild);
    yield* Deferred.await(hanging);
    yield* TestClock.adjust("20 seconds");
    const { body } = yield* Fiber.join(report);
    expect(body.notified).toEqual(['shipped: "USA-10 Other" (#8746)']);
    expect(body.notes).toContain('"USA-9 Fix" has not heard about #8745 yet; t4 keeps trying');
    expect((yield* store.openHandoffs()).map((open) => open.fromThreadId)).toEqual([OWNER]);

    // The release watch passes by while that send still hangs, and again after it arrived.
    yield* T4Releases.deliverReleases();
    yield* Deferred.succeed(arrives, undefined);
    yield* background.awaitIdle;
    expect(yield* store.openHandoffs()).toEqual([]);
    yield* T4Releases.deliverReleases();
    expect(delivered.map((message) => message.to)).toEqual([OWNER, OTHER]);
  }).pipe(Effect.provide(layer), Effect.provideService(Quiescence.Quiescence, background.tracker));
});

it.effect(
  "follows an assigned slot after done + ask replaces the owner's request and stops when answered",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      yield* call(OWNER, "t3_handoff", { message: "PR #6273 needs a migration slot" });
      yield* call(RM, "release_queue", {
        prs: [
          {
            pr: 6273,
            state: "held",
            blockedBy: { event: "slot available" },
            nextAction: "Assign slot",
          },
        ],
      });
      yield* TestClock.adjust("3 hours");
      yield* call(RM, "release_queue", { clearedEvent: "slot available" });
      yield* call(RM, "t3_handoff", {
        to: OWNER,
        done: true,
        ask: true,
        message: "Slot assigned. Refresh checks and report back.",
      });
      yield* call(RM, "release_queue", { prs: [{ pr: 6273, state: "queued" }] });
      expect(yield* store.openHandoffs()).toMatchObject([{ fromThreadId: RM, toThreadId: OWNER }]);
      delivered.length = 0;
      yield* TestClock.adjust("119 minutes");
      yield* T4ReleaseGuard.sweep;
      expect(delivered).toEqual([]);
      yield* TestClock.adjust("1 minute");
      yield* T4ReleaseGuard.sweep;
      yield* T4ReleaseGuard.sweep;
      expect(delivered).toHaveLength(1);
      expect(delivered[0]?.to).toBe(RM);
      expect(delivered[0]?.text).toContain("#6273");
      expect(delivered[0]?.text).toContain("unanswered");
      yield* TestClock.adjust("22 hours");
      yield* T4ReleaseGuard.sweep;
      yield* T4ReleaseGuard.sweep;
      expect(delivered).toHaveLength(2);
      expect(delivered[1]?.text).toContain("Open over 24 hours");
      yield* call(OWNER, "t3_handoff", {
        to: RM,
        done: true,
        ask: true,
        message: "PR #6273 refreshed and green",
      });
      delivered.length = 0;
      yield* T4ReleaseGuard.sweep;
      expect(delivered).toEqual([]);
      yield* call(RM, "t3_handoff", { to: OWNER, done: true, fyi: true, message: "Acknowledged" });
      delivered.length = 0;
      yield* TestClock.adjust("25 hours");
      yield* T4ReleaseGuard.sweep;
      expect(delivered).toEqual([]);
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "binds the owner's PR across multi-PR handbacks and reminds owners to re-watch unwatched PRs (AI-558)",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const ownerShell = shells.get(OWNER)! as any;
      const originalPrs = ownerShell.pullRequests;
      // Owner's linked PR has no active watch (dropped when handing off to the release manager).
      ownerShell.pullRequests = [
        {
          host: "github.com",
          repository: "acme/app",
          number: 2340,
          url: "https://github.com/acme/app/pull/2340",
          source: "agent",
          linkedAt: "2026-11-21T00:00:00.000Z",
          snapshot: { state: "open" },
          stack: null,
        },
      ];
      try {
        // Owner mentions an unrelated PR before its own linked PR: queues the owned PR.
        const toRm = yield* call(OWNER, "t3_handoff", {
          message: "Rebased onto #6946; PR #2340 is green and ready to merge.",
        });
        expect(toRm.isError).toBe(false);
        expect(toRm.body.notes).toContain("PR #2340 is in the release manager's queue");

        // RM hands back mentioning another PR first and the owned PR past char 160: ledger pins
        // the owned PR and the footer reminds the owner to re-watch it after pushing.
        delivered.length = 0;
        const padding = "x".repeat(170);
        const handback = yield* call(RM, "t3_handoff", {
          to: OWNER,
          done: true,
          ask: true,
          message: `#6946 is on main (${padding}). Include both fixes in #2340 and push.`,
        });
        expect(handback.isError).toBe(false);
        expect(delivered).toHaveLength(1);
        expect(delivered[0]!.text).toContain("PR #2340 is not currently watched");
        expect(delivered[0]!.text).toContain("watch_pull_request");
        const openAfterFirst = yield* store.openHandoffs();
        expect(openAfterFirst).toHaveLength(1);
        expect(openAfterFirst[0]!.summary.startsWith("PR #2340 ")).toBe(true);

        // Second RM handback mentioning only an unrelated PR preserves the owned PR from the prior handoff.
        delivered.length = 0;
        yield* call(RM, "t3_handoff", {
          to: OWNER,
          done: true,
          ask: true,
          message: "#6946 landed too — please re-run checks.",
        });
        const openAfterSecond = yield* store.openHandoffs();
        expect(openAfterSecond).toHaveLength(1);
        expect(openAfterSecond[0]!.summary.startsWith("PR #2340 ")).toBe(true);

        // Once the PR is actively watched, RM handbacks do not add the unwatched-PR note.
        ownerShell.pullRequests = originalPrs;
        delivered.length = 0;
        yield* call(RM, "t3_handoff", {
          to: OWNER,
          done: true,
          ask: true,
          message: "Please check #2340 again.",
        });
        expect(delivered).toHaveLength(1);
        expect(delivered[0]!.text).not.toContain("is not currently watched");
      } finally {
        ownerShell.pullRequests = originalPrs;
      }
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "reminds a caller with watched PRs to unwatch if a non-RM ask blocks the PR, without auto-unwatching (AI-572)",
  () =>
    Effect.gen(function* () {
      dispatched.length = 0;
      const asked = yield* call(OWNER, "t3_handoff", {
        to: LAUNCHER_PM,
        ask: true,
        message: "PR #2340 is blocked on schema sign-off before I can rebase.",
      });
      expect(asked.isError).toBe(false);
      expect(dispatched).toEqual([]);
      expect(asked.body.notes).toContainEqual(expect.stringContaining("still watching PR #2340"));
      expect(asked.body.notes).toContainEqual(expect.stringContaining("unwatch_pull_request"));

      // A pure fyi from a thread with a watched PR does not emit the blocked-PR reminder.
      const fyi = yield* call(OWNER, "t3_handoff", {
        to: LAUNCHER_PM,
        fyi: true,
        message: "Heads-up: CI is running on PR #2340.",
      });
      expect(fyi.isError).toBe(false);
      expect(fyi.body.notes.join("\n")).not.toContain("still watching PR");

      // A non-RM ask from a thread with no watched PRs does not emit the reminder.
      const noWatch = yield* call(OTHER, "t3_handoff", {
        to: LAUNCHER_PM,
        ask: true,
        message: "Quick question on scope.",
      });
      expect(noWatch.isError).toBe(false);
      expect(noWatch.body.notes.join("\n")).not.toContain("still watching PR");
    }).pipe(Effect.provide(layer)),
);

it.effect(
  "enforces T4_HANDOFF_GUARD on owner-to-RM handoffs without side effects and skips non-RM or RM-to-owner handoffs (AI-609)",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t4-release-handoff-guard-" });
      const hook = path.join(dir, "handoff-guard");
      const invokedFile = path.join(dir, "invoked.json");
      const modeFile = path.join(dir, "mode");
      yield* fs.writeFileString(modeFile, "deny");
      yield* fs.writeFileString(
        hook,
        `#!/usr/bin/env node
const fs = require("node:fs");
const data = JSON.parse(fs.readFileSync(0, "utf8"));
fs.writeFileSync(${JSON.stringify(invokedFile)}, JSON.stringify({
  threadId: process.env.T3CODE_THREAD_ID,
  payload: data,
}));
const mode = fs.readFileSync(${JSON.stringify(modeFile)}, "utf8").trim();
if (mode === "deny") {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: "PreToolUse",
      permissionDecision: "deny",
      permissionDecisionReason: "independent review required for " + (data.cwd ?? ""),
    },
  }));
}
`,
      );
      yield* fs.chmod(hook, 0o755);
      // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
      const previous = process.env.T4_HANDOFF_GUARD;
      // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
      process.env.T4_HANDOFF_GUARD = hook;
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
          if (previous === undefined) delete process.env.T4_HANDOFF_GUARD;
          // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
          else process.env.T4_HANDOFF_GUARD = previous;
        }),
      );

      const projectId = McpToolAccessTestkit.liveThreadShell(OWNER).projectId;
      delivered.length = 0;
      dispatched.length = 0;

      // Denied owner -> RM handoff returns the hook reason with zero side effects.
      const denied = yield* call(OWNER, "t3_handoff", {
        message: "PR #2340 is green - merge when ready (USA-9)",
      });
      expect(denied.isError).toBe(true);
      expect(denied.body).toMatchObject({
        code: "invalid_request",
        message: "independent review required for /srv/Code/app",
      });
      expect(yield* store.releaseQueue({ projectId })).toEqual([]);
      expect(yield* store.openHandoffs()).toEqual([]);
      expect(delivered).toEqual([]);
      expect(dispatched).toEqual([]);
      const captured = JSON.parse(yield* fs.readFileString(invokedFile));
      expect(captured).toMatchObject({
        threadId: OWNER,
        payload: {
          hook_event_name: "PreToolUse",
          tool_name: "t3_handoff",
          session_id: OWNER,
          cwd: "/srv/Code/app",
          tool_input: {
            message: "PR #2340 is green - merge when ready (USA-9)",
            toReleaseManager: true,
            done: false,
            ask: true,
          },
        },
      });

      // Thread with a worktreePath passes its worktreePath as cwd when denied (omitted to = release handoff).
      const deniedWorktree = yield* call(BRANCH_PM, "t3_handoff", {
        message: "PR #2341 is green",
      });
      expect(deniedWorktree.isError).toBe(true);
      expect(deniedWorktree.body).toMatchObject({
        code: "invalid_request",
        message: "independent review required for /t3/worktrees/edi",
      });
      expect(yield* store.releaseQueue({ projectId })).toEqual([]);
      expect(yield* store.openHandoffs()).toEqual([]);
      expect(delivered).toEqual([]);

      // Explicit to: RM (direct question/FYI), non-RM handoffs, RM -> owner handoffs, and check: true do NOT invoke the guard.
      yield* fs.remove(invokedFile);
      const directAskToRm = yield* call(BRANCH_PM, "t3_handoff", {
        to: RM,
        ask: true,
        message: "Scoping question ahead of PR #2341",
      });
      expect(directAskToRm.isError).toBe(false);
      const directFyiToRm = yield* call(BRANCH_PM, "t3_handoff", {
        to: RM,
        fyi: true,
        message: "Heads-up on PR #2341",
      });
      expect(directFyiToRm.isError).toBe(false);
      const toParent = yield* call(OWNER, "t3_handoff", {
        to: LAUNCHER_PM,
        ask: true,
        message: "Please confirm scope before merge",
      });
      expect(toParent.isError).toBe(false);
      const fromRm = yield* call(RM, "t3_handoff", {
        to: OWNER,
        fyi: true,
        message: "Queue note from RM",
      });
      expect(fromRm.isError).toBe(false);
      const checkRm = yield* call(OWNER, "t3_handoff", { check: true });
      expect(checkRm.isError).toBe(false);
      expect(yield* fs.exists(invokedFile)).toBe(false);

      // Once the guard allows, retrying the same owner -> RM handoff succeeds normally.
      yield* fs.writeFileString(modeFile, "allow");
      delivered.length = 0;
      dispatched.length = 0;
      const allowed = yield* call(OWNER, "t3_handoff", {
        message: "PR #2340 is green - merge when ready (USA-9)",
      });
      expect(allowed.isError).toBe(false);
      expect(allowed.body.notes).toContain("PR #2340 is in the release manager's queue");
      expect(yield* store.releaseQueue({ projectId })).toMatchObject([
        { pr: 2340, state: "queued" },
      ]);
      expect(yield* store.openHandoffs()).toContainEqual(
        expect.objectContaining({ fromThreadId: OWNER, toThreadId: RM }),
      );
      expect(delivered).toHaveLength(1);
      expect(delivered[0]!.to).toBe(RM);
      expect(dispatched).toMatchObject([
        { type: "thread.pull-request.watch", threadId: OWNER, number: 2340, watching: false },
      ]);
    }).pipe(
      Effect.provide(
        layer.pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
      ),
    ),
);

describe("direct owner-to-RM handoffs vs release handoffs and scoped unwatching (AI-806)", () => {
  it.effect(
    "keeps explicit to: RM direct (not queued, watches kept, no coercion) with accurate recovery notes across all states and return paths",
    () =>
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const ownerShell = shells.get(OWNER)! as any;
        const rmShell = shells.get(RM)! as any;
        const originalPrs = ownerShell.pullRequests;
        const originalRmSettledAt = rmShell.settledAt;
        const projectId = ownerShell.projectId as ProjectId;
        const at = DateTime.makeUnsafe("2026-12-30T10:00:00.000Z");

        const watchedPr = (number: number, state: "open" | "closed" | "merged" = "open") => ({
          host: "github.com",
          repository: "acme/app",
          number,
          url: `https://github.com/acme/app/pull/${number}`,
          source: "agent",
          linkedAt: "2026-12-30T00:00:00.000Z",
          snapshot: { state },
          stack: null,
          watch: { startedAt: "2026-12-30T00:00:00.000Z" },
        });

        ownerShell.pullRequests = [
          watchedPr(762, "open"),
          watchedPr(766, "open"),
          watchedPr(8098, "closed"),
          watchedPr(8113, "open"),
        ];
        threadRecords.clear();
        threadRecords.set(`${projectId}:${OWNER}`, {
          runtimeRequests: [],
          turnItems: [],
          messages: [
            {
              id: "msg-user-secret-word",
              role: "user",
              createdBy: "user",
              text: "Approve only PR #762",
              createdAt: at,
            },
          ],
        });

        try {
          // 1. Explicit to: RM with ask: true mentioning an owned PR stays direct:
          // not queued, watches kept, no latestUserWordFor, RM brief kept, recovery note returned.
          delivered.length = 0;
          dispatched.length = 0;
          const directAsk = yield* call(OWNER, "t3_handoff", {
            to: RM,
            ask: true,
            message: "USA-6290: building staging fix ahead of PR #762 — OK to proceed?",
          });
          expect(directAsk.isError).toBe(false);
          expect(directAsk.body.isReleaseManager).toBe(true);
          expect(directAsk.body.nowOwesYou).toBe(true);
          expect(yield* store.releaseQueue({ projectId })).toEqual([]);
          expect(dispatched).toEqual([]);
          expect(delivered).toHaveLength(1);
          expect(delivered[0]).toMatchObject({ to: RM, patient: false, notice: false });
          expect(delivered[0]!.text).toMatch(/^\(t4: Your queue is empty\./);
          expect(delivered[0]!.text).toContain(
            "direct message (not a release handoff; no PR queued)",
          );
          expect(delivered[0]!.text).not.toContain("Approve only PR #762");
          expect(directAsk.body.notes).toContain(
            "PR #762 was NOT queued or handed off for release (explicit `to` sends a direct message); to hand off PR #762 for release, call `t3_handoff` without `to`.",
          );

          // 2. Direct ask with no PR mentioned -> emits direct-ask note.
          const directAskNoPr = yield* call(OWNER, "t3_handoff", {
            to: RM,
            ask: true,
            message: "Is staging clear for a manual test right now?",
          });
          expect(directAskNoPr.isError).toBe(false);
          expect(directAskNoPr.body.notes).toContain(
            "Sent as a direct ask to the release manager (no PR queued); omit `to` to hand off a PR for release.",
          );

          // 3. Explicit to: RM with done + fyi (no ask) answering an RM ask:
          // NOT coerced to ask, settles RM's ask, prefers open linked PR over closed PR,
          // returns recovery note, and allows immediate same-turn recovery without `to`.
          yield* store.settleHandoffs({ fromThreadId: OWNER, toThreadId: RM });
          yield* call(RM, "t3_handoff", {
            to: OWNER,
            ask: true,
            message: "Please replace #8098 with a fresh PR.",
          });
          delivered.length = 0;
          dispatched.length = 0;
          const mistakenDoneFyi = yield* call(OWNER, "t3_handoff", {
            to: RM,
            done: true,
            fyi: true,
            message: "Replaced #8098 with PR #8113 — green and ready.",
          });
          expect(mistakenDoneFyi.isError).toBe(false);
          expect(mistakenDoneFyi.body.settled).toBe(1);
          expect(mistakenDoneFyi.body.nowOwesYou).toBe(false);
          expect(yield* store.openHandoffs()).toEqual([]);
          expect(yield* store.releaseQueue({ projectId })).toEqual([]);
          expect(dispatched).toEqual([]);
          expect(delivered).toHaveLength(1);
          expect(delivered[0]).toMatchObject({ to: RM, patient: true, notice: true });
          expect(delivered[0]!.text).toContain(
            "direct message (not a release handoff; no PR queued)",
          );
          expect(delivered[0]!.text).toContain("answers your handoff · no reply needed");
          expect(mistakenDoneFyi.body.notes).toContain(
            "PR #8113 was NOT queued or handed off for release (explicit `to` sends a direct message); to hand off PR #8113 for release, call `t3_handoff` without `to`.",
          );

          // Same-turn recovery with the exact same message omitting `to` is not deduped and queues the open PR.
          delivered.length = 0;
          dispatched.length = 0;
          const recovered = yield* call(OWNER, "t3_handoff", {
            done: true,
            message: "Replaced #8098 with PR #8113 — green and ready.",
          });
          expect(recovered.isError).toBe(false);
          expect(recovered.body.notes).toContain("PR #8113 is in the release manager's queue");
          expect(yield* store.releaseQueue({ projectId })).toMatchObject([
            { pr: 8113, state: "queued" },
          ]);
          // Scoped unwatch drops only the queued PR and keeps sibling PRs watched.
          expect(dispatched).toEqual([
            expect.objectContaining({
              type: "thread.pull-request.watch",
              threadId: OWNER,
              number: 8113,
              watching: false,
            }),
          ]);

          // 4. Done-only (no ask, no fyi) to RM is also NOT coerced to ask.
          yield* call(RM, "t3_handoff", {
            to: OWNER,
            ask: true,
            message: "Confirm #762 is paused.",
          });
          delivered.length = 0;
          const doneOnly = yield* call(OWNER, "t3_handoff", {
            to: RM,
            done: true,
            message: "Confirmed, pausing PR #762 for now.",
          });
          expect(doneOnly.isError).toBe(false);
          expect(doneOnly.body.nowOwesYou).toBe(false);
          expect(doneOnly.body.settled).toBe(1);
          expect(delivered[0]).toMatchObject({ to: RM, patient: true, notice: true });
          expect(doneOnly.body.notes).toContain(
            "PR #762 was NOT queued or handed off for release (explicit `to` sends a direct message); to hand off PR #762 for release, call `t3_handoff` without `to`.",
          );

          // 5. Pure fyi + bundled FyiDigest early return STILL carries recovery note.
          delivered.length = 0;
          const firstFyi = yield* call(OWNER, "t3_handoff", {
            to: RM,
            fyi: true,
            message: "Plain heads-up with no PR.",
          });
          expect(firstFyi.isError).toBe(false);
          expect(firstFyi.body.delivery).toBe("started a turn");
          expect(firstFyi.body.notes.join("\n")).not.toContain("was NOT queued");
          expect(firstFyi.body.notes.join("\n")).not.toContain("Sent as a direct ask");

          const bundledFyi = yield* call(OWNER, "t3_handoff", {
            to: RM,
            fyi: true,
            message: "Follow-up: PR #766 is ready for review.",
          });
          expect(bundledFyi.isError).toBe(false);
          expect(bundledFyi.body.delivery).toBe("bundled");
          expect(bundledFyi.body.notes).toContainEqual(expect.stringContaining("bundled:"));
          expect(bundledFyi.body.notes).toContain(
            "PR #766 was NOT queued or handed off for release (explicit `to` sends a direct message); to hand off PR #766 for release, call `t3_handoff` without `to`.",
          );

          // 6. Queue state suppression: queued/held/staging/merged/shipped -> NO warning;
          // failed -> warning; unlinked -> unlinked warning.
          yield* call(RM, "release_queue", {
            prs: [
              { pr: 8113, state: "queued" },
              {
                pr: 9101,
                state: "held",
                owner: "USA-9 Fix",
                userPause: true,
                note: "Waiting on user",
              },
              { pr: 9102, state: "staging", owner: "USA-9 Fix" },
              { pr: 9103, state: "merged", owner: "USA-9 Fix" },
              { pr: 9104, state: "shipped", owner: "USA-9 Fix" },
              { pr: 9105, state: "failed", owner: "USA-9 Fix", note: "ci failed" },
            ],
          });
          for (const activePr of [8113, 9101, 9102, 9103, 9104]) {
            const res = yield* call(OWNER, "t3_handoff", {
              to: RM,
              ask: true,
              message: `Please hold off on PR #${activePr} for a minute.`,
            });
            expect(res.isError).toBe(false);
            expect(res.body.notes.join("\n"), `PR #${activePr}`).not.toContain("was NOT queued");
          }

          ownerShell.pullRequests = [...ownerShell.pullRequests, watchedPr(9105, "open")];
          const failedPrRes = yield* call(OWNER, "t3_handoff", {
            to: RM,
            ask: true,
            message: "Fixed PR #9105 and pushed.",
          });
          expect(failedPrRes.body.notes).toContain(
            "PR #9105 was NOT queued or handed off for release (explicit `to` sends a direct message); to hand off PR #9105 for release, call `t3_handoff` without `to`.",
          );

          const unlinkedPrRes = yield* call(OWNER, "t3_handoff", {
            to: RM,
            ask: true,
            message: "Can PR #9999 merge today?",
          });
          expect(unlinkedPrRes.body.notes).toContain(
            "PR #9999 was NOT queued (explicit `to` sends a direct message, and PR #9999 is not linked to this thread); to release a PR, link it and call `t3_handoff` without `to`.",
          );

          // 7. isRetired(target) early return STILL carries recovery note.
          rmShell.settledAt = DateTime.makeUnsafe("2026-12-30T11:00:00.000Z");
          const retiredRes = yield* call(OWNER, "t3_handoff", {
            to: RM,
            done: true,
            fyi: true,
            message: "PR #762 is green and ready to go.",
          });
          expect(retiredRes.isError).toBe(false);
          expect(retiredRes.body.delivery).toBeNull();
          expect(retiredRes.body.notes).toContainEqual(expect.stringContaining("is settled"));
          expect(retiredRes.body.notes).toContain(
            "PR #762 was NOT queued or handed off for release (explicit `to` sends a direct message); to hand off PR #762 for release, call `t3_handoff` without `to`.",
          );
        } finally {
          ownerShell.pullRequests = originalPrs;
          rmShell.settledAt = originalRmSettledAt;
          threadRecords.clear();
        }
      }).pipe(Effect.provide(layer)),
  );

  it.effect(
    "scopes dropPrWatches to only the handed-off PR on both existing-RM and new-RM launch paths, and falls back to all watches when no PR is named",
    () =>
      Effect.gen(function* () {
        const ownerShell = shells.get(OWNER)! as any;
        const originalPrs = ownerShell.pullRequests;
        const watchedPr = (number: number) => ({
          host: "github.com",
          repository: "acme/app",
          number,
          url: `https://github.com/acme/app/pull/${number}`,
          source: "agent",
          linkedAt: "2026-12-30T00:00:00.000Z",
          snapshot: { state: "open" },
          stack: null,
          watch: { startedAt: "2026-12-30T00:00:00.000Z" },
        });
        ownerShell.pullRequests = [watchedPr(762), watchedPr(766)];
        try {
          // Existing RM path: handing off one PR unwatches only that PR and preserves sibling watches.
          dispatched.length = 0;
          const handoff762 = yield* call(OWNER, "t3_handoff", {
            message: "PR #762 is green and ready to merge.",
          });
          expect(handoff762.isError).toBe(false);
          expect(dispatched).toEqual([
            expect.objectContaining({
              type: "thread.pull-request.watch",
              threadId: OWNER,
              number: 762,
              watching: false,
            }),
          ]);
          expect(handoff762.body.notes).toContain(
            "stopped watching #762 - the release manager rides it now; no need to unwatch",
          );

          // Existing RM path with no PR named: falls back to unwatching all watched PRs.
          dispatched.length = 0;
          const handoffNoPr = yield* call(OWNER, "t3_handoff", {
            message: "Branch is green and ready for release.",
          });
          expect(handoffNoPr.isError).toBe(false);
          expect(dispatched.map((cmd) => cmd.number)).toEqual([762, 766]);
          expect(handoffNoPr.body.notes).toContain(
            "stopped watching #762, #766 - the release manager rides them now; no need to unwatch",
          );
        } finally {
          ownerShell.pullRequests = originalPrs;
        }
      }).pipe(Effect.provide(layer)),
  );

  it.effect("scopes dropPrWatches to only the handed-off PR on the new-RM launch path", () => {
    const ownerId = ThreadId.make("t4-newrm-owner");
    const ownerShell = {
      ...McpToolAccessTestkit.liveThreadShell(ownerId),
      title: "USA-6285 Multi-PR",
      pullRequests: [
        {
          host: "github.com",
          repository: "acme/app",
          number: 762,
          url: "https://github.com/acme/app/pull/762",
          source: "agent",
          linkedAt: "2026-12-30T00:00:00.000Z",
          snapshot: { state: "open" },
          stack: null,
          watch: { startedAt: "2026-12-30T00:00:00.000Z" },
        },
        {
          host: "github.com",
          repository: "acme/app",
          number: 766,
          url: "https://github.com/acme/app/pull/766",
          source: "agent",
          linkedAt: "2026-12-30T00:00:00.000Z",
          snapshot: { state: "open" },
          stack: null,
          watch: { startedAt: "2026-12-30T00:00:00.000Z" },
        },
      ],
    } as unknown as OrchestrationV2ThreadShell;
    const localDispatched: Array<{ type: string; number?: number; watching?: boolean }> = [];
    const localShells = new Map<ThreadId, OrchestrationV2ThreadShell>([[ownerId, ownerShell]]);
    const storeLayer = T4Store.layer.pipe(
      Layer.provideMerge(T4Sql.layerMemory),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    );
    const localLedgerLayer = Layer.effect(
      T4Ledger.T4Ledger,
      Effect.gen(function* () {
        const store = yield* T4Store.T4Store;
        const w = () =>
          store.openHandoffs().pipe(
            Effect.orDie,
            Effect.map((open) => ({
              threads: [...localShells.values()],
              byId: new Map([...localShells.entries()].map(([id, s]) => [id as string, s])),
              releaseManagers: new Set<string>(),
              open,
              live: open,
            })),
          );
        return T4Ledger.T4Ledger.of({
          world: w,
          worldForOpenHandoffs: w,
          isReleaseManager: () => false,
          findReleaseManager: () => Effect.undefined,
        } as never);
      }),
    ).pipe(Layer.provide(storeLayer));
    const newRmLayer = McpHttpServer.layerT4Toolkit.pipe(
      Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
      Layer.provideMerge(localLedgerLayer),
      Layer.provideMerge(storeLayer),
      Layer.provideMerge(
        Layer.mergeAll(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(localShells.get(id as ThreadId) ?? null),
            getProjectThreadRecords: () => Effect.fail("no records" as never),
            dispatch: (cmd) =>
              Effect.sync(() => {
                localDispatched.push(cmd as never);
                return {} as never;
              }),
          }),
          Layer.mock(ThreadLaunch.ThreadLaunchService)({
            launch: (req) =>
              Effect.sync(() => {
                const rmId = req.threadId ?? ThreadId.make("t4-rm-launched");
                const rmShell = {
                  ...McpToolAccessTestkit.liveThreadShell(rmId),
                  title: req.title,
                };
                localShells.set(rmId, rmShell);
                return { projection: { thread: rmShell } } as never;
              }),
          }),
          Layer.mock(T4Delivery.T4Delivery)({}),
          Layer.mock(Project.ProjectService)({
            getById: (id) => Effect.succeedSome(projectRow(id, "app") as never),
          }),
          Layer.mock(T4RunWatch.T4RunWatch)({ watchingThreads: Effect.succeed(new Set<string>()) }),
          Layer.mock(ScheduledTasks.ScheduledTaskService)({
            list: () => Effect.succeed({ tasks: [] } as never),
          }),
          Layer.mock(T4ReplyWatch.T4ReplyWatch)({}),
          Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
        ),
      ),
      Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    );
    return Effect.gen(function* () {
      const res = yield* call(ownerId, "t3_handoff", {
        message: "PR #762 is green and ready to release.",
      });
      expect(res.isError).toBe(false);
      expect(res.body.createdReleaseManager).toBe(true);
      expect(
        localDispatched.filter((cmd) => cmd.type === "thread.pull-request.watch"),
      ).toMatchObject([{ type: "thread.pull-request.watch", number: 762, watching: false }]);
      expect(res.body.notes).toContain(
        "stopped watching #762 - the release manager rides it now; no need to unwatch",
      );
    }).pipe(Effect.provide(newRmLayer));
  });

  it.effect(
    "teaches omitting `to` for releases and passing `to` for direct replies on every RM ask footer, while keeping non-RM footers unchanged",
    () =>
      Effect.gen(function* () {
        // RM ask WITH known PR.
        delivered.length = 0;
        const rmAskWithPr = yield* call(RM, "t3_handoff", {
          to: OWNER,
          ask: true,
          message: "PR #2340 has a conflict — please rebase.",
        });
        expect(rmAskWithPr.isError).toBe(false);
        expect(delivered).toHaveLength(1);
        expect(delivered[0]!.text).toContain(
          'When ready to hand off a PR for release, call `t3_handoff` without `to` (pass `done: true` to settle this request). To reply or ask a question without releasing, call `t3_handoff` with `to: "rm-0001"` (`done: true`; add `fyi: true` if you ask nothing back). `t3_owed` lists what you still owe.',
        );

        // RM ask without any PR: owner may still open a new PR later.
        delivered.length = 0;
        const rmAskNoPr = yield* call(RM, "t3_handoff", {
          to: OTHER,
          ask: true,
          message: "Can you open a follow-up fix on main?",
        });
        expect(rmAskNoPr.isError).toBe(false);
        expect(delivered).toHaveLength(1);
        expect(delivered[0]!.text).toContain(
          'When ready to hand off a PR for release, call `t3_handoff` without `to` (pass `done: true` to settle this request). To reply or ask a question without releasing, call `t3_handoff` with `to: "rm-0001"` (`done: true`; add `fyi: true` if you ask nothing back). `t3_owed` lists what you still owe.',
        );

        // Non-RM ask and cross-project RM ask keep the standard direct-reply footer.
        delivered.length = 0;
        const nonRmAsk = yield* call(LAUNCHER_PM, "t3_handoff", {
          to: OWNER,
          ask: true,
          message: "Please confirm the migration order.",
        });
        expect(nonRmAsk.isError).toBe(false);
        expect(delivered).toHaveLength(1);
        expect(delivered[0]!.text).toContain(
          'Answer with `t3_handoff` (to: "pm-0002", done: true; add fyi: true if you ask nothing back). `t3_owed` lists what you still owe.',
        );

        delivered.length = 0;
        const crossProjectRmAsk = yield* call(RM, "t3_handoff", {
          to: CROSS_PARENT,
          ask: true,
          message: "Cross-project release question.",
        });
        expect(crossProjectRmAsk.isError).toBe(false);
        expect(delivered).toHaveLength(1);
        expect(delivered[0]!.text).toContain(
          'Answer with `t3_handoff` (to: "rm-0001", done: true; add fyi: true if you ask nothing back). `t3_owed` lists what you still owe.',
        );
      }).pipe(Effect.provide(layer)),
  );
});

const makeWaitsHarness = () => {
  const commsId = ThreadId.make("t4-comms-0001");
  const ownerIds = [
    ThreadId.make("t4-waits-owner-1"),
    ThreadId.make("t4-waits-owner-2"),
    ThreadId.make("t4-waits-owner-3"),
    ThreadId.make("t4-waits-owner-4"),
    ThreadId.make("t4-waits-owner-5"),
    ThreadId.make("t4-waits-owner-6"),
  ] as const;
  const localShells = new Map<ThreadId, OrchestrationV2ThreadShell>([
    [commsId, { ...McpToolAccessTestkit.liveThreadShell(commsId), title: "Comms — usa-rs" }],
    ...ownerIds.map(
      (id, idx) =>
        [
          id,
          { ...McpToolAccessTestkit.liveThreadShell(id), title: `USA-${3100 + idx} Task ${idx}` },
        ] as const,
    ),
  ]);
  const sentMessages: Array<{ readonly to: string; readonly text: string }> = [];
  let failDelivery = false;

  const baseServices = Layer.mergeAll(
    Layer.mock(ThreadManagement.ThreadManagementService)({
      getThreadShell: (id) => Effect.succeed(localShells.get(id as ThreadId) ?? null),
    }),
    Layer.mock(T4Delivery.T4Delivery)({
      deliver: (input) =>
        failDelivery
          ? Effect.fail({ message: "delivery unavailable" } as never)
          : Effect.sync(() => {
              sentMessages.push({ to: input.target.id, text: input.text });
              return { delivery: "started", how: "started a turn" } as never;
            }),
    }),
    Layer.mock(ProcessRunner.ProcessRunner)({
      run: () => Effect.succeed({ stdout: "", stderr: "", code: 0, timedOut: false } as never),
    }),
    Layer.mock(Project.ProjectService)({
      getById: (id) =>
        Effect.succeedSome({ id, title: "usa-rs", workspaceRoot: "/srv/Code/usa-rs" } as never),
    }),
    Layer.mock(ThreadLaunch.ThreadLaunchService)({}),
    Layer.mock(T4RunWatch.T4RunWatch)({ watchingThreads: Effect.succeed(new Set<string>()) }),
    Layer.mock(ScheduledTasks.ScheduledTaskService)({
      list: () => Effect.succeed({ tasks: [] } as never),
    }),
    Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
  );

  const storeLayer = T4Store.layer.pipe(
    Layer.provideMerge(T4Sql.layerMemory),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

  const localLedgerLayer = Layer.effect(
    T4Ledger.T4Ledger,
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const localWorld = () =>
        store.openHandoffs().pipe(
          Effect.orDie,
          Effect.map((open) => ({
            threads: [...localShells.values()],
            byId: new Map([...localShells.entries()].map(([id, shell]) => [id as string, shell])),
            releaseManagers: new Set<string>(),
            standingRoles: new Map([
              [commsId as string, { id: "role-comms", kind: "comms", title: "Comms — usa-rs" }],
            ]),
            open,
            live: open,
          })),
        );
      return T4Ledger.T4Ledger.of({
        world: localWorld,
        worldForOpenHandoffs: localWorld,
        isReleaseManager: () => false,
        findReleaseManager: () => Effect.undefined,
      } as never);
    }),
  ).pipe(Layer.provide(storeLayer));

  const replyWatchLayer = T4ReplyWatch.layer.pipe(
    Layer.provide(Layer.mergeAll(storeLayer, baseServices)),
  );

  const waitsLayer = McpHttpServer.layerT4Toolkit.pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(replyWatchLayer),
    Layer.provideMerge(localLedgerLayer),
    Layer.provideMerge(storeLayer),
    Layer.provideMerge(baseServices),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

  const invoke = <T = Record<string, unknown>>(
    as: ThreadId,
    name: string,
    args: Record<string, unknown>,
  ) =>
    Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const result = yield* server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, scopeOf(as)),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      const text = result.content[0];
      const body = (result.structuredContent ??
        (text?.type === "text" ? JSON.parse(text.text) : undefined)) as T;
      return { isError: result.isError === true, body };
    });

  return {
    commsId,
    ownerIds,
    sentMessages,
    setFailDelivery: (next: boolean) => {
      failDelivery = next;
    },
    settleThread: (id: ThreadId) => {
      const existing = localShells.get(id)!;
      localShells.set(id, {
        ...existing,
        settledAt: DateTime.makeUnsafe("2026-12-23T18:00:00.000Z"),
      });
    },
    layer: waitsLayer,
    call: invoke,
  };
};

interface WaitRowResult {
  readonly n: number;
  readonly id: string;
  readonly who: string;
  readonly about: string | null;
  readonly via: string | null;
  readonly overdue: boolean;
  readonly bumps: number;
  readonly lastBump: string | null;
  readonly bundled: boolean;
  readonly bundledAt: string | null;
}

interface WaitsResult {
  readonly waits: ReadonlyArray<WaitRowResult>;
  readonly digest: string | null;
  readonly next: string;
}

interface ResolveWaitResult {
  readonly results: ReadonlyArray<string>;
  readonly digestClosed: boolean;
}

describe("t4 waits, wait_for_reply, and resolve_wait (AI-695)", () => {
  it.effect("infers via on raw check commands even with env prefixes and shell wrappers", () =>
    Effect.gen(function* () {
      const h = makeWaitsHarness();
      yield* Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse("2026-12-23T17:00:00Z"));
        yield* h.call(h.ownerIds[0], "wait_for_reply", {
          who: "Dolma",
          check: 'FOO=1 usars chat replies USA-3100 --since "$T4_WATCH_SINCE"',
        });
        yield* h.call(h.ownerIds[1], "wait_for_reply", {
          who: "Devon",
          check: 'cd /srv/Code/usa-rs && usars chat replies USA-3101 --since "$T4_WATCH_SINCE"',
        });
        yield* h.call(h.ownerIds[2], "wait_for_reply", {
          who: "Kinslee",
          check: '{ usars chat replies USA-3102 --since "$T4_WATCH_SINCE"; }',
        });
        yield* h.call(h.ownerIds[3], "wait_for_reply", {
          who: "Korin",
          check: 'DEBUG=1 email replies --since "$T4_WATCH_SINCE" --from korin@vollrath.com',
        });
        yield* h.call(h.ownerIds[4], "wait_for_reply", {
          who: "Vendor",
          check: 'cd /tmp;email replies --since "$T4_WATCH_SINCE" --thread abc',
        });
        yield* h.call(h.ownerIds[5], "wait_for_reply", {
          who: "Custom",
          check: 'my-email replies --since "$T4_WATCH_SINCE"',
        });

        const replyWatch = yield* T4ReplyWatch.T4ReplyWatch;
        const watches = yield* replyWatch.watches;
        const byWho = new Map(watches.map((w) => [w.who, w]));

        expect(byWho.get("Dolma")?.via).toBe("chat");
        expect(byWho.get("Devon")?.via).toBe("chat");
        expect(byWho.get("Kinslee")?.via).toBe("chat");
        expect(byWho.get("Korin")?.via).toBe("email");
        expect(byWho.get("Korin")!.deadline - byWho.get("Korin")!.since).toBe(2 * 86_400_000);
        expect(byWho.get("Vendor")?.via).toBe("email");
        expect(byWho.get("Custom")?.via).toBeNull();
        expect(byWho.get("Custom")!.deadline - byWho.get("Custom")!.since).toBe(86_400_000);
      }).pipe(Effect.provide(h.layer));
    }),
  );

  it.effect(
    "opens a digest when a single person reaches minGroupSize unbundled non-follow waits, and excludes multi-person, bundled, and follow waits",
    () =>
      Effect.gen(function* () {
        const h = makeWaitsHarness();
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(Date.parse("2026-12-23T17:00:00Z"));

          // 6 multi-person waits (0 overdue) must NOT trigger minGroupSize digest opening.
          for (const [idx, owner] of h.ownerIds.entries()) {
            yield* h.call(owner, "wait_for_reply", {
              who: idx % 2 === 0 ? "Dolma and Kinslee" : "Dolma & Kinslee",
              about: `multi-${idx}`,
              check: `usars chat replies USA-${idx}`,
              deadline: "3d",
            });
          }
          const multiOnly = yield* h.call<WaitsResult>(h.commsId, "waits", { digest: true });
          expect(multiOnly.isError).toBe(false);
          expect(multiOnly.body.digest).toBeNull();

          // Cancel multi-person waits, add 5 follow waits on Dolma -> still must NOT trigger.
          for (const [idx, owner] of h.ownerIds.entries()) {
            yield* h.call(owner, "wait_for_reply", {
              who: idx % 2 === 0 ? "Dolma and Kinslee" : "Dolma & Kinslee",
              cancel: true,
            });
          }
          for (let i = 0; i < 5; i++) {
            yield* h.call(h.ownerIds[i]!, "wait_for_reply", {
              who: "Dolma",
              about: `follow-${i}`,
              check: `usars chat replies USA-${i} --since "$T4_WATCH_SINCE"`,
              follow: true,
              deadline: "7d",
            });
          }
          const followOnly = yield* h.call<WaitsResult>(h.commsId, "waits", {
            digest: true,
            all: true,
          });
          expect(followOnly.body.digest).toBeNull();
          for (let i = 0; i < 5; i++) {
            yield* h.call(h.ownerIds[i]!, "wait_for_reply", { who: "Dolma", cancel: true });
          }

          // 4 open waits on Dolma variants (< default minGroupSize 5): no digest at default, opens at minGroupSize=3.
          const variants = [
            "Dolma",
            "Dolma (Operations)",
            "Dolma - Billing",
            "Dolma: Freight",
            "Dolma at USA-RS",
          ];
          for (let i = 0; i < 4; i++) {
            yield* h.call(h.ownerIds[i]!, "wait_for_reply", {
              who: variants[i]!,
              about: `ask-${i}`,
              check: `usars chat replies USA-${i}`,
              deadline: "3d",
            });
          }
          const fourWaits = yield* h.call<WaitsResult>(h.commsId, "waits", { digest: true });
          expect(fourWaits.body.digest).toBeNull();
          const customThree = yield* h.call<WaitsResult>(h.commsId, "waits", {
            digest: true,
            minGroupSize: 3,
          });
          expect(customThree.body.digest).not.toBeNull();
          expect(customThree.body.next).toContain("grouped lists");

          // minGroupSize < 2 is clamped to 2: a single wait on Devon must not open a digest when Dolma is cleared.
          for (let i = 0; i < 4; i++) {
            yield* h.call(h.ownerIds[i]!, "wait_for_reply", { who: variants[i]!, cancel: true });
          }
          yield* h.call(h.ownerIds[0], "wait_for_reply", {
            who: "Devon",
            about: "solo",
            check: "usars chat replies USA-99",
            deadline: "3d",
          });
          const clampedOne = yield* h.call<WaitsResult>(h.commsId, "waits", {
            digest: true,
            minGroupSize: 1,
          });
          expect(clampedOne.body.digest).toBeNull();
          yield* h.call(h.ownerIds[1], "wait_for_reply", {
            who: "Devon",
            about: "second",
            check: "usars chat replies USA-100",
            deadline: "3d",
          });
          const clampedTwo = yield* h.call<WaitsResult>(h.commsId, "waits", {
            digest: true,
            minGroupSize: 1,
          });
          expect(clampedTwo.body.digest).not.toBeNull();
          yield* h.call(h.ownerIds[0], "wait_for_reply", { who: "Devon", cancel: true });
          yield* h.call(h.ownerIds[1], "wait_for_reply", { who: "Devon", cancel: true });

          // 5 waits on Dolma variants (0 overdue): opens digest at default minGroupSize=5.
          for (let i = 0; i < 5; i++) {
            yield* h.call(h.ownerIds[i]!, "wait_for_reply", {
              who: variants[i]!,
              about: `ask-${i}`,
              check: `usars chat replies USA-${i}`,
              deadline: "3d",
            });
          }
          const fiveWaits = yield* h.call<WaitsResult>(h.commsId, "waits", { digest: true });
          expect(fiveWaits.body.digest).not.toBeNull();
          expect(fiveWaits.body.next).toContain("grouped lists");
          expect(
            fiveWaits.body.waits.every((w) => w.bundled === false && w.bundledAt === null),
          ).toBe(true);

          // Bundling one of the 5 drops active unbundled count to 4 -> next digest call does NOT open.
          const firstId = fiveWaits.body.waits[0]!.id;
          const bundledOne = yield* h.call<ResolveWaitResult>(h.commsId, "resolve_wait", {
            decisions: [{ wait: firstId, action: "bundled" }],
            done: true,
          });
          expect(bundledOne.body.digestClosed).toBe(true);
          expect(bundledOne.body.results[0]).toContain(
            "bundled - deadline advanced without waking its thread",
          );
          expect(h.sentMessages).toEqual([]);

          const afterBundle = yield* h.call<WaitsResult>(h.commsId, "waits", { digest: true });
          expect(afterBundle.body.digest).toBeNull();
          const bundledRow = afterBundle.body.waits.find((row) => row.id === firstId)!;
          expect(bundledRow.bundled).toBe(true);
          expect(bundledRow.bundledAt).toContain("PT");
        }).pipe(Effect.provide(h.layer));
      }),
  );

  it.effect(
    "handles resolve_wait bundled, source='reply', closed threads, and ignoreClosed semantics accurately",
    () =>
      Effect.gen(function* () {
        const h = makeWaitsHarness();
        yield* Effect.gen(function* () {
          yield* TestClock.setTime(Date.parse("2026-12-23T17:00:00Z"));
          yield* h.call(h.ownerIds[0], "wait_for_reply", {
            who: "Dolma",
            about: "USA-3100 payment",
            check: "usars chat replies USA-3100",
            deadline: "1h",
          });
          yield* h.call(h.ownerIds[1], "wait_for_reply", {
            who: "Korin",
            about: "USA-3101 quote",
            email: { from: "korin@vollrath.com" },
            deadline: "1h",
          });
          yield* h.call(h.ownerIds[2], "wait_for_reply", {
            who: "Devon",
            about: "USA-3102 shipping",
            check: "usars chat replies USA-3102",
            deadline: "1h",
          });
          yield* h.call(h.ownerIds[3], "wait_for_reply", {
            who: "Alex",
            about: "USA-3103 closed thread",
            check: "usars chat replies USA-3103",
            deadline: "1h",
          });

          yield* TestClock.adjust("2 hours");
          const opened = yield* h.call<WaitsResult>(h.commsId, "waits", { digest: true });
          expect(opened.body.digest).not.toBeNull();
          const [wDolma, wKorin, wDevon, wAlex] = opened.body.waits;

          // 1. source="reply" routes combined reply without claiming user authority.
          const routed = yield* h.call<ResolveWaitResult>(h.commsId, "resolve_wait", {
            decisions: [
              {
                wait: wDolma!.id,
                action: "info",
                note: "1) Net 30 confirmed.",
                source: "reply",
              },
            ],
          });
          expect(routed.body.results[0]).toContain("info - told its thread");
          expect(h.sentMessages).toHaveLength(1);
          expect(h.sentMessages[0]!.to).toBe(h.ownerIds[0]);
          expect(h.sentMessages[0]!.text).toBe(
            "REPLY from Dolma (USA-3100 payment) (routed from a combined reply): 1) Net 30 confirmed. Your wait has ended - act on it. If you still need another answer, call wait_for_reply again.",
          );
          expect(h.sentMessages[0]!.text).not.toContain("from the user");

          // 2. source="user" keeps user wording.
          const fromUser = yield* h.call<ResolveWaitResult>(h.commsId, "resolve_wait", {
            decisions: [
              {
                wait: wDevon!.id,
                action: "info",
                note: "Max approved freight.",
                source: "user",
              },
            ],
          });
          expect(fromUser.body.results[0]).toContain("info - told its thread");
          expect(h.sentMessages).toHaveLength(2);
          expect(h.sentMessages[1]!.text).toContain("from the user:");

          // 3. bundled on closed thread removes wait without delivering and reports closed thread.
          h.settleThread(h.ownerIds[3]);
          const closedBundle = yield* h.call<ResolveWaitResult>(h.commsId, "resolve_wait", {
            decisions: [{ wait: wAlex!.id, action: "bundled" }],
          });
          expect(closedBundle.body.results[0]).toContain(
            "bundled - its thread is closed; wait removed",
          );
          expect(h.sentMessages).toHaveLength(2);

          // 4. ignoreClosed: false (default) fails on already-closed wait and keeps digest open.
          const failMissing = yield* h.call<ResolveWaitResult>(h.commsId, "resolve_wait", {
            decisions: [{ wait: wDolma!.id, action: "bundled" }],
            done: true,
          });
          expect(failMissing.body.digestClosed).toBe(false);
          expect(failMissing.body.results[0]).toContain("NOT SENT");

          // 5. ignoreClosed: true STILL fails on a real delivery failure and keeps digest open.
          h.setFailDelivery(true);
          const deliveryFailed = yield* h.call<ResolveWaitResult>(h.commsId, "resolve_wait", {
            decisions: [{ wait: wKorin!.id, action: "info", note: "retry me", source: "reply" }],
            ignoreClosed: true,
            done: true,
          });
          expect(deliveryFailed.body.digestClosed).toBe(false);
          expect(deliveryFailed.body.results[0]).toContain("NOT SENT");
          h.setFailDelivery(false);

          // 6. ignoreClosed: true skips already-closed waits cleanly and closes the digest.
          const skipClosed = yield* h.call<ResolveWaitResult>(h.commsId, "resolve_wait", {
            decisions: [
              { wait: wDolma!.id, action: "bundled" },
              { wait: wKorin!.id, action: "bundled" },
            ],
            ignoreClosed: true,
            done: true,
          });
          expect(skipClosed.body.digestClosed).toBe(true);
          expect(skipClosed.body.results).toEqual([
            `${wDolma!.id}: already closed (skipped)`,
            `${wKorin!.id} (Korin, USA-3101 quote): bundled - deadline advanced without waking its thread`,
          ]);
          // No extra delivery happened for bundled or skipped waits.
          expect(h.sentMessages).toHaveLength(2);
        }).pipe(Effect.provide(h.layer));
      }),
  );
});

describe("t3_decisions candidateThreadIds scoping (AI-770)", () => {
  it.effect(
    "loads only threads with resolved user_input in window and skips ledger.world when none exist",
    () =>
      Effect.gen(function* () {
        const now = Date.parse("2026-01-10T00:00:00.000Z");
        yield* TestClock.setTime(now);
        const projectId = ProjectId.make("project:decisions-scope");
        const callerId = ThreadId.make("t4-dec-caller");
        const matchedArchivedId = ThreadId.make("t4-dec-archived-hit");
        const unrelatedArchivedId = ThreadId.make("t4-dec-archived-miss");

        const mkShell = (id: ThreadId, title: string, archivedAt: DateTime.Utc | null) =>
          ({
            ...McpToolAccessTestkit.liveThreadShell(id),
            projectId,
            title,
            archivedAt,
            updatedAt: DateTime.makeUnsafe(now - 3600_000),
            latestRunCompletedAt: DateTime.makeUnsafe(now - 3600_000),
          }) as OrchestrationV2ThreadShell;

        const localShells = new Map<ThreadId, OrchestrationV2ThreadShell>([
          [callerId, mkShell(callerId, "Caller", null)],
          [
            matchedArchivedId,
            mkShell(matchedArchivedId, "Archived with decision", DateTime.makeUnsafe(now - 1000)),
          ],
          [
            unrelatedArchivedId,
            mkShell(
              unrelatedArchivedId,
              "Archived without decision",
              DateTime.makeUnsafe(now - 1000),
            ),
          ],
        ]);
        const worldArgs: Array<unknown> = [];

        const sqlLayer = T4Sql.layerMemory;
        const storeLayer = T4Store.layer.pipe(
          Layer.provideMerge(sqlLayer),
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const scopedLedgerLayer = Layer.succeed(
          T4Ledger.T4Ledger,
          T4Ledger.T4Ledger.of({
            world: (arg?: unknown) =>
              Effect.sync(() => {
                worldArgs.push(arg);
                const opts = arg as { threadIds?: ReadonlyArray<ThreadId> } | undefined;
                const list =
                  opts?.threadIds === undefined
                    ? [...localShells.values()]
                    : opts.threadIds.flatMap((id) => {
                        const found = localShells.get(id);
                        return found === undefined ? [] : [found];
                      });
                return {
                  threads: list,
                  byId: new Map(list.map((s) => [s.id as string, s])),
                  releaseManagers: new Set<string>(),
                  open: [],
                  live: [],
                };
              }),
            worldForOpenHandoffs: () => Effect.die("unused"),
            isReleaseManager: () => false,
            findReleaseManager: () => Effect.undefined,
            facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
          }),
        );
        const testLayer = McpHttpServer.layerT4Toolkit.pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provideMerge(scopedLedgerLayer),
          Layer.provideMerge(storeLayer),
          Layer.provideMerge(
            Layer.mergeAll(
              Layer.mock(ThreadManagement.ThreadManagementService)({
                getThreadShell: (id) => Effect.succeed(localShells.get(id as ThreadId) ?? null),
              }),
              Layer.mock(T4Delivery.T4Delivery)({}),
              Layer.mock(Project.ProjectService)({}),
              Layer.mock(ThreadLaunch.ThreadLaunchService)({}),
              Layer.mock(T4RunWatch.T4RunWatch)({}),
              Layer.mock(T4ReplyWatch.T4ReplyWatch)({}),
              Layer.mock(ScheduledTasks.ScheduledTaskService)({}),
              Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
              ServerConfig.layerTest(process.cwd(), { prefix: "t3-decisions-scope-" }).pipe(
                Layer.provide(NodeServices.layer),
              ),
              NodeServices.layer,
              NodeCrypto.layer,
            ),
          ),
        );

        yield* Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          yield* sql`CREATE TABLE orchestration_v2_projection_threads (
            thread_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            title TEXT NOT NULL,
            archived_at TEXT,
            deleted_at TEXT
          )`;
          yield* sql`CREATE TABLE orchestration_v2_projection_runtime_requests (
            thread_id TEXT, node_id TEXT, kind TEXT, status TEXT, resolved_at TEXT, payload_json TEXT
          )`;
          yield* sql`CREATE TABLE orchestration_v2_projection_turn_items (
            node_id TEXT, type TEXT, payload_json TEXT
          )`;
          yield* sql`INSERT INTO orchestration_v2_projection_threads VALUES
            (${callerId}, ${projectId}, 'Caller', NULL, NULL),
            (${matchedArchivedId}, ${projectId}, 'Archived with decision', '2026-01-09T00:00:00.000Z', NULL),
            (${unrelatedArchivedId}, ${projectId}, 'Archived without decision', '2026-01-09T00:00:00.000Z', NULL)`;

          const invokeDecisions = (args: Record<string, unknown>) =>
            Effect.gen(function* () {
              const server = yield* McpServer.McpServer;
              const result = yield* server
                .callTool({ name: "t3_decisions", arguments: args })
                .pipe(
                  Effect.provideService(
                    McpInvocationContext.McpInvocationContext,
                    scopeOf(callerId),
                  ),
                  Effect.provideService(McpSchema.McpServerClient, client),
                );
              const text = result.content[0];
              return (result.structuredContent ??
                (text?.type === "text" ? JSON.parse(text.text) : undefined)) as {
                decisions: ReadonlyArray<{ threadId: string; answer: string }>;
              };
            });

          // 1. No resolved requests in window -> 0 ledger.world calls.
          const empty = yield* invokeDecisions({ days: 7 });
          expect(empty.decisions).toEqual([]);
          expect(worldArgs).toEqual([]);

          // 2. Seed one resolved request on the archived thread -> ledger.world loads ONLY that 1 threadId.
          yield* sql`INSERT INTO orchestration_v2_projection_runtime_requests VALUES (
            ${matchedArchivedId}, 'n1', 'user_input', 'resolved', '2026-01-09T12:00:00.000Z',
            ${JSON.stringify({ id: "req1", answers: { "0": "Ship Monday only" } })}
          )`;
          yield* sql`INSERT INTO orchestration_v2_projection_turn_items VALUES (
            'n1', 'user_input_request',
            ${JSON.stringify({ requestId: "req1", questions: [{ id: "0", question: "When to ship?", options: [{ label: "Today" }] }] })}
          )`;

          const found = yield* invokeDecisions({ days: 7 });
          expect(found.decisions).toEqual([
            expect.objectContaining({
              threadId: matchedArchivedId,
              answer: "Ship Monday only",
            }),
          ]);
          expect(worldArgs).toEqual([{ includeArchived: true, threadIds: [matchedArchivedId] }]);
        }).pipe(Effect.provide(testLayer));
      }),
  );
});

describe("handing off a PR of another project's repository (AI-924)", () => {
  const appProject = McpToolAccessTestkit.liveThreadShell(OWNER).projectId;
  const ready = { message: "PR #12 is green and reviewed (USA-77)." };

  it.effect("queues it once with that project's release manager until it ships", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      yield* store.setReleaseManager(THEME_PROJECT, THEME_RM);
      delivered.length = 0;
      dispatched.length = 0;

      const check = yield* call(TWO_REPOS, "t3_handoff", { ...ready, check: true });
      expect(check.body.to.threadId).toBe(THEME_RM);
      expect(delivered).toEqual([]);

      const sent = yield* call(TWO_REPOS, "t3_handoff", ready);
      expect(sent.body.to.threadId).toBe(THEME_RM);
      expect(delivered.map(({ to }) => to)).toEqual([THEME_RM]);
      expect(delivered[0]!.text).toMatch(/^\(t4: Your queue: 1 open - #12 queued/);
      expect(yield* store.releaseQueue()).toMatchObject([
        { projectId: THEME_PROJECT, pr: 12, state: "queued", ownerThreadId: TWO_REPOS },
      ]);
      expect(dispatched).toMatchObject([
        { type: "thread.pull-request.watch", repository: "acme/theme", number: 12 },
      ]);

      // The owner finds it, and the way back from that release manager queues it again.
      const mine = yield* call(TWO_REPOS, "release_queue", {});
      expect(mine.body.entries).toMatchObject([{ pr: 12, project: "theme-upstream" }]);
      yield* call(THEME_RM, "release_queue", {
        prs: [{ pr: 12, state: "failed", note: "conflicts with main" }],
      });
      yield* call(THEME_RM, "t3_handoff", {
        to: TWO_REPOS,
        done: true,
        ask: true,
        message: "Please rebase PR #12.",
      });
      expect(delivered.at(-1)).toMatchObject({ to: TWO_REPOS });
      expect(delivered.at(-1)!.text).toContain("call `t3_handoff` without `to` and name the PR");
      expect(yield* store.openHandoffs()).toMatchObject([
        { fromThreadId: THEME_RM, toThreadId: TWO_REPOS, projectId: THEME_PROJECT },
      ]);
      const again = yield* call(TWO_REPOS, "t3_handoff", {
        done: true,
        message: "Rebased, PR #12 is green again.",
      });
      expect(again.body).toMatchObject({ settled: 1, to: { threadId: THEME_RM } });
      expect(yield* store.releaseQueue()).toMatchObject([
        { projectId: THEME_PROJECT, pr: 12, state: "queued", ownerThreadId: TWO_REPOS },
      ]);

      delivered.length = 0;
      yield* call(THEME_RM, "release_queue", { prs: [{ pr: 12, state: "shipped" }] });
      yield* T4Releases.deliverReleases();
      expect(delivered.map(({ to }) => to)).toEqual([TWO_REPOS]);
      expect(delivered[0]!.text).toContain("shipped: PR #12 live in production.");
      expect(yield* store.openHandoffs()).toEqual([]);
    }).pipe(Effect.provide(layer)),
  );

  it.effect("keeps its own project's PRs where they go today and refuses to guess", () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const queued = Effect.map(store.releaseQueue(), (rows) =>
        rows.map((row) => `${row.projectId === appProject ? "app" : "theme"}#${row.pr}`),
      );
      for (const message of [
        // Two linked PRs have this number.
        "PR #50 is green.",
        // No project has this repository.
        "https://github.com/acme/elsewhere/pull/7 is green.",
      ]) {
        delivered.length = 0;
        const refused = yield* call(TWO_REPOS, "t3_handoff", { message });
        expect(refused.isError, message).toBe(true);
        expect(JSON.stringify(refused.body)).toContain("Nothing was sent");
        expect(delivered).toEqual([]);
        expect(yield* queued).toEqual([]);
      }

      yield* call(TWO_REPOS, "t3_handoff", {
        message: "PR #31 is green. The theme follows in https://github.com/acme/theme/pull/12.",
      });
      expect(yield* queued).toEqual(["app#31"]);
      yield* call(TWO_REPOS, "t3_handoff", {
        message: "PR #50 is green: https://github.com/acme/theme/pull/50",
      });
      yield* call(TWO_REPOS, "t3_handoff", { message: "acme/app#50 is green." });
      expect((yield* queued).toSorted()).toEqual(["app#31", "app#50", "theme#50"]);
    }).pipe(Effect.provide(layer)),
  );
});
