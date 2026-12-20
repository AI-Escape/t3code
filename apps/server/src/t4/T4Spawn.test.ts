// oxlint-disable effecttsgo/node-builtin-import -- the test makes real folders in a temp dir.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { ProjectId, ThreadId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as TestClock from "effect/testing/TestClock";

import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Spawn from "./T4Spawn.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const run = <A, E>(effect: Effect.Effect<A, E, ProcessRunner.ProcessRunner>) =>
  effect.pipe(
    Effect.provide(ProcessRunner.layer.pipe(Layer.provideMerge(NodeServices.layer))),
  ) as Effect.Effect<A, E, never>;

describe("t4 worktreeRefusal", () => {
  it.live("refuses a project folder that is not a git checkout", () =>
    Effect.gen(function* () {
      const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-norepo-"));
      const refused = yield* run(
        T4Spawn.worktreeRefusal({ title: "opencode", workspaceRoot: root }),
      );
      expect(refused).toContain("is not a git repository");
      expect(refused).toContain("nothing was created");
    }),
  );

  it.live("accepts a git checkout", () =>
    Effect.gen(function* () {
      const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-repo-"));
      NodeChildProcess.execFileSync("git", ["init", "-q", root]);
      expect(
        yield* run(T4Spawn.worktreeRefusal({ title: "usa-rs", workspaceRoot: root })),
      ).toBeUndefined();
    }),
  );

  it.live("refuses a folder that does not exist", () =>
    Effect.gen(function* () {
      const refused = yield* run(
        T4Spawn.worktreeRefusal({ title: "gone", workspaceRoot: "/nonexistent/t4-spawn-test" }),
      );
      expect(refused).toContain("is not a git repository");
    }),
  );
});

describe("t4 sharedKeywords", () => {
  it("finds a live thread on the same work under another issue, and leaves separate work alone", () => {
    expect(
      T4Spawn.sharedKeywords(
        "USA-1502 Katom price import drops blank rows",
        "USA-1417 Fix Katom price import",
      ),
    ).toEqual(["katom", "price", "import"]);
    expect(T4Spawn.sharedKeywords("USA-1 Fix checkout tax", "USA-2 Fix email footer")).toEqual([]);
    expect(
      T4Spawn.sharedKeywords(
        "AI-125 Friction 11-21 fork batch",
        "AI-126 Upgrade the T3 fork to v0.1.11",
      ),
    ).toEqual([]);
  });
});

describe("t4 launch coordination and branch selection", () => {
  it.effect("serializes overlapping issue claims, avoids deadlocks, and releases on failure", () =>
    Effect.gen(function* () {
      const spawn = yield* T4Spawn.T4Spawn;
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const events: Array<string> = [];

      const first = yield* spawn
        .withLaunchLock(
          { issues: ["usa-4581", "USA-4582"] },
          Effect.gen(function* () {
            events.push("first:start");
            yield* Deferred.succeed(entered, undefined);
            yield* Deferred.await(release);
            events.push("first:end");
            return yield* Effect.fail("boom");
          }),
        )
        .pipe(Effect.result, Effect.forkChild);

      yield* Deferred.await(entered);

      // Reversed issue order still acquires in sorted order and waits cleanly for the first attempt.
      const second = yield* spawn
        .withLaunchLock(
          { issues: ["USA-4582", " USA-4581 "] },
          Effect.sync(() => {
            events.push("second");
            return "ok";
          }),
        )
        .pipe(Effect.forkChild);

      // Unrelated issues run without waiting behind USA-4581.
      const unrelated = yield* spawn.withLaunchLock(
        { issues: ["USA-9999"] },
        Effect.sync(() => {
          events.push("unrelated");
          return "independent";
        }),
      );
      expect(unrelated).toBe("independent");

      const stillWaiting = yield* Fiber.join(second).pipe(
        Effect.timeoutOption("1 second"),
        Effect.forkChild,
      );
      yield* TestClock.adjust("1 second");
      expect(Option.isNone(yield* Fiber.join(stillWaiting))).toBe(true);

      yield* Deferred.succeed(release, undefined);
      const firstResult = yield* Fiber.join(first);
      expect(firstResult._tag).toBe("Failure");
      expect(yield* Fiber.join(second)).toBe("ok");
      expect(events).toEqual(["first:start", "unrelated", "first:end", "second"]);
    }).pipe(Effect.provide(T4Spawn.layer)),
  );

  it.effect("picks distinct branches when a desired branch or suffix is already taken", () =>
    Effect.gen(function* () {
      expect(yield* T4Spawn.pickAvailableBranch("max/usa-4581", new Set(["main"]))).toBe(
        "max/usa-4581",
      );
      expect(
        yield* T4Spawn.pickAvailableBranch("max/usa-4581", new Set(["max/usa-4581"]), "abcd"),
      ).toBe("max/usa-4581-abcd");
      const taken = new Set(["max/usa-4581", "max/usa-4581-abcd"]);
      const second = yield* T4Spawn.pickAvailableBranch("max/usa-4581", taken, "abcd");
      expect(second).toMatch(/^max\/usa-4581-[0-9a-f]{4}$/);
      expect(taken.has(second)).toBe(false);
      // A nested branch `foo/bar` prevents creating `foo`; suffixing resolves it.
      expect(yield* T4Spawn.pickAvailableBranch("foo", new Set(["foo/bar"]), "1234")).toBe(
        "foo-1234",
      );
      // Reverse prefix conflict: existing `foo` prevents creating `foo/bar`; flattening resolves it.
      expect(yield* T4Spawn.pickAvailableBranch("foo/bar", new Set(["foo"]), "1234")).toBe(
        "foo-bar",
      );
      expect(
        yield* T4Spawn.pickAvailableBranch("foo/bar", new Set(["foo", "foo-bar"]), "abcd"),
      ).toBe("foo-bar-abcd");
      expect(yield* T4Spawn.pickAvailableBranch("a/b/c", new Set(["a/b"]), "1234")).toBe("a-b-c");
    }),
  );

  it.effect(
    "prefers exact issue ownership over fuzzy title similarity and reports preparing branches",
    () =>
      Effect.gen(function* () {
        const projectId = ProjectId.make("project:usa-rs");
        const caller = {
          ...liveThreadShell(ThreadId.make("caller")),
          projectId,
          title: "Orchestrator",
        };
        const owner = {
          ...liveThreadShell(ThreadId.make("t4-owner-1234")),
          projectId,
          title: "USA-4581 Confirm how ATS Manufacturing can get set up for EDI",
          status: "preparing" as const,
          branch: "max/usa-4581-edi",
        };
        const store = yield* T4Store.T4Store;
        yield* store.linkIssue({
          threadId: owner.id,
          provider: "linear",
          identifier: "USA-4581",
          url: null,
          title: null,
          linkedAt: "2026-12-11T03:05:51.000Z",
        });
        const world: T4Ledger.T4World = {
          threads: [caller, owner],
          byId: new Map([
            [caller.id, caller],
            [owner.id, owner],
          ]),
          releaseManagers: new Set(),
          open: [],
          live: [],
        };
        const ledgerLayer = Layer.mock(T4Ledger.T4Ledger)({
          world: () => Effect.succeed(world),
          isReleaseManager: () => false,
          facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
        });

        const refused = yield* T4Spawn.beforeLaunch({
          caller,
          projectId,
          issues: ["usa-4581"],
          anyway: false,
          title: "USA-4581 Confirm how ATS Manufacturing can get set up for EDI",
          message: "Start work",
        }).pipe(Effect.provide(ledgerLayer));

        expect("refused" in refused).toBe(true);
        if ("refused" in refused) {
          expect(refused.owner).toEqual({
            threadId: owner.id,
            title: owner.title,
            state: "running",
          });
          expect(refused.issue).toBe("USA-4581");
        }

        const forced = yield* T4Spawn.beforeLaunch({
          caller,
          projectId,
          issues: ["USA-4581"],
          anyway: true,
          title: "USA-4581 Confirm how ATS Manufacturing can get set up for EDI",
          message: "Start separate session",
        }).pipe(Effect.provide(ledgerLayer));
        expect("refused" in forced).toBe(false);
        if (!("refused" in forced)) {
          expect(forced.preparingBranches).toEqual(["max/usa-4581-edi"]);
        }
      }).pipe(
        Effect.provide(
          T4Store.layer.pipe(
            Layer.provideMerge(T4Sql.layerMemory),
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      ),
  );

  it.effect(
    "refuses promptless agent launches while allowing external callers, attachments, and replays",
    () =>
      Effect.gen(function* () {
        const projectId = ProjectId.make("project:ai-escape");
        const caller = {
          ...liveThreadShell(ThreadId.make("t4-caller-5590")),
          projectId,
          title: "Parent",
        };
        const world: T4Ledger.T4World = {
          threads: [caller],
          byId: new Map([[caller.id, caller]]),
          releaseManagers: new Set(),
          open: [],
          live: [],
        };
        const ledgerLayer = Layer.mock(T4Ledger.T4Ledger)({
          world: () => Effect.succeed(world),
          isReleaseManager: () => false,
          facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
        });

        for (const message of [undefined, "", "   \n\t "]) {
          const refused = yield* T4Spawn.beforeLaunch({
            caller,
            projectId,
            issues: [],
            anyway: true,
            title: "Placeholder worktree",
            message,
            attachmentsCount: 0,
          }).pipe(Effect.provide(ledgerLayer));
          expect("refused" in refused).toBe(true);
          if ("refused" in refused) {
            expect(refused.refused).toContain("Pass the task in `message`");
            expect(refused.owner).toBeUndefined();
          }
        }

        const withMessage = yield* T4Spawn.beforeLaunch({
          caller,
          projectId,
          issues: [],
          anyway: false,
          title: "Worker",
          message: "Implement the fix",
          attachmentsCount: 0,
        }).pipe(Effect.provide(ledgerLayer));
        expect("refused" in withMessage).toBe(false);
        if (!("refused" in withMessage)) {
          expect(withMessage.message).toContain("Implement the fix");
          expect(withMessage.message).toContain("Spawned by thread");
        }

        const withAttachments = yield* T4Spawn.beforeLaunch({
          caller,
          projectId,
          issues: [],
          anyway: false,
          title: "Worker with files",
          message: undefined,
          attachmentsCount: 1,
        }).pipe(Effect.provide(ledgerLayer));
        expect("refused" in withAttachments).toBe(false);
        if (!("refused" in withAttachments)) {
          expect(withAttachments.message).toContain("Spawned by thread");
        }

        const externalIdle = yield* T4Spawn.beforeLaunch({
          caller: undefined,
          projectId,
          issues: [],
          anyway: false,
          title: "CLI idle thread",
          message: undefined,
          attachmentsCount: 0,
        }).pipe(Effect.provide(ledgerLayer));
        expect("refused" in externalIdle).toBe(false);
        if (!("refused" in externalIdle)) {
          expect(externalIdle.message).toBeUndefined();
        }

        const replayed = yield* T4Spawn.beforeLaunch({
          caller,
          projectId,
          issues: [],
          anyway: true,
          title: "Replayed launch",
          message: undefined,
          attachmentsCount: 0,
          isReplaying: true,
        }).pipe(Effect.provide(ledgerLayer));
        expect("refused" in replayed).toBe(false);
      }).pipe(
        Effect.provide(
          T4Store.layer.pipe(
            Layer.provideMerge(T4Sql.layerMemory),
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      ),
  );

  it.effect("afterLaunch records a spawn handoff only when a prompt or attachment was sent", () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("project:ai-escape");
      const caller = {
        ...liveThreadShell(ThreadId.make("t4-caller-5591")),
        projectId,
        title: "Parent",
      };
      const store = yield* T4Store.T4Store;

      for (const [index, message] of ([undefined, "", "   "] as const).entries()) {
        yield* T4Spawn.afterLaunch({
          caller,
          threadId: `t4-idle-${index}`,
          projectId,
          issues: [],
          message,
          attachmentsCount: 0,
        });
      }
      expect(yield* store.openHandoffs()).toEqual([]);

      yield* T4Spawn.afterLaunch({
        caller,
        threadId: "t4-worker-msg",
        projectId,
        issues: [],
        message: "Run verification",
        attachmentsCount: 0,
      });
      yield* T4Spawn.afterLaunch({
        caller,
        threadId: "t4-worker-file",
        projectId,
        issues: [],
        message: undefined,
        attachmentsCount: 1,
      });
      const handoffs = yield* store.openHandoffs();
      expect(handoffs).toHaveLength(2);
      expect(
        handoffs.map((entry) => ({
          kind: entry.kind,
          toThreadId: entry.toThreadId,
          summary: entry.summary,
        })),
      ).toEqual([
        { kind: "spawn", toThreadId: "t4-worker-msg", summary: "Run verification" },
        { kind: "spawn", toThreadId: "t4-worker-file", summary: "" },
      ]);
    }).pipe(
      Effect.provide(
        T4Store.layer.pipe(
          Layer.provideMerge(T4Sql.layerMemory),
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
      ),
    ),
  );
});
