import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import { type OrchestrationV2ThreadShell, ProjectId, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as SqlError from "effect/sql/SqlError";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Settle from "./T4Settle.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const PROJECT_ID = ProjectId.make("p-usa");

const makeShell = (
  id: string,
  over: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell =>
  ({
    id: ThreadId.make(id),
    projectId: PROJECT_ID,
    title: id,
    worktreePath: null,
    archivedAt: null,
    deletedAt: null,
    settledAt: null,
    settledOverride: null,
    status: "completed",
    activeRunId: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    latestUserMessageAt: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: ThreadId.make(id),
    },
    ...over,
  }) as OrchestrationV2ThreadShell;

interface HarnessOptions {
  readonly shells?: Map<string, OrchestrationV2ThreadShell>;
  readonly messages?: Map<
    string,
    Array<{ id: string; role: "user" | "assistant"; createdAt: DateTime.Utc }>
  >;
  readonly preSeed?: (store: T4Store.T4StoreShape) => Effect.Effect<void, SqlError.SqlError>;
}

const makeHarness = (options: HarnessOptions = {}) => {
  const shells = options.shells ?? new Map<string, OrchestrationV2ThreadShell>();
  const messages = options.messages ?? new Map();
  const dispatched: Array<{ type: string; threadId?: string }> = [];
  const delivered: Array<{
    threadId: string;
    text: string;
    createdBy?: string;
    creationSource?: string;
  }> = [];

  const baseLayer = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const rawStoreLayer = T4Store.layer.pipe(
    Layer.provide(T4Sql.layerMemory),
    Layer.provide(baseLayer),
  );
  const storeLayer = options.preSeed
    ? Layer.effect(
        T4Store.T4Store,
        Effect.gen(function* () {
          const store = yield* T4Store.T4Store;
          yield* options.preSeed!(store).pipe(Effect.orDie);
          return store;
        }),
      ).pipe(Layer.provide(rawStoreLayer))
    : rawStoreLayer;
  const threadManagementLayer = Layer.mock(ThreadManagementService.ThreadManagementService)({
    getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
    getShellSnapshot: (filter) =>
      Effect.sync(() => {
        const all = [...shells.values()];
        const wanted = filter?.threadIds ? new Set<string>(filter.threadIds) : null;
        const active = all.filter(
          (s) => s.archivedAt === null && s.deletedAt === null && (!wanted || wanted.has(s.id)),
        );
        const archived = all.filter(
          (s) => s.archivedAt !== null && s.deletedAt === null && (!wanted || wanted.has(s.id)),
        );
        return {
          threads: filter?.location === "archive" ? [] : active,
          archivedThreads: filter?.location === "active" ? [] : archived,
        } as never;
      }),
    getProjectThreadRecords: (ref) =>
      Effect.succeed({ messages: messages.get(ref.threadId) ?? [] } as never),
    dispatch: (command) =>
      Effect.sync(() => {
        dispatched.push({
          type: command.type,
          ...("threadId" in command ? { threadId: command.threadId } : {}),
        });
        return { sequence: dispatched.length } as never;
      }),
  });
  const deliveryLayer = Layer.mock(T4Delivery.T4Delivery)({
    deliver: (input) =>
      Effect.sync(() => {
        delivered.push({
          threadId: input.target.id,
          text: input.text,
          ...(input.createdBy !== undefined ? { createdBy: input.createdBy } : {}),
          ...(input.creationSource !== undefined ? { creationSource: input.creationSource } : {}),
        });
        return { mode: "message", messageId: "sys-1" } as never;
      }),
  });
  const processLayer = Layer.mock(ProcessRunner.ProcessRunner)({});
  const configLayer = Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig);
  const ledgerLayer = T4Ledger.layer.pipe(
    Layer.provide(Layer.mergeAll(storeLayer, configLayer, threadManagementLayer)),
  );
  const settleLayer = T4Settle.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        ledgerLayer,
        storeLayer,
        deliveryLayer,
        configLayer,
        threadManagementLayer,
        processLayer,
        baseLayer,
      ),
    ),
  );
  const layer = Layer.mergeAll(settleLayer, storeLayer, ledgerLayer, configLayer);
  return { layer, shells, messages, dispatched, delivered };
};

describe("T4Settle (AI-451 clean 5-rule settle)", () => {
  it.effect("enforces only the 5 core settle refusal rules", () => {
    const owner = makeShell("t4-owner", { title: "USA-4977 Set up separate domains" });
    const requester = makeShell("t4-req", { title: "Requester thread" });
    const peer = makeShell("t4-peer", { title: "Peer thread" });
    const rm = makeShell("t4-rm", { title: "Release manager — usa-rs" });
    const rmFork = makeShell("t4-rm-fork", {
      title: "Release manager — usa-rs fork",
      lineage: {
        parentThreadId: rm.id,
        relationshipToParent: "fork",
        rootThreadId: rm.id,
      },
    });
    const roleThread = makeShell("t4-role", { title: "Sentry watch" });
    const shells = new Map(
      [owner, requester, peer, rm, rmFork, roleThread].map((s) => [s.id as string, s]),
    );
    const { layer } = makeHarness({ shells });

    return Effect.gen(function* () {
      const settle = yield* T4Settle.T4Settle;
      const store = yield* T4Store.T4Store;

      // Baseline: normal thread with linked issue and no debts settles freely.
      yield* store.linkIssue({
        threadId: owner.id,
        provider: "linear",
        identifier: "USA-4977",
        url: "https://linear.app/usa/issue/USA-4977",
        title: "Separate domains",
        linkedAt: "2026-12-14T00:00:00Z",
      });
      assert.isUndefined(yield* settle.refusal(owner));

      // Rule 1: release manager (titled or registered) never settles, but a fork is not an RM.
      const rmRefusal = yield* settle.refusal(rm);
      assert.include(rmRefusal ?? "", "release managers never settle");
      assert.isUndefined(yield* settle.refusal(rmFork));

      // Rule 2: user-kept thread refuses settle until lifted.
      yield* store.setKeepOpen(owner.id, { at: "2026-12-14T00:00:00Z", by: "user" });
      assert.include((yield* settle.refusal(owner)) ?? "", "keep this thread open");
      yield* store.setKeepOpen(owner.id, null);
      assert.isUndefined(yield* settle.refusal(owner));

      // Rule 3: standing role never settles.
      yield* store.upsertRole({
        id: "role-sentry",
        kind: "sentry",
        title: "Sentry watch",
        projectId: PROJECT_ID,
        threadId: roleThread.id,
        enabled: true,
        configJson: "{}",
        createdAt: "2026-12-01T00:00:00Z",
        updatedAt: "2026-12-01T00:00:00Z",
      });
      assert.include((yield* settle.refusal(roleThread)) ?? "", 'standing role "Sentry watch"');

      // Rule 4: live owed incoming handoff refuses settle; settling it clears the block.
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: requester.id,
        fromTitle: requester.title,
        toThreadId: owner.id,
        projectId: PROJECT_ID,
        summary: "Please verify",
      });
      const nonRmOwedRefusal = (yield* settle.refusal(owner)) ?? "";
      assert.include(nonRmOwedRefusal, "you still owe an answer to");
      assert.include(nonRmOwedRefusal, "answer with `t3_handoff` (to that thread, done) first");
      yield* store.settleHandoffs({ fromThreadId: requester.id, toThreadId: owner.id });
      assert.isUndefined(yield* settle.refusal(owner));

      // Rule 4b: owing a release manager teaches omitting `to` to hand off a PR vs passing `to`.
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: rm.id,
        fromTitle: rm.title,
        toThreadId: owner.id,
        projectId: PROJECT_ID,
        summary: "PR #999 needs rebase",
      });
      const rmOwedRefusal = (yield* settle.refusal(owner)) ?? "";
      assert.include(
        rmOwedRefusal,
        "answer with `t3_handoff` (omit `to` with `done: true` to hand off a PR to the release manager; otherwise pass `to` and `done: true`) first (`t3_owed`)",
      );
      yield* store.settleHandoffs({ fromThreadId: rm.id, toThreadId: owner.id });
      assert.isUndefined(yield* settle.refusal(owner));

      // Outgoing handoff to a non-RM peer does NOT block settle.
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: owner.id,
        fromTitle: owner.title,
        toThreadId: peer.id,
        projectId: PROJECT_ID,
        summary: "FYI",
      });
      assert.isUndefined(yield* settle.refusal(owner));

      // Rule 5: live pending release-manager handoff refuses settle until RM answers.
      yield* store.setReleaseManager(PROJECT_ID, rm.id);
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: owner.id,
        fromTitle: owner.title,
        toThreadId: rm.id,
        projectId: PROJECT_ID,
        summary: "PR #999 green",
      });
      const pendingReleaseRefusal = (yield* settle.refusal(owner)) ?? "";
      assert.include(pendingReleaseRefusal, "the release manager still owes you `shipped:`");
      assert.include(
        pendingReleaseRefusal,
        "tell the release manager with `t3_handoff` (`to` the release manager, `ask: true`) and wait for its answer",
      );
      yield* store.settleHandoffs({ fromThreadId: owner.id, toThreadId: rm.id });
      assert.isUndefined(yield* settle.refusal(owner));
    }).pipe(Effect.provide(layer));
  });

  it.effect(
    "treats existing completion/recovery meta rows as inert while preserving t4_meta history",
    () => {
      const stuck = makeShell("t4-usa-4977", { title: "USA-4977 Set up separate domains" });
      const { layer, dispatched } = makeHarness({
        shells: new Map([[stuck.id as string, stuck]]),
        preSeed: (store) =>
          Effect.gen(function* () {
            yield* store.setMeta(`completion-open:${stuck.id}`, "pending");
            yield* store.setMeta(`completion-baseline:${stuck.id}`, '{"hash":"old"}');
            yield* store.setMeta(`completion-armed:${stuck.id}`, "1");
            yield* store.setMeta(`recovery-armed:${stuck.id}`, "1");
            yield* store.setMeta("workflow-commit-watches", '[{"threadId":"keep-me"}]');
            yield* store.linkIssue({
              threadId: stuck.id,
              provider: "linear",
              identifier: "USA-4977",
              url: null,
              title: null,
              linkedAt: "2026-12-14T00:00:00Z",
            });
          }),
      });

      return Effect.gen(function* () {
        const settle = yield* T4Settle.T4Settle;
        const store = yield* T4Store.T4Store;

        // Existing t4_meta history stays intact, and T4Settle ignores it completely.
        assert.equal(yield* store.meta(`completion-open:${stuck.id}`), "pending");
        assert.equal(yield* store.meta(`completion-baseline:${stuck.id}`), '{"hash":"old"}');
        assert.equal(yield* store.meta(`completion-armed:${stuck.id}`), "1");
        assert.equal(yield* store.meta(`recovery-armed:${stuck.id}`), "1");
        assert.equal(yield* store.meta("workflow-commit-watches"), '[{"threadId":"keep-me"}]');
        assert.lengthOf(yield* store.issueLinks(stuck.id), 1);

        assert.isUndefined(yield* settle.refusal(stuck));
        yield* settle.request(stuck);
        yield* settle.sweep;
        assert.deepEqual(dispatched, [{ type: "thread.settle", threadId: stuck.id }]);
      }).pipe(Effect.provide(layer));
    },
  );

  it.effect(
    "defers settle until idle, dispatches thread.settle, and cancels on new user message",
    () => {
      const tRunning = makeShell("t4-run", {
        title: "Running thread",
        status: "running",
        activeRunId: "run-1" as never,
      });
      const tMessaged = makeShell("t4-msg", { title: "Messaged thread" });
      const tNotice = makeShell("t4-notice", { title: "Notice-only thread" });
      const shells = new Map([tRunning, tMessaged, tNotice].map((s) => [s.id as string, s]));
      const messages = new Map<
        string,
        Array<{ id: string; role: "user" | "assistant"; createdAt: DateTime.Utc }>
      >();
      const { layer, dispatched, delivered } = makeHarness({ shells, messages });

      return Effect.gen(function* () {
        const settle = yield* T4Settle.T4Settle;
        const store = yield* T4Store.T4Store;

        // 1. Running thread stays pending until idle.
        const notes = yield* settle.request(tRunning);
        assert.isTrue(notes.some((n) => n.includes('settling "Running thread"')));
        yield* settle.sweep;
        assert.isEmpty(dispatched);
        assert.isTrue((yield* store.settleRequests()).has(tRunning.id));

        // Once idle, sweep dispatches thread.settle and clears the request.
        shells.set(
          tRunning.id,
          makeShell(tRunning.id, { title: tRunning.title, status: "completed", activeRunId: null }),
        );
        yield* settle.sweep;
        assert.deepEqual(dispatched, [{ type: "thread.settle", threadId: tRunning.id }]);
        assert.isFalse((yield* store.settleRequests()).has(tRunning.id));

        // 2. Non-notice user message arriving after request cancels settle and delivers notice.
        yield* settle.request(tMessaged);
        const later = DateTime.makeUnsafe((yield* Clock.currentTimeMillis) + 10_000);
        shells.set(
          tMessaged.id,
          makeShell(tMessaged.id, { title: tMessaged.title, latestUserMessageAt: later }),
        );
        messages.set(tMessaged.id, [{ id: "u-late", role: "user", createdAt: later }]);
        yield* settle.sweep;
        assert.isFalse((yield* store.settleRequests()).has(tMessaged.id));
        assert.equal(dispatched.length, 1);
        assert.equal(delivered.length, 1);
        assert.equal(delivered[0]?.threadId, tMessaged.id);
        assert.include(delivered[0]?.text ?? "", "your settle was cancelled");
        assert.equal(delivered[0]?.createdBy, "system");
        assert.equal(delivered[0]?.creationSource, "server");

        // 3. Notice-only message arriving after request still allows settle.
        yield* settle.request(tNotice);
        yield* store.addNotice("notice-1");
        shells.set(
          tNotice.id,
          makeShell(tNotice.id, { title: tNotice.title, latestUserMessageAt: later }),
        );
        messages.set(tNotice.id, [{ id: "notice-1", role: "user", createdAt: later }]);
        yield* settle.sweep;
        assert.deepEqual(dispatched[1], { type: "thread.settle", threadId: tNotice.id });
        assert.isFalse((yield* store.settleRequests()).has(tNotice.id));
      }).pipe(Effect.provide(layer));
    },
  );
});
