import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { afterEach, assert, describe, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  type ServerProvider,
  MessageId,
  ProjectId,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import * as HttpRouter from "effect/http/HttpRouter";

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { ThreadLaunchService } from "../orchestration-v2/ThreadLaunchService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import { ProjectService } from "../project/ProjectService.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import {
  defaultT4ServerConfig,
  resolveT4ServerConfig,
  T4ServerConfig,
  T4ServerConfigJson,
} from "./T4Config.ts";
import { T4Delivery, T4DeliveryError, type T4DeliverInput } from "./T4Delivery.ts";
import { roleOf } from "./T4Facts.ts";
import * as T4Http from "./T4Http.ts";
import {
  briefUpdatedMessage,
  checkInMessage,
  deleteRole,
  forceCheckInMessage,
  inQuietHours,
  mergeItems,
  runRole,
  saveRole,
  sweep,
  syncRoleState,
  triggerMessage,
} from "./T4Roles.ts";
import { activeThreadRoleFor, clearActiveThreadRoles } from "./roleInstructions.ts";
import * as T4Sql from "./T4Sql.ts";
import { layer as layerT4Store, T4Store, type T4RoleRow } from "./T4Store.ts";
import { isTransientNetworkError } from "./transientNetwork.ts";
import {
  claudeAutoCompactWindowFor,
  compactAtTokensFor,
  hasOwnCompactionPoint,
  setThreadCompaction,
} from "./threadCompaction.ts";

const empty = {
  state: "",
  since: null,
  lastRunAt: null,
  lastOk: null,
  lastError: null,
  failures: 0,
  lastFailNoteAt: null,
  lastFiredAt: null,
  seen: [],
  pending: [],
  pendingSince: null,
};
const item = (id: string) => ({ id, title: `issue ${id}`, url: `https://x/${id}` });
const now = Date.parse("2026-11-23T20:00:00.000Z");
const decodeConfig = Schema.decodeSync(T4ServerConfigJson);
const noSchedules = Layer.mock(ScheduledTaskService)({
  list: () => Effect.succeed({ tasks: [] }),
});

describe("t4 roles", () => {
  afterEach(() => {
    clearActiveThreadRoles();
  });
  it("records a trigger's first run as a baseline without pending items", () => {
    const { next, added } = mergeItems(empty, [item("a"), item("b")], now);
    assert.equal(added, 0);
    assert.deepEqual(next.seen, ["a", "b"]);
    assert.equal(next.pending.length, 0);
  });

  it("queues only items it has not seen, from the second run on", () => {
    const second = { ...empty, lastOk: true, since: "2026-11-23T19:55:00.000Z", seen: ["a"] };
    const { next, added } = mergeItems(second, [item("a"), item("c")], now);
    assert.equal(added, 1);
    assert.deepEqual(
      next.pending.map((p) => p.id),
      ["c"],
    );
    assert.equal(next.pendingSince, "2026-11-23T20:00:00.000Z");
    const again = mergeItems(next, [item("c")], now + 60_000);
    assert.equal(again.added, 0);
    // The batch window keeps counting from the first pending item.
    assert.equal(again.next.pendingSince, "2026-11-23T20:00:00.000Z");
  });

  it("writes one message for several triggers, capped per trigger", () => {
    const many = Array.from({ length: 33 }, (_, i) => item(String(i)));
    const text = triggerMessage(
      [
        { label: "New Sentry issues", items: [item("x")] },
        { label: "Red main", items: many },
      ],
      { id: "role-1", title: "Sentry watch - usa-rs" },
    );
    assert.include(text, "**New Sentry issues**: 1 new");
    assert.include(text, "- [issue x](https://x/x)");
    assert.include(text, "**Red main**: 33 new");
    assert.include(text, "- and 3 more");
    assert.include(text, "end your turn in one line");
    assert.include(text, "~/.config/t4/roles/role-1.md");
  });

  it("includes the live role brief in scheduled check-in prompts when present", () => {
    const withBrief = checkInMessage(
      { id: "role-lin", title: "Linear orchestrator - usa-rs" },
      { label: "Untracked sweep", prompt: "Sweep email, Slack, and issue chats." },
      "Stop pitching held backlog issues.",
    );
    assert.include(
      withBrief,
      "Scheduled check-in - **Untracked sweep** (Linear orchestrator - usa-rs).",
    );
    assert.include(withBrief, "Current brief:\nStop pitching held backlog issues.");
    assert.include(withBrief, "Sweep email, Slack, and issue chats.");
    assert.include(withBrief, "~/.config/t4/roles/role-lin.md");

    const withoutBrief = checkInMessage(
      { id: "role-lin", title: "Linear orchestrator - usa-rs" },
      { label: "Untracked sweep", prompt: "Sweep email." },
      "   ",
    );
    assert.notInclude(withoutBrief, "Current brief:");
    assert.include(withoutBrief, "Sweep email.");
  });

  it("includes live brief, check-in prompts, and notebook in on-demand check-ins", () => {
    const single = forceCheckInMessage(
      { id: "role-lin", title: "Linear orchestrator - usa-rs" },
      {
        brief: "Sweep email and Slack.",
        checkIns: [{ id: "c1", label: "Daily", cron: "0 12 * * 1-5", prompt: "Run the sweep." }],
      },
    );
    assert.include(single, "Check-in requested (Linear orchestrator - usa-rs).");
    assert.include(single, "Current brief:\nSweep email and Slack.");
    assert.include(single, "Run the sweep.");
    assert.include(single, "~/.config/t4/roles/role-lin.md");

    const multi = forceCheckInMessage(
      { id: "role-trio", title: "Trio ops" },
      {
        brief: "",
        checkIns: [
          { id: "c1", label: "Weekly", cron: "0 9 * * 0", prompt: "Review glucose." },
          { id: "c2", label: "Monthly", cron: "0 9 1 * *", prompt: "Check TestFlight." },
        ],
      },
    );
    assert.notInclude(multi, "Current brief:");
    assert.include(multi, "**Weekly:**\nReview glucose.");
    assert.include(multi, "**Monthly:**\nCheck TestFlight.");
  });

  it("formats brief update notifications for existing role threads", () => {
    const updated = briefUpdatedMessage(
      { id: "role-lin", title: "Linear orchestrator - usa-rs" },
      "Cross-reference email, Slack, and dashboard issue chats.",
    );
    assert.isTrue(updated.startsWith("t4 role brief updated - **Linear orchestrator - usa-rs**:"));
    assert.include(updated, "Cross-reference email, Slack, and dashboard issue chats.");
    assert.include(updated, "~/.config/t4/roles/role-lin.md");
    assert.include(updated, "no card needed");

    const cleared = briefUpdatedMessage(
      { id: "role-lin", title: "Linear orchestrator - usa-rs" },
      "   ",
    );
    assert.include(cleared, "(brief cleared)");
  });

  it("knows quiet hours in Pacific time, across midnight", () => {
    const quiet = { start: "22:00", end: "07:00" };
    // 2026-11-24T06:30Z is 22:30 PST on the 23rd; 15:00Z is 07:00 PST.
    assert.isTrue(inQuietHours(quiet, Date.parse("2026-11-24T06:30:00.000Z")));
    assert.isTrue(inQuietHours(quiet, Date.parse("2026-11-24T14:59:00.000Z")));
    assert.isFalse(inQuietHours(quiet, Date.parse("2026-11-24T15:00:00.000Z")));
    assert.isFalse(inQuietHours(null, Date.parse("2026-11-24T06:30:00.000Z")));
    assert.isTrue(
      inQuietHours({ start: "12:00", end: "13:00" }, Date.parse("2026-11-23T20:30:00.000Z")),
    );
  });

  it("gives a standing role thread the role role", () => {
    assert.equal(roleOf({ id: "t", title: "Sentry watch PM" }, false, new Map(), true), "role");
    assert.equal(
      roleOf({ id: "t", title: "Release manager" }, true, new Map(), true),
      "release-manager",
    );
  });

  it("keeps a compaction point per thread", () => {
    setThreadCompaction(new Map([["t4-rm-1", 150_000]]));
    assert.equal(compactAtTokensFor("t4-rm-1"), 150_000);
    assert.equal(compactAtTokensFor("other"), undefined);
    assert.equal(compactAtTokensFor(null), undefined);
    // AI-190: Claude never compacts below 250k; Codex keeps the point as set.
    assert.equal(claudeAutoCompactWindowFor(150_000), "283000");
    assert.equal(claudeAutoCompactWindowFor(400_000), "433000");
    setThreadCompaction(new Map([["t4-rm-1", 150_000]]), { defaultAt: 250_000 });
    assert.equal(compactAtTokensFor("t4-rm-1"), 150_000);
    assert.equal(compactAtTokensFor("other"), 250_000);
    assert.equal(hasOwnCompactionPoint("other"), false);
    assert.equal(hasOwnCompactionPoint("t4-rm-1"), true);
    setThreadCompaction(new Map(), { defaultAt: 0 });
    assert.equal(compactAtTokensFor("other"), undefined);
  });

  it.each([
    { compaction: { standingAtTokens: 175_000 }, expected: 175_000 },
    { compaction: { standingAtTokens: 150_000, pmAtTokens: 350_000 }, expected: 350_000 },
    { compaction: { standingAtTokens: 150_000, pmAtTokens: null }, expected: null },
  ])(
    "resolves a $expected PM compaction point alongside standing roles",
    ({ compaction, expected }) => {
      const config = resolveT4ServerConfig(decodeConfig({ compaction }));
      assert.equal(config.pmCompactAtTokens, expected);
      assert.equal(config.standingCompactAtTokens, compaction.standingAtTokens);
    },
  );

  it.effect("delivers brief edits to an existing enabled role thread and syncs check-ins", () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("proj-1");
      const threadId = ThreadId.make("t4-role-existing");
      const shell = liveThreadShell(threadId);
      const storedRoles = new Map<string, T4RoleRow>();
      const meta = new Map<string, string>();
      const delivered: Array<T4DeliverInput> = [];
      const broken = { deliver: false };
      const duringTrigger = { run: Effect.void as Effect.Effect<void> };
      const upsertedCheckIns: Array<{ prompt: string }> = [];

      const initialConfig = {
        brief: "Old brief.",
        model: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "claude-opus-5-5" },
        compactAtTokens: 250_000,
        checkIns: [{ id: "daily", label: "Daily", cron: "0 12 * * 1-5", prompt: "Sweep now." }],
        triggers: [],
        quietHours: null,
        maxTriggerTurnsPerDay: 50,
      };
      storedRoles.set("role-1", {
        id: "role-1",
        kind: "linear-orchestrator",
        title: "Linear orchestrator - usa-rs",
        projectId,
        threadId,
        enabled: true,
        configJson: JSON.stringify(initialConfig),
        createdAt: "2026-12-01T00:00:00.000Z",
        updatedAt: "2026-12-01T00:00:00.000Z",
      });

      const layer = Layer.mergeAll(
        SecureRandom.layerWebCrypto,
        Layer.succeed(T4ServerConfig, defaultT4ServerConfig),
        Layer.mock(ServerSettingsService)({}),
        Layer.mock(T4Store)({
          roles: () => Effect.sync(() => [...storedRoles.values()]),
          upsertRole: (row) =>
            Effect.sync(() => {
              storedRoles.set(row.id, row);
            }),
          meta: (key) => Effect.sync(() => meta.get(key)),
          setMeta: (key, value) =>
            Effect.sync(() => {
              meta.set(key, value);
            }),
          deleteMeta: (key) => Effect.sync(() => void meta.delete(key)),
          releaseManagers: () => Effect.succeed(new Map()),
          threadRoles: () => Effect.succeed(new Map()),
        }),
        Layer.mock(ProjectService)({
          getById: (id) =>
            Effect.succeed(
              id === projectId
                ? Option.some({ id: projectId, workspaceRoot: "/srv/Code/usa-rs" } as never)
                : Option.none(),
            ),
        }),
        Layer.mock(ThreadManagementService)({
          getThreadShell: (id) => Effect.succeed(id === threadId ? shell : null),
          getShellSnapshot: () => Effect.succeed({ threads: [shell] } as never),
          dispatch: () => Effect.void as never,
        }),
        Layer.mock(ThreadLaunchService)({
          launch: () =>
            Effect.succeed({
              projection: { thread: { id: ThreadId.make("t4-role-new") } },
            } as never),
        }),
        Layer.mock(ScheduledTaskService)({
          list: () => Effect.succeed({ tasks: [] }),
          upsert: (input) =>
            Effect.sync(() => {
              upsertedCheckIns.push({ prompt: input.prompt });
              return { task: { id: ScheduledTaskId.make("task-1") } } as never;
            }),
          delete: () => Effect.void as never,
        }),
        Layer.mock(ProcessRunner.ProcessRunner)({
          run: () =>
            Effect.suspend(() => duringTrigger.run).pipe(
              Effect.as({ stdout: '{"items":[]}', stderr: "", code: 0, timedOut: false } as never),
            ),
        }),
        Layer.mock(T4Delivery)({
          deliver: (input) =>
            Effect.suspend(() => {
              if (broken.deliver)
                return Effect.fail(new T4DeliveryError({ message: "box asleep" }));
              delivered.push(input);
              return Effect.succeed({
                messageId: MessageId.make("msg-1"),
                delivery: "started" as const,
                how: "started",
              });
            }),
        }),
      );

      yield* Effect.provide(
        Effect.gen(function* () {
          // 1. Editing the brief notifies the existing thread and refreshes check-in prompt.
          const updated = yield* saveRole({
            id: "role-1",
            kind: "linear-orchestrator",
            title: "Linear orchestrator - usa-rs",
            projectId,
            enabled: true,
            config: { ...initialConfig, brief: "New sweep brief." },
          });
          assert.isFalse("error" in updated);
          assert.equal(delivered.length, 1);
          assert.equal(delivered[0]!.target.id, threadId);
          assert.isTrue(delivered[0]!.patient);
          assert.include(delivered[0]!.text, "t4 role brief updated");
          assert.include(delivered[0]!.text, "New sweep brief.");
          assert.include(upsertedCheckIns.at(-1)!.prompt, "Current brief:\nNew sweep brief.");

          // 2. Re-saving with the same brief (ignoring whitespace) sends no duplicate notice.
          yield* saveRole({
            id: "role-1",
            kind: "linear-orchestrator",
            title: "Linear orchestrator - usa-rs",
            projectId,
            enabled: true,
            config: { ...initialConfig, brief: "  New sweep brief.  " },
          });
          assert.equal(delivered.length, 1);

          // A brief its thread could not be told waits for the next tick, which sends what is saved
          // by then, also when it was edited while the tick's triggers ran (AI-837).
          const trigger = {
            id: "mail",
            label: "Mail",
            command: "mail",
            everyMinutes: 1,
            batchMinutes: 0,
            enabled: true,
          };
          const edit = (brief: string) =>
            saveRole({
              id: "role-1",
              kind: "linear-orchestrator",
              title: "Linear orchestrator - usa-rs",
              projectId,
              enabled: true,
              config: { ...initialConfig, brief, triggers: [trigger] },
            });
          yield* edit("New sweep brief.");
          yield* TestClock.adjust("1 hour");
          broken.deliver = true;
          yield* edit("Third brief.");
          assert.isTrue(Exit.isFailure(yield* Effect.exit(runRole("role-1"))));
          const services = yield* Effect.context<Layer.Success<typeof layer>>();
          yield* TestClock.adjust("1 hour");
          duringTrigger.run = edit("Fourth brief.").pipe(
            Effect.andThen(Effect.sync(() => void (broken.deliver = false))),
            Effect.provide(services),
            Effect.orDie,
          );
          yield* runRole("role-1");
          duringTrigger.run = Effect.void;
          yield* TestClock.adjust("1 hour");
          yield* runRole("role-1");
          assert.deepEqual(
            delivered.slice(1).map((d) => d.text.split("\n")[0]!.split(" (")[0]),
            [
              "t4 role brief updated - **Linear orchestrator - usa-rs**:",
              "Check-in requested",
              "Check-in requested",
            ],
          );
          assert.include(delivered[1]!.text, "Fourth brief.");
          assert.include(delivered[2]!.text, "Fourth brief.");
          delivered.length = 1;

          // 3. Creating a brand-new role uses roleIntro only (no duplicate brief-updated notice).
          const created = yield* saveRole({
            kind: "sentry-watch",
            title: "Sentry watch",
            projectId,
            enabled: true,
            config: { ...initialConfig, brief: "Watch Sentry." },
          });
          assert.isFalse("error" in created);
          assert.equal(delivered.length, 1);
        }),
        layer,
      );
    }),
  );

  it("classifies transient network errors vs real config/auth failures (AI-465)", () => {
    for (const err of [
      "exit 1: t4-probe: gh api repos/AI-Escape/t4/actions/runs: error connecting to api.github.com check your internet connection",
      "exit 1: t4-probe: cannot reach Sentry: [Errno -3] Temporary failure in name resolution",
      "exit 1: t4-probe: the command timed out",
      "timed out after 60 s",
      "the check ran past 90 seconds",
      // AI-529: rate limits and server errors (GitHub answers a rate limit as HTTP 403).
      "exit 1: t4-probe: gh api repos/Supermaxman/mserv/actions/runs: gh: API rate limit exceeded for user ID 1005359. If you reach out to GitHub Support for help, please include the request ID B860:31A244 (HTTP 403)",
      "exit 1: t4-probe: gh api repos/AI-Escape/t4/actions/runs: You have exceeded a secondary rate limit (HTTP 403)",
      "exit 1: t4-probe: Linear rate limited; try again in a minute",
      "exit 1: t4-probe: Sentry answered HTTP 429: Too Many Requests",
      "exit 1: t4-probe: Sentry answered HTTP 503: upstream connect error or disconnect/reset before headers",
      "exit 1: t4-probe: gh api repos/AI-Escape/t4/actions/runs: HTTP 502: Bad Gateway",
      "exit 1: t4-probe: the command took over 50 s",
    ]) {
      assert.isTrue(isTransientNetworkError(err), `expected transient: ${err}`);
    }
    for (const err of [
      "exit 1: t4-probe: Sentry 401 Unauthorized",
      "exit 1: t4-probe: gh: HTTP 403 Forbidden",
      "exit 1: t4-probe: missing SENTRY_AUTH_TOKEN key",
      "exit 2: usars: unknown command 'chat'",
      "not the trigger JSON: error connecting to something",
      "not the trigger JSON: API rate limit exceeded",
      "exit 1: t4-probe: gh api repos/AI-Escape/t4/actions/runs: Resource not accessible by personal access token (HTTP 403)",
      "",
    ]) {
      assert.isFalse(isTransientNetworkError(err), `expected non-transient: ${err}`);
    }
  });

  it.effect(
    "backs off quietly on transient network/DNS trigger failures during a WAN outage and recovers without waking idle roles (AI-465)",
    () =>
      Effect.gen(function* () {
        const projectId = ProjectId.make("proj-rm");
        const threadId = ThreadId.make("t4-rm-proj");
        const shell = {
          ...liveThreadShell(threadId, { activeRunId: null }),
          status: "idle" as const,
        };
        const meta = new Map<string, string>();
        const delivered: Array<T4DeliverInput> = [];
        let runs = 0;
        const probeResult = {
          code: 1,
          stdout: "",
          stderr:
            "t4-probe: gh api repos/AI-Escape/t4/actions/runs: error connecting to api.github.com check your internet connection",
          timedOut: false,
        };

        const roleRow: T4RoleRow = {
          id: "role-rm-proj-rm",
          kind: "release-manager",
          title: "Release manager — t4",
          projectId,
          threadId,
          enabled: true,
          configJson: JSON.stringify({
            brief: "",
            model: null,
            compactAtTokens: 200_000,
            checkIns: [],
            triggers: [
              {
                id: "deploy-failed",
                label: "Production deploy failed",
                command: "t4-probe gh-main-red --name-match deploy",
                everyMinutes: 5,
                batchMinutes: 0,
                enabled: true,
              },
            ],
            quietHours: null,
            maxTriggerTurnsPerDay: 24,
          }),
          createdAt: "2026-12-01T00:00:00.000Z",
          updatedAt: "2026-12-01T00:00:00.000Z",
        };

        const layer = Layer.mergeAll(
          noSchedules,
          Layer.succeed(T4ServerConfig, defaultT4ServerConfig),
          Layer.mock(T4Store)({
            roles: () => Effect.succeed([roleRow]),
            upsertRole: () => Effect.void,
            meta: (key) => Effect.sync(() => meta.get(key)),
            setMeta: (key, value) => Effect.sync(() => void meta.set(key, value)),
            deleteMeta: () => Effect.void,
            releaseManagers: () => Effect.succeed(new Map([[projectId, threadId]])),
            threadRoles: () => Effect.succeed(new Map()),
          }),
          Layer.mock(ProjectService)({
            getById: (id) =>
              Effect.succeed(
                id === projectId
                  ? Option.some({ id: projectId, workspaceRoot: "/srv/Code/t4" } as never)
                  : Option.none(),
              ),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(id === threadId ? shell : null),
            getShellSnapshot: () => Effect.succeed({ threads: [shell] } as never),
          }),
          Layer.mock(T4Delivery)({
            deliver: (input) =>
              Effect.sync(() => {
                delivered.push(input);
                return {
                  messageId: MessageId.make("msg-1"),
                  delivery: "started",
                  how: "started",
                };
              }),
          }),
          Layer.mock(ProcessRunner.ProcessRunner)({
            run: () =>
              Effect.sync(() => {
                runs += 1;
                return { ...probeResult } as never;
              }),
          }),
        );

        yield* TestClock.setTime(Date.parse("2026-12-15T16:40:00.000Z"));
        yield* Effect.provide(
          Effect.gen(function* () {
            // Establish baseline first so trigger is live.
            Object.assign(probeResult, { code: 0, stdout: '{"items":[]}', stderr: "" });
            yield* sweep;
            assert.equal(runs, 1);

            // Simulate a 60-minute WAN outage: 3 failures at 5m intervals, then 15m backoff.
            Object.assign(probeResult, {
              code: 1,
              stdout: "",
              stderr:
                "t4-probe: gh api repos/AI-Escape/t4/actions/runs: error connecting to api.github.com check your internet connection",
            });
            for (let i = 0; i < 3; i++) {
              yield* TestClock.adjust("5 minutes");
              yield* sweep;
            }
            assert.equal(runs, 4);
            assert.equal(delivered.length, 0);

            // Backed off to 15 minutes: 5 minutes later should NOT re-run.
            yield* TestClock.adjust("5 minutes");
            yield* sweep;
            assert.equal(runs, 4);
            assert.equal(delivered.length, 0);

            // 10 more minutes (15m total): runs once more, still silent (< 3h).
            yield* TestClock.adjust("10 minutes");
            yield* sweep;
            assert.equal(runs, 5);
            assert.equal(delivered.length, 0);

            // Internet recovers after 15m: probe succeeds and delivers a real failed deploy.
            Object.assign(probeResult, {
              code: 0,
              stdout: JSON.stringify({
                items: [{ id: "run:42:1", title: "Deploy failed" }],
              }),
              stderr: "",
            });
            yield* TestClock.adjust("15 minutes");
            yield* sweep;
            assert.equal(runs, 6);
            assert.equal(delivered.length, 1);
            assert.include(delivered[0]!.text, "Deploy failed");

            // Negative control: a real 401 auth failure still wakes the role after 3 failures.
            Object.assign(probeResult, {
              code: 1,
              stdout: "",
              stderr: "t4-probe: gh: HTTP 401 Unauthorized",
            });
            for (let i = 0; i < 3; i++) {
              yield* TestClock.adjust("5 minutes");
              yield* sweep;
            }
            assert.equal(delivered.length, 2);
            assert.include(delivered[1]!.text, "failed 3 times in a row");
            assert.include(delivered[1]!.text, "401 Unauthorized");
          }),
          layer,
        );
      }),
  );

  it.effect("never wakes the role for a transient failure, however long it lasts (AI-529)", () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("proj-long");
      const threadId = ThreadId.make("t4-rm-long");
      const shell = {
        ...liveThreadShell(threadId, { activeRunId: null }),
        status: "idle" as const,
      };
      const meta = new Map<string, string>();
      const delivered: Array<T4DeliverInput> = [];
      let probeError = "t4-probe: cannot reach host: Could not resolve host: typo.invalid";

      const roleRow: T4RoleRow = {
        id: "role-rm-proj-long",
        kind: "release-manager",
        title: "Release manager — long",
        projectId,
        threadId,
        enabled: true,
        configJson: JSON.stringify({
          brief: "",
          model: null,
          compactAtTokens: 200_000,
          checkIns: [],
          triggers: [
            {
              id: "deploy-failed",
              label: "Production deploy failed",
              command: "t4-probe gh-main-red --name-match deploy",
              everyMinutes: 5,
              batchMinutes: 0,
              enabled: true,
            },
          ],
          quietHours: null,
          maxTriggerTurnsPerDay: 24,
        }),
        createdAt: "2026-12-01T00:00:00.000Z",
        updatedAt: "2026-12-01T00:00:00.000Z",
      };

      const layer = Layer.mergeAll(
        noSchedules,
        Layer.succeed(T4ServerConfig, defaultT4ServerConfig),
        Layer.mock(T4Store)({
          roles: () => Effect.succeed([roleRow]),
          upsertRole: () => Effect.void,
          meta: (key) => Effect.sync(() => meta.get(key)),
          setMeta: (key, value) => Effect.sync(() => void meta.set(key, value)),
          deleteMeta: () => Effect.void,
          releaseManagers: () => Effect.succeed(new Map([[projectId, threadId]])),
          threadRoles: () => Effect.succeed(new Map()),
        }),
        Layer.mock(ProjectService)({
          getById: (id) =>
            Effect.succeed(
              id === projectId
                ? Option.some({ id: projectId, workspaceRoot: "/srv/Code/t4" } as never)
                : Option.none(),
            ),
        }),
        Layer.mock(ThreadManagementService)({
          getThreadShell: (id) => Effect.succeed(id === threadId ? shell : null),
          getShellSnapshot: () => Effect.succeed({ threads: [shell] } as never),
        }),
        Layer.mock(T4Delivery)({
          deliver: (input) =>
            Effect.sync(() => {
              delivered.push(input);
              return {
                messageId: MessageId.make("msg-1"),
                delivery: "started",
                how: "started",
              };
            }),
        }),
        Layer.mock(ProcessRunner.ProcessRunner)({
          run: () =>
            Effect.sync(
              () =>
                ({
                  code: 1,
                  stdout: "",
                  stderr: probeError,
                  timedOut: false,
                }) as never,
            ),
        }),
      );

      yield* TestClock.setTime(Date.parse("2026-12-15T16:40:00.000Z"));
      yield* Effect.provide(
        Effect.gen(function* () {
          // 3 failures over 10 minutes -> silent.
          yield* sweep;
          yield* TestClock.adjust("5 minutes");
          yield* sweep;
          yield* TestClock.adjust("5 minutes");
          yield* sweep;
          assert.equal(delivered.length, 0);

          // 2h40m later (still under 3h): still silent.
          yield* TestClock.adjust("160 minutes");
          yield* sweep;
          assert.equal(delivered.length, 0);

          // Past 3 hours, and a day later: still silent, still retrying every 15 minutes.
          yield* TestClock.adjust("20 minutes");
          yield* sweep;
          assert.equal(delivered.length, 0);
          // The shared GitHub user runs out of requests (2026-12-17): GitHub says 403.
          probeError =
            "t4-probe: gh api repos/Supermaxman/mserv/actions/runs: gh: API rate limit exceeded for user ID 1005359. (HTTP 403)";
          for (let i = 0; i < 96; i++) {
            yield* TestClock.adjust("15 minutes");
            yield* sweep;
          }
          assert.equal(delivered.length, 0);
        }),
        layer,
      );
    }),
  );

  it.effect("moves release managers' deploy check from every 5 minutes to 15, once (AI-544)", () =>
    Effect.gen(function* () {
      const meta = new Map<string, string>();
      const rmRow = (projectId: string, everyMinutes: number): T4RoleRow => ({
        id: `role-rm-${projectId}`,
        kind: "release-manager",
        title: `Release manager — ${projectId}`,
        projectId: ProjectId.make(projectId),
        threadId: ThreadId.make(`t4-rm-${projectId}`),
        enabled: true,
        configJson: JSON.stringify({
          brief: "",
          model: null,
          compactAtTokens: 200_000,
          checkIns: [],
          triggers: [
            {
              id: "deploy-failed",
              label: "Production deploy failed",
              command: "t4-probe gh-main-red --name-match deploy",
              everyMinutes,
              batchMinutes: 0,
              enabled: false,
            },
          ],
          quietHours: null,
          maxTriggerTurnsPerDay: 24,
        }),
        createdAt: "2026-12-01T00:00:00.000Z",
        updatedAt: "2026-12-01T00:00:00.000Z",
      });
      const rows = [rmRow("usa-rs", 5), rmRow("zappy", 10)];
      const every = (projectId: string) =>
        JSON.parse(rows.find((r) => r.projectId === projectId)!.configJson).triggers[0]
          .everyMinutes;
      const layer = Layer.mergeAll(
        noSchedules,
        Layer.succeed(T4ServerConfig, defaultT4ServerConfig),
        Layer.mock(T4Store)({
          roles: () => Effect.sync(() => [...rows]),
          upsertRole: (row) =>
            Effect.sync(() => {
              rows[rows.findIndex((r) => r.id === row.id)] = row;
            }),
          meta: (key) => Effect.sync(() => meta.get(key)),
          setMeta: (key, value) => Effect.sync(() => void meta.set(key, value)),
          deleteMeta: () => Effect.void,
          releaseManagers: () =>
            Effect.succeed(new Map(rows.map((r) => [r.projectId as string, r.threadId as string]))),
          threadRoles: () => Effect.succeed(new Map()),
        }),
        Layer.mock(ProjectService)({ getById: () => Effect.succeedNone }),
        Layer.mock(ThreadManagementService)({
          getThreadShell: () => Effect.succeed(null),
          getShellSnapshot: () => Effect.succeed({ threads: [] } as never),
        }),
        Layer.mock(T4Delivery)({ deliver: () => Effect.die("no delivery expected") }),
        Layer.mock(ProcessRunner.ProcessRunner)({ run: () => Effect.die("no probe expected") }),
      );
      yield* Effect.provide(
        Effect.gen(function* () {
          yield* sweep;
          assert.equal(every("usa-rs"), 15);
          // An interval other than the old default was someone's choice.
          assert.equal(every("zappy"), 10);
          assert.isTrue(meta.has("rm-deploy-trigger-every-15"));

          // Set back to 5 by hand afterwards: left alone.
          rows[0] = rmRow("usa-rs", 5);
          yield* sweep;
          assert.equal(every("usa-rs"), 5);
        }),
        layer,
      );
    }),
  );

  it.effect(
    "syncs active role metadata for standing roles and unbacked release managers, and registers new roles before launch (AI-569)",
    () =>
      Effect.gen(function* () {
        const projA = ProjectId.make("proj-a");
        const projB = ProjectId.make("proj-b");
        const rmAThread = ThreadId.make("t4-rm-a");
        const rmBThread = ThreadId.make("t4-rm-b");
        const sentryThread = ThreadId.make("t4-role-sentry");
        const disabledThread = ThreadId.make("t4-role-disabled");
        const rmAShell = { ...liveThreadShell(rmAThread), title: "Release manager — alpha" };
        const rmBShell = { ...liveThreadShell(rmBThread), title: "Release manager — beta" };
        const sentryShell = { ...liveThreadShell(sentryThread), title: "Sentry watch — alpha" };

        const storedRoles = new Map<string, T4RoleRow>([
          [
            "role-rm-proj-a",
            {
              id: "role-rm-proj-a",
              kind: "release-manager",
              title: "Release manager — alpha",
              projectId: projA,
              threadId: rmAThread,
              enabled: true,
              configJson: JSON.stringify({
                brief: "Custom alpha RM brief.",
                model: null,
                compactAtTokens: 150_000,
                checkIns: [],
                triggers: [],
                quietHours: null,
                maxTriggerTurnsPerDay: 24,
              }),
              createdAt: "2026-12-01T00:00:00.000Z",
              updatedAt: "2026-12-01T00:00:00.000Z",
            },
          ],
          [
            "role-sentry",
            {
              id: "role-sentry",
              kind: "sentry-watch",
              title: "Sentry watch — alpha",
              projectId: projA,
              threadId: sentryThread,
              enabled: true,
              configJson: JSON.stringify({
                brief: "Silence noisy healthchecks.",
                model: null,
                compactAtTokens: 250_000,
                checkIns: [],
                triggers: [],
                quietHours: null,
                maxTriggerTurnsPerDay: 50,
              }),
              createdAt: "2026-12-01T00:00:00.000Z",
              updatedAt: "2026-12-01T00:00:00.000Z",
            },
          ],
          [
            "role-disabled",
            {
              id: "role-disabled",
              kind: "comms",
              title: "Comms (off)",
              projectId: projA,
              threadId: disabledThread,
              enabled: false,
              configJson: JSON.stringify({
                brief: "Disabled brief.",
                model: null,
                compactAtTokens: 250_000,
                checkIns: [],
                triggers: [],
                quietHours: null,
                maxTriggerTurnsPerDay: 50,
              }),
              createdAt: "2026-12-01T00:00:00.000Z",
              updatedAt: "2026-12-01T00:00:00.000Z",
            },
          ],
        ]);

        let roleSeenDuringLaunch: ReturnType<typeof activeThreadRoleFor>;
        const layer = Layer.mergeAll(
          SecureRandom.layerWebCrypto,
          Layer.succeed(T4ServerConfig, defaultT4ServerConfig),
          Layer.mock(ServerSettingsService)({}),
          Layer.mock(T4Store)({
            roles: () => Effect.sync(() => [...storedRoles.values()]),
            upsertRole: (row) => Effect.sync(() => void storedRoles.set(row.id, row)),
            deleteRole: (id) => Effect.sync(() => void storedRoles.delete(id)),
            meta: () => Effect.undefined,
            setMeta: () => Effect.void,
            deleteMeta: () => Effect.void,
            releaseManagers: () =>
              Effect.succeed(
                new Map<string, string>([
                  [projA, rmAThread],
                  [projB, rmBThread],
                ]),
              ),
            threadRoles: () => Effect.succeed(new Map()),
          }),
          Layer.mock(ProjectService)({
            getById: (id) =>
              Effect.succeed(
                id === projA
                  ? Option.some({ id: projA, workspaceRoot: "/srv/Code/alpha" } as never)
                  : Option.none(),
              ),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) =>
              Effect.succeed(
                id === rmAThread
                  ? rmAShell
                  : id === rmBThread
                    ? rmBShell
                    : id === sentryThread
                      ? sentryShell
                      : null,
              ),
            getShellSnapshot: () => Effect.succeed({ threads: [rmAShell, sentryShell] } as never),
            dispatch: () => Effect.void as never,
          }),
          Layer.mock(ThreadLaunchService)({
            launch: (req) =>
              Effect.sync(() => {
                roleSeenDuringLaunch = activeThreadRoleFor(req.threadId);
                return { projection: { thread: { id: req.threadId } } } as never;
              }),
          }),
          Layer.mock(ScheduledTaskService)({
            upsert: () => Effect.die("no check-ins"),
            delete: () => Effect.void as never,
          }),
          Layer.mock(T4Delivery)({ deliver: () => Effect.die("no delivery") }),
        );

        yield* Effect.provide(
          Effect.gen(function* () {
            yield* syncRoleState;

            // Release manager backed by t4_roles keeps its customized brief.
            assert.deepEqual(activeThreadRoleFor(rmAThread), {
              id: "role-rm-proj-a",
              kind: "release-manager",
              title: "Release manager — alpha",
              brief: "Custom alpha RM brief.",
            });
            // Release manager only in t4_release_managers still gets fallback metadata with shell title.
            assert.deepEqual(activeThreadRoleFor(rmBThread), {
              id: "role-rm-proj-b",
              kind: "release-manager",
              title: "Release manager — beta",
              brief: "",
            });
            // Enabled standing role is registered with its live brief; disabled role is excluded.
            assert.deepEqual(activeThreadRoleFor(sentryThread), {
              id: "role-sentry",
              kind: "sentry-watch",
              title: "Sentry watch — alpha",
              brief: "Silence noisy healthchecks.",
            });
            assert.isUndefined(activeThreadRoleFor(disabledThread));

            // Deleting a role removes it from the active registry immediately.
            yield* deleteRole("role-sentry");
            assert.isUndefined(activeThreadRoleFor(sentryThread));

            // Creating a new role registers its metadata BEFORE launches.launch runs.
            const created = yield* saveRole({
              kind: "comms",
              title: "Comms",
              projectId: projA,
              enabled: true,
              config: {
                brief: "Own waits on people.",
                model: {
                  instanceId: ProviderInstanceId.make("claudeAgent"),
                  model: "claude-opus-5-5",
                },
                compactAtTokens: 250_000,
                checkIns: [],
                triggers: [],
                quietHours: null,
                maxTriggerTurnsPerDay: 50,
              },
            });
            assert.isFalse("error" in created);
            assert.isDefined(roleSeenDuringLaunch);
            assert.equal(roleSeenDuringLaunch!.kind, "comms");
            assert.equal(roleSeenDuringLaunch!.brief, "Own waits on people.");
          }),
          layer,
        );
      }),
  );

  it.effect(
    "moves legacy 150k/200k release manager compaction defaults to >= 300k once, keeps custom values, and uses RM default when compactAtTokens is null (AI-569)",
    () =>
      Effect.gen(function* () {
        const meta = new Map<string, string>();
        const rmRow = (projectId: string, compactAtTokens: number | null): T4RoleRow => ({
          id: `role-rm-${projectId}`,
          kind: "release-manager",
          title: `Release manager — ${projectId}`,
          projectId: ProjectId.make(projectId),
          threadId: ThreadId.make(`t4-rm-${projectId}`),
          enabled: true,
          configJson: JSON.stringify({
            brief: "",
            model: null,
            compactAtTokens,
            checkIns: [],
            triggers: [],
            quietHours: null,
            maxTriggerTurnsPerDay: 24,
          }),
          createdAt: "2026-12-01T00:00:00.000Z",
          updatedAt: "2026-12-01T00:00:00.000Z",
        });
        const rows = [
          rmRow("usa-rs", 200_000),
          rmRow("legacy-150", 150_000),
          rmRow("custom", 260_000),
          rmRow("unset", null),
        ];
        const compactOf = (projectId: string) =>
          JSON.parse(rows.find((r) => r.projectId === projectId)!.configJson).compactAtTokens;
        const layer = Layer.mergeAll(
          noSchedules,
          Layer.succeed(T4ServerConfig, {
            ...defaultT4ServerConfig,
            releaseManagerCompactAtTokens: 300_000,
            standingCompactAtTokens: 150_000,
          }),
          Layer.mock(T4Store)({
            roles: () => Effect.sync(() => [...rows]),
            upsertRole: (row) =>
              Effect.sync(() => {
                rows[rows.findIndex((r) => r.id === row.id)] = row;
              }),
            meta: (key) => Effect.sync(() => meta.get(key)),
            setMeta: (key, value) => Effect.sync(() => void meta.set(key, value)),
            deleteMeta: () => Effect.void,
            releaseManagers: () =>
              Effect.succeed(
                new Map(rows.map((r) => [r.projectId as string, r.threadId as string])),
              ),
            threadRoles: () => Effect.succeed(new Map()),
          }),
          Layer.mock(ProjectService)({ getById: () => Effect.succeedNone }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: () => Effect.succeed(null),
            getShellSnapshot: () => Effect.succeed({ threads: [] } as never),
          }),
          Layer.mock(T4Delivery)({ deliver: () => Effect.die("no delivery expected") }),
          Layer.mock(ProcessRunner.ProcessRunner)({ run: () => Effect.die("no probe expected") }),
        );

        yield* Effect.provide(
          Effect.gen(function* () {
            yield* sweep;
            assert.equal(compactOf("usa-rs"), 300_000);
            assert.equal(compactOf("legacy-150"), 300_000);
            assert.equal(compactOf("custom"), 260_000);
            assert.isNull(compactOf("unset"));
            assert.isTrue(meta.has("rm-compact-at-300k"));
            // A release-manager row with compactAtTokens: null uses releaseManagerCompactAtTokens, not standingCompactAtTokens.
            assert.equal(compactAtTokensFor("t4-rm-unset"), 300_000);
            assert.equal(compactAtTokensFor("t4-rm-usa-rs"), 300_000);
            assert.equal(compactAtTokensFor("t4-rm-custom"), 260_000);

            // A later manual change back to 200_000 is preserved because the migration ran once.
            rows[0] = rmRow("usa-rs", 200_000);
            yield* sweep;
            assert.equal(compactOf("usa-rs"), 200_000);
            assert.equal(compactAtTokensFor("t4-rm-usa-rs"), 200_000);
          }),
          layer,
        );
      }),
  );

  it.effect("serves and saves fallbacks for one role and for all of them (AI-930)", () =>
    Effect.gen(function* () {
      const projectId = ProjectId.make("proj-1");
      const choice = (model: string, effort = "high") => ({ model, effort });
      const fromFile = [choice("claude-opus-5-6")];
      const model = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.2-sol" };
      const provider = (driver: string, optionId: string, slugs: ReadonlyArray<string>) =>
        ({
          instanceId: driver,
          driver,
          enabled: true,
          installed: true,
          status: "ready",
          auth: { status: "authenticated" },
          models: slugs.map((slug) => ({
            slug,
            name: slug,
            capabilities: {
              optionDescriptors: [
                { type: "select", id: optionId, options: ["low", "high"].map((id) => ({ id })) },
              ],
            },
          })),
        }) as unknown as ServerProvider;
      const providers = [
        provider("claudeAgent", "effort", ["claude-opus-5-6", "claude-fable-5-2"]),
        provider("codex", "reasoningEffort", ["gpt-6.2-sol", "gpt-6.3-astra"]),
        provider("antigravity", "thought_level", ["gemini-4-neon"]),
      ];
      const layer = Layer.mergeAll(
        SecureRandom.layerWebCrypto,
        noSchedules,
        layerT4Store.pipe(Layer.provide(T4Sql.layerMemory), Layer.provide(NodeCrypto.layer)),
        Layer.succeed(T4ServerConfig, {
          ...defaultT4ServerConfig,
          ...resolveT4ServerConfig(decodeConfig({ roleFallbacks: fromFile })),
          releaseManagerModel: model,
        }),
        Layer.mock(EnvironmentAuth)({
          authenticateHttpRequest: () =>
            Effect.succeed({
              sessionId: AuthSessionId.make("dashboard"),
              subject: "dashboard",
              method: "bearer-access-token",
              scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
            }),
        }),
        Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed(providers) }),
        Layer.mock(ProjectService)({
          getById: () => Effect.succeedSome({ id: projectId, workspaceRoot: "/x" } as never),
        }),
        Layer.mock(ThreadManagementService)({
          getShellSnapshot: () => Effect.succeed({ threads: [] } as never),
        }),
        Layer.mock(ThreadLaunchService)({}),
        Layer.mock(T4Delivery)({}),
      );
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(layer);
      const call = (path: string, body?: unknown) =>
        Effect.promise(async () => {
          const response = await handler(
            new Request(`http://t4.local/api/t4/roles${path}`, {
              method: body === undefined ? "GET" : "POST",
              headers: { authorization: "Bearer fixture", "content-type": "application/json" },
              ...(body === undefined ? {} : { body: JSON.stringify(body) }),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return { status: response.status, body: (await response.json()) as any };
        });
      const role = (fallbacks?: unknown, id?: string) => ({
        ...(id === undefined ? {} : { id }),
        kind: "sentry-watch",
        title: "Sentry watch",
        projectId,
        enabled: false,
        config: {
          brief: "",
          model,
          compactAtTokens: null,
          checkIns: [],
          triggers: [],
          quietHours: null,
          maxTriggerTurnsPerDay: 5,
          ...(fallbacks === undefined ? {} : { fallbacks }),
        },
      });

      // The file's list counts until one is saved, and an empty one is a choice too.
      const first = yield* call("");
      assert.deepEqual(first.body.fallbacks, fromFile);
      assert.deepEqual(first.body.releaseManager.model, model);
      const both = [choice("claude-opus-5-6", "low"), choice("gemini-4-neon")];
      assert.deepEqual(yield* call("/fallbacks", { fallbacks: both }), {
        status: 200,
        body: { ok: true, fallbacks: both },
      });
      assert.deepEqual((yield* call("")).body.fallbacks, both);
      yield* call("/fallbacks", { fallbacks: [] });
      assert.deepEqual((yield* call("")).body.fallbacks, []);

      const own = [choice("gpt-6.2-sol"), choice("gemini-4-neon")];
      const made = yield* call("", role());
      assert.equal(made.status, 200, JSON.stringify(made.body));
      const { id } = made.body.role;
      const saved = Effect.map(call(""), ({ body }) => body.roles[0]);
      assert.isNull((yield* saved).status.fallback);
      // `t4-role` and an older dashboard tab send none: what is stored stays, also when that is none.
      const withoutList = role(undefined, id);
      assert.deepEqual((yield* call("", withoutList)).body.role.config, withoutList.config);
      assert.deepEqual((yield* saved).config, withoutList.config);
      for (const fallbacks of [own, [], null]) {
        const config = { ...withoutList.config, fallbacks };
        for (const sent of [role(fallbacks, id), withoutList]) {
          assert.deepEqual((yield* call("", sent)).body.role.config, config);
          assert.deepEqual((yield* saved).config, config);
        }
      }

      for (const [fallbacks, error] of [
        [[...both, ...own], /at most 3/],
        [[both[0], choice("claude-opus-5-6")], /only once/],
        [[choice("gpt-1")], /does not know the model "gpt-1"/],
        [[choice("gemini-4-neon", "max")], /no effort "max"/],
      ] as const) {
        for (const refused of [
          yield* call("/fallbacks", { fallbacks }),
          yield* call("", role(fallbacks, id)),
        ]) {
          assert.equal(refused.status, 400);
          assert.match(refused.body.error, error);
        }
      }
      assert.isNull((yield* saved).config.fallbacks);

      // A list keeps the entry of a provider that was turned off since and lists no models now.
      yield* call("", role(own, id));
      providers.splice(1, 1);
      assert.equal((yield* call("", role([own[0]], id))).status, 200);
    }),
  );
});
