// oxlint-disable effecttsgo/node-builtin-import -- the test uses a temporary account state directory.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { ProviderInstanceId, RunId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import { afterEach, beforeEach, describe, expect, it, vi } from "vite-plus/test";

import { limitRecoveryCommands } from "../orchestration-v2/UsageLimitRecoveryWorker.ts";
import type { ProjectionLimitRecoveryCandidate } from "../orchestration-v2/ProjectionStore.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { accountStateWritten } from "./accountStateFile.ts";
import {
  markClaudeAccountExhausted,
  pickClaudeAccount,
  resetClaudeAccountState,
  trackClaudeProcess,
} from "./claudeAccounts.ts";
import {
  codexAccountFromSessionId,
  codexAccountSessionId,
  markCodexAccountExhausted,
  resetCodexAccountState,
  resolveCodexReusableSessionId,
} from "./codexAccounts.ts";
import { comparePlaces, limitResumePlaces, type WaitingThread } from "./limitResumeOrder.ts";
import {
  bookedLogin,
  cancelStart,
  findStart,
  loginStarted,
  resetResumePace,
  setWeeklyUse,
  startsPerGap,
  takeStart,
} from "./limitResumePace.ts";
import type { T4World } from "./T4Ledger.ts";

const MIN = 60_000;
const RESET = Date.parse("2026-11-09T12:00:00.000Z");

/** A thread a limit stopped at `stoppedAt`, armed to resume at `resetAt`. */
const stopped = (name: string, stoppedAt: number, resetAt = RESET) => {
  const runId = RunId.make(`run:${name}`);
  const resetIso = DateTime.formatIso(DateTime.makeUnsafe(resetAt));
  return {
    id: ThreadId.make(`thread:${name}`),
    modelSelection: {
      instanceId: ProviderInstanceId.make("claudeAgent"),
      model: "claude-opus-5-5",
    },
    status: "failed",
    lastErrorClass: "usage_limit",
    latestRunId: runId,
    usageLimitResetAt: resetIso,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    latestRunCompletedAt: DateTime.makeUnsafe(stoppedAt),
    updatedAt: DateTime.makeUnsafe(stoppedAt),
    limitRecovery: { runId, resetAt: resetIso, autoResume: true },
    snoozedUntil: null,
  } as ProjectionLimitRecoveryCandidate;
};

const asked = (threadId: string, instanceId = "claudeAgent") => ({
  threadId,
  instanceId,
  model: "test-model",
});

const resumed = ({ commands }: ReturnType<typeof limitRecoveryCommands>) =>
  commands
    .filter(({ command }) => command.type === "message.dispatch")
    .map(({ thread }) => thread.id);

beforeEach(() => {
  vi.stubEnv("T4_CLAUDE_ACCOUNTS_FILE", undefined);
  vi.stubEnv("T4_CLAUDE_ACCOUNTS", undefined);
  vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", undefined);
  vi.stubEnv("T4_CODEX_ACCOUNTS_STATE", undefined);
});

afterEach(() => {
  vi.unstubAllEnvs();
  resetClaudeAccountState();
  resetCodexAccountState();
  resetResumePace();
});

describe("t4 limit resume pace", () => {
  it("keeps the oldest stops through a second Claude limit and wakes at the next usable reset", async () => {
    const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "resume-pace-"));
    try {
      vi.stubEnv("T4_CLAUDE_ACCOUNTS_STATE", NodePath.join(dir, "state.json"));
      NodeFS.writeFileSync(NodePath.join(dir, "seat.token"), "token");
      vi.stubEnv("T4_CLAUDE_ACCOUNTS", NodePath.join(dir, "seat.token"));
      vi.stubEnv("CLAUDE_CONFIG_DIR", dir);
      resetClaudeAccountState();
      const first = ["a", "b", "c"].map((id) => stopped(id, RESET - 90 * MIN));
      expect(resumed(limitRecoveryCommands(first, true, RESET))).toHaveLength(3);
      const waiting = [stopped("e", RESET - 10 * MIN), stopped("d", RESET - 20 * MIN)];
      const retry = RESET + 5 * MIN;
      const free = RESET + 30 * MIN;
      markClaudeAccountExhausted("seat", free, retry);
      markClaudeAccountExhausted("seat", free + MIN, retry, process.env, "fable");
      const fable = {
        ...stopped("f", RESET - 30 * MIN),
        modelSelection: { ...first[0]!.modelSelection, model: "claude-fable-5-2" },
      };
      const held = limitRecoveryCommands([...waiting, fable], true, retry);
      expect(resumed(held)).toEqual([]);
      expect(held.blockedUntil).toBe(free);
      // None took a slot: every one the login has is free at its reset.
      for (const id of ["1", "2", "3"])
        expect(takeStart(asked(id), free - 1)).toEqual({ retryAt: free, blocked: true });
      const ready = limitRecoveryCommands([...waiting, fable], true, free);
      expect(resumed(ready)).toEqual(["thread:d", "thread:e"]);
      expect(ready.blockedUntil).toBe(free + MIN);
      expect(resumed(limitRecoveryCommands([fable], true, free + MIN))).toEqual(["thread:f"]);
    } finally {
      await accountStateWritten(NodePath.join(dir, "state.json"));
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("holds queued Codex retries while every configured Codex account is exhausted", async () => {
    const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "resume-pace-codex-"));
    try {
      const seatHome = NodePath.join(dir, "fleet-1");
      NodeFS.mkdirSync(seatHome, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(seatHome, "auth.json"),
        JSON.stringify({ OPENAI_API_KEY: "test-key" }),
      );
      const accountsFile = NodePath.join(dir, "accounts.json");
      NodeFS.writeFileSync(
        accountsFile,
        JSON.stringify({ accounts: [{ key: "fleet-1", home: seatHome }] }),
      );
      vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", accountsFile);
      vi.stubEnv("T4_CODEX_ACCOUNTS_STATE", NodePath.join(dir, "state.json"));
      resetCodexAccountState();

      const codexStopped = (id: string, stoppedAt: number) => ({
        ...stopped(id, stoppedAt),
        modelSelection: {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-6.2-sol",
        },
      });
      const retry = RESET + 5 * MIN;
      const free = RESET + 30 * MIN;
      markCodexAccountExhausted("fleet-1", free, retry);

      const waiting = [codexStopped("b", RESET - 10 * MIN), codexStopped("a", RESET - 20 * MIN)];
      const held = limitRecoveryCommands(waiting, true, retry);
      expect(resumed(held)).toEqual([]);
      expect(held.blockedUntil).toBe(free);

      const ready = limitRecoveryCommands(waiting, true, free);
      expect(resumed(ready)).toEqual(["thread:a", "thread:b"]);
    } finally {
      await accountStateWritten(NodePath.join(dir, "state.json"));
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("resumes three threads per five minutes at a reset, oldest stop first", () => {
    const threads = ["e", "b", "a", "d", "c"].map((name) =>
      stopped(name, RESET - 3 * 3_600_000 + name.charCodeAt(0) * MIN),
    );
    expect(resumed(limitRecoveryCommands(threads, true, RESET))).toEqual([
      "thread:a",
      "thread:b",
      "thread:c",
    ]);
    // The next sweeps find the rest still due and wait for the pace.
    const rest = threads.filter((t) => ["thread:d", "thread:e"].includes(t.id));
    expect(limitRecoveryCommands(rest, true, RESET + 4 * MIN).paced).toBe(2);
    expect(resumed(limitRecoveryCommands(rest, true, RESET + 4 * MIN))).toEqual([]);
    expect(resumed(limitRecoveryCommands(rest, true, RESET + 5 * MIN))).toEqual([
      "thread:d",
      "thread:e",
    ]);
  });

  it("hands a thread to another free account at once, outside the pace", () => {
    for (const id of ["1", "2", "3"]) takeStart(asked(id), RESET);
    const handOff = stopped("hand-off", RESET - 30_000, RESET + 30_000);
    expect(resumed(limitRecoveryCommands([handOff], true, RESET + 30_000))).toEqual([
      "thread:hand-off",
    ]);
  });

  it("frees a slot when the oldest of the last batch is a gap old", () => {
    const pace = { batch: 3, gapMs: 5 * MIN };
    const next = (at: number) => findStart(asked("next"), at, { pace });
    expect(next(0)).toEqual({ login: "main" });
    for (const at of [0, MIN, 2 * MIN])
      expect(takeStart(asked(`${at}`), at, { pace })).toEqual({ login: "main" });
    expect(next(3 * MIN)).toEqual({ retryAt: 5 * MIN, blocked: false });
    expect(takeStart(asked("fourth"), 5 * MIN, { pace })).toEqual({ login: "main" });
    expect(next(5 * MIN)).toEqual({ retryAt: 6 * MIN, blocked: false });
  });
});

// t4 fork (AI-877)
describe("t4 limit resumes over several logins", () => {
  const CODEX = ProviderInstanceId.make("codex");
  let dir = "";

  const useClaudeLogins = (keys: ReadonlyArray<string>) => {
    for (const key of keys) NodeFS.writeFileSync(NodePath.join(dir, `${key}.token`), key);
    vi.stubEnv(
      "T4_CLAUDE_ACCOUNTS",
      keys.map((key) => NodePath.join(dir, `${key}.token`)).join(","),
    );
    vi.stubEnv("T4_CLAUDE_ACCOUNTS_STATE", NodePath.join(dir, "claude.json"));
    vi.stubEnv("CLAUDE_CONFIG_DIR", dir);
    resetClaudeAccountState();
  };
  const useCodexLogins = (keys: ReadonlyArray<string>) => {
    const accounts = keys.map((key) => {
      const home = NodePath.join(dir, key);
      NodeFS.mkdirSync(home, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(home, "auth.json"),
        JSON.stringify({ OPENAI_API_KEY: key }),
      );
      return { key, home };
    });
    NodeFS.writeFileSync(NodePath.join(dir, "codex-list.json"), JSON.stringify({ accounts }));
    vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", NodePath.join(dir, "codex-list.json"));
    vi.stubEnv("T4_CODEX_ACCOUNTS_STATE", NodePath.join(dir, "codex.json"));
    resetCodexAccountState();
  };
  const weekly = (key: string, usedPercent: number, at: number, resetsAt: string | null = null) =>
    setWeeklyUse("claudeAgent", [{ key, window: "seven_day", usedPercent, resetsAt }], at);

  beforeEach(() => {
    dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "resume-logins-"));
  });
  afterEach(async () => {
    await accountStateWritten(NodePath.join(dir, "claude.json"));
    await accountStateWritten(NodePath.join(dir, "codex.json"));
    NodeFS.rmSync(dir, { recursive: true, force: true });
  });

  /** Sweeps every minute from the reset and opens each resume's process, as ClaudeAdapter does. */
  const resumeAll = (
    threads: ReadonlyArray<ProjectionLimitRecoveryCandidate>,
    atMinute: (minute: number, now: number) => void = () => {},
  ) => {
    const started: Array<{ id: string; login: string; minute: number }> = [];
    let waiting = threads;
    for (let minute = 0; waiting.length > 0 && minute < 24 * 60; minute++) {
      const now = RESET + minute * MIN;
      atMinute(minute, now);
      for (const id of resumed(limitRecoveryCommands(waiting, true, now))) {
        const login = pickClaudeAccount(
          now,
          process.env,
          "claude-opus-5-5",
          bookedLogin(id, "claudeAgent", now),
        ).key;
        loginStarted(id, "claudeAgent", login);
        started.push({ id, login, minute });
        waiting = waiting.filter((thread) => thread.id !== id);
      }
    }
    return started;
  };
  const sessions = (count: number) =>
    Array.from({ length: count }, (_, index) =>
      stopped(`${index}`.padStart(3, "0"), RESET - 24 * 60 * MIN + index * MIN),
    );
  /** The most starts of `login` in any five minutes. */
  const most = (started: ReturnType<typeof resumeAll>, login: string) =>
    Math.max(
      ...started.map(
        ({ minute }) =>
          started.filter(
            (other) => other.login === login && other.minute > minute - 5 && other.minute <= minute,
          ).length,
      ),
    );

  it.each([
    { logins: ["one"], low: null, last: 305, each: { one: 3 } },
    { logins: ["a", "b", "c", "d"], low: null, last: 75, each: { a: 3, b: 3, c: 3, d: 3 } },
    { logins: ["a", "b", "c", "d"], low: "b", last: 90, each: { a: 3, b: 1, c: 3, d: 3 } },
  ])("184 sessions over $logins, $low nearly used up", ({ logins, low, last, each }) => {
    useClaudeLogins(logins);
    const threads = sessions(184);
    const started = resumeAll(threads.toReversed(), (minute, now) => {
      if (low !== null && minute % 5 === 0) weekly(low, 92, now);
    });
    expect(started.map(({ id }) => id)).toEqual(threads.map(({ id }) => id));
    expect(started.at(-1)?.minute).toBe(last);
    expect(Object.fromEntries(logins.map((login) => [login, most(started, login)]))).toEqual(each);
  });

  it("goes by the logins that are left as they run out, and by the next reset after the last", () => {
    useClaudeLogins(["a", "b"]);
    const back = 200;
    const started = resumeAll(sessions(30), (minute, now) => {
      if (minute === 7) markClaudeAccountExhausted("a", RESET + back * MIN, now);
      if (minute === 12) markClaudeAccountExhausted("b", RESET + (back + 2) * MIN, now);
    });
    const perMinute = Map.groupBy(started, ({ minute, login }) => `${minute} ${login}`);
    expect([...perMinute].map(([at, { length }]) => `${at}: ${length}`)).toEqual([
      "0 a: 3",
      "0 b: 3",
      "5 a: 3",
      "5 b: 3",
      "10 b: 3",
      `${back} a: 3`,
      `${back + 2} b: 3`,
      `${back + 5} a: 3`,
      `${back + 7} b: 3`,
      `${back + 10} a: 3`,
    ]);
  });

  it("slows a login down only while its weekly reading holds, and Fable by its own week too", () => {
    useClaudeLogins(["a"]);
    const fable = { threadId: "f", instanceId: "claudeAgent", model: "claude-fable-5-2" };
    const room = (at: number, request = asked("x")) => startsPerGap([request], at);
    weekly("unknown", 99, RESET);
    weekly("a", 89.9, RESET);
    expect(room(RESET)).toBe(3);
    weekly("a", 90, RESET);
    expect([room(RESET), room(RESET + 15 * MIN - 1), room(RESET + 15 * MIN)]).toEqual([1, 1, 3]);
    takeStart(asked("1"), RESET);
    // The second slot comes back with the week's reset, before the first start is a gap old.
    weekly("a", 95, RESET, DateTime.formatIso(DateTime.makeUnsafe(RESET + 2 * MIN)));
    expect(takeStart(asked("2"), RESET)).toEqual({ retryAt: RESET + 2 * MIN, blocked: false });
    expect(takeStart(asked("2"), RESET + 2 * MIN)).toEqual({ login: "a" });

    resetResumePace();
    setWeeklyUse(
      "claudeAgent",
      [{ key: "a", window: "fable", usedPercent: 97, resetsAt: null }],
      RESET,
    );
    expect([room(RESET), room(RESET, fable)]).toEqual([3, 1]);
    expect(startsPerGap([asked("x"), fable], RESET)).toBe(3);
    expect(takeStart(fable, RESET)).toEqual({ login: "a" });
    expect(takeStart({ ...fable, threadId: "g" }, RESET).login).toBeUndefined();
    expect(takeStart(asked("1"), RESET)).toEqual({ login: "a" });
  });

  it("starts Codex threads on their own login while it has a slot, and keeps the providers apart", () => {
    useClaudeLogins(["a"]);
    useCodexLogins(["x", "y"]);
    const codex = ["1", "2", "3", "4", "5"].map((name, index) => ({
      ...stopped(`codex-${name}`, RESET - 20 * MIN + index),
      modelSelection: { instanceId: CODEX, model: "gpt-6.3-astra" },
      providerSessionId: codexAccountSessionId("y"),
    }));
    // Two of five older Claude threads have to wait, and hold up no Codex thread.
    const claude = ["1", "2", "3", "4", "5"].map((name, index) =>
      stopped(`claude-${name}`, RESET - 60 * MIN + index),
    );
    const ids = resumed(limitRecoveryCommands([...codex, ...claude], true, RESET));
    expect(ids).toEqual([...claude.slice(0, 3).map(({ id }) => id), ...codex.map(({ id }) => id)]);
    const openedOn = codex.map(({ id, providerSessionId }) =>
      codexAccountFromSessionId(
        resolveCodexReusableSessionId(
          providerSessionId,
          RESET,
          process.env,
          null,
          bookedLogin(id, CODEX, RESET),
        ),
      ),
    );
    expect(openedOn).toEqual(["y", "y", "y", "x", "x"]);
  });

  it("leaves an open process on its login, and counts a start on the login it really got", () => {
    useClaudeLogins(["a", "b"]);
    const untrack = trackClaudeProcess("open", () => "b");
    try {
      for (const id of ["1", "2", "3", "4"]) takeStart(asked(id), RESET);
      expect(takeStart(asked("open"), RESET)).toEqual({ login: "b" });
      // Booked on `a`, then `a` ran out before the process opened.
      markClaudeAccountExhausted("a", RESET + 60 * MIN, RESET);
      const login = pickClaudeAccount(
        RESET,
        process.env,
        null,
        bookedLogin("1", "claudeAgent", RESET),
      ).key;
      expect(login).toBe("b");
      loginStarted("1", "claudeAgent", login);
      expect(bookedLogin("1", "claudeAgent", RESET)).toBeNull();
      expect(takeStart(asked("next"), RESET)).toEqual({ retryAt: RESET + 5 * MIN, blocked: false });
      cancelStart("4");
      expect(takeStart(asked("next"), RESET)).toEqual({ login: "b" });
      // With work still running on `b`, its thread waits for `b` although `a` is free again.
      resetResumePace();
      resetClaudeAccountState();
      markClaudeAccountExhausted("a", RESET + 1, RESET);
      for (const id of ["1", "2", "3"]) takeStart(asked(id), RESET);
      expect(takeStart(asked("open"), RESET + 1)).toEqual({
        retryAt: RESET + 5 * MIN,
        blocked: false,
      });
      expect(takeStart(asked("other"), RESET + 1)).toEqual({ login: "a" });
    } finally {
      untrack();
    }
  });

  it("books a thread once when the sweep, resume-limited and the dashboard overlap", () => {
    useClaudeLogins(["a"]);
    const due = stopped("due", RESET - 60 * MIN);
    const dashboard = { by: "dashboard" } as const;
    expect(takeStart(asked(due.id), RESET, dashboard)).toEqual({ login: "a" });
    expect(takeStart(asked(due.id), RESET + MIN, dashboard)).toEqual({ login: "a" });
    const held = limitRecoveryCommands([due], true, RESET + MIN);
    expect(resumed(held)).toEqual([]);
    expect(held.retryAt).toBe(RESET + 2 * MIN);
    // One slot for both grants; the dashboard never sent its message, so the sweep does.
    expect(startsPerGap([asked("x")], RESET)).toBe(3);
    expect(takeStart(asked("2"), RESET + MIN)).toEqual({ login: "a" });
    expect(resumed(limitRecoveryCommands([due], true, RESET + 2 * MIN))).toEqual([due.id]);
    expect(takeStart(asked(due.id), RESET + 2 * MIN)).toEqual({ login: "a" });
    expect(takeStart(asked(due.id), RESET + 2 * MIN, dashboard)).toEqual({
      retryAt: RESET + 4 * MIN,
      blocked: false,
    });
  });
});

// t4 fork (AI-868)
describe("t4 limit resume order", () => {
  const HOUR = 60 * MIN;
  const ago = (hours: number) => DateTime.makeUnsafe(RESET - hours * HOUR);

  /** Hours before the reset at which each thread stopped, and the user last wrote to it. */
  const sessions: ReadonlyArray<{
    readonly name: string;
    readonly stop: number;
    readonly word?: number;
    readonly parent?: string;
    readonly relation?: "fork" | "subagent";
  }> = [
    { name: "release-manager", stop: 1 },
    { name: "release-manager-helper", stop: 2, parent: "release-manager" },
    { name: "word-after-stop", stop: 3, word: 0.25 },
    { name: "new-word", stop: 1, word: 1.5 },
    { name: "new-word-helper", stop: 1.25, parent: "new-word" },
    { name: "helper-of-helper", stop: 0.5, parent: "new-word-helper" },
    { name: "old-word", stop: 4, word: 20 },
    { name: "word-a-day-before-stop", stop: 5, word: 29.5 },
    { name: "no-word", stop: 6 },
    { name: "fork-of-new-word", stop: 7, parent: "new-word", relation: "fork" },
    { name: "helper-of-settled", stop: 4.5, parent: "settled" },
  ];
  const shells = sessions.map(({ name, stop, word, parent, relation = "subagent" }) => {
    const id = ThreadId.make(`thread:${name}`);
    return {
      ...liveThreadShell(id),
      latestRunCompletedAt: ago(stop),
      latestUserAuthoredMessageAt: word === undefined ? null : ago(word),
      ...(parent === undefined
        ? {}
        : {
            lineage: {
              parentThreadId: ThreadId.make(`thread:${parent}`),
              relationshipToParent: relation,
              rootThreadId: ThreadId.make(`thread:${parent}`),
            },
          }),
    };
  });
  const world: T4World = {
    threads: shells,
    byId: new Map(shells.map((shell) => [shell.id, shell])),
    releaseManagers: new Set(["thread:release-manager"]),
    open: [],
    live: [],
  };
  const placeOf = limitResumePlaces(world, ({ releaseManagers }, { id }) =>
    releaseManagers.has(id),
  );
  const order = (a: WaitingThread, b: WaitingThread) => comparePlaces(placeOf(a), placeOf(b));
  const notInWorld = stopped("not-in-world", RESET - 3.5 * HOUR);
  const expected = [
    // A release manager and its helpers, oldest stop first.
    "thread:release-manager-helper",
    "thread:release-manager",
    // The user's newest word first. A helper shares its session's place: oldest stop first there.
    "thread:word-after-stop",
    "thread:new-word-helper",
    "thread:new-word",
    "thread:helper-of-helper",
    "thread:old-word",
    // Oldest stop first. The world leaves settled threads out, so their helpers come here too.
    "thread:fork-of-new-word",
    "thread:no-word",
    "thread:word-a-day-before-stop",
    "thread:helper-of-settled",
    "thread:not-in-world",
  ];

  it("puts release managers first, then the user's newest word, then the oldest stop", () => {
    const threads = [notInWorld, ...shells];
    expect(threads.toSorted(order).map(({ id }) => id)).toEqual(expected);
    expect(
      threads
        .toReversed()
        .toSorted(order)
        .map(({ id }) => id),
    ).toEqual(expected);
  });

  it("starts each thread once over the following slots, in that order", () => {
    let waiting = [
      notInWorld,
      ...sessions.map(({ name, stop }) => stopped(name, RESET - stop * HOUR)),
    ];
    const batches = [0, 1, 2, 3, 4].map((slot) => {
      const sweep = (at: number) =>
        resumed(limitRecoveryCommands(waiting, true, at, false, new Map(), placeOf));
      const started = sweep(RESET + slot * 5 * MIN);
      waiting = waiting.filter(({ id }) => !started.includes(id));
      expect(sweep(RESET + slot * 5 * MIN + 5_000)).toEqual([]);
      return started;
    });
    expect(batches).toEqual([
      expected.slice(0, 3),
      expected.slice(3, 6),
      expected.slice(6, 9),
      expected.slice(9),
      [],
    ]);
  });
});
