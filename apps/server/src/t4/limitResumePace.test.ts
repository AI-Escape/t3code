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
import { markClaudeAccountExhausted, resetClaudeAccountState } from "./claudeAccounts.ts";
import { markCodexAccountExhausted, resetCodexAccountState } from "./codexAccounts.ts";
import { limitResumeOrder } from "./limitResumeOrder.ts";
import { nextResumeSlotAt, resetResumePace, takeResumeSlot } from "./limitResumePace.ts";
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
      expect(nextResumeSlotAt(retry)).toBe(retry);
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
    for (const _ of [1, 2, 3]) takeResumeSlot(RESET);
    const handOff = stopped("hand-off", RESET - 30_000, RESET + 30_000);
    expect(resumed(limitRecoveryCommands([handOff], true, RESET + 30_000))).toEqual([
      "thread:hand-off",
    ]);
  });

  it("frees a slot when the oldest of the last batch is a gap old", () => {
    const pace = { batch: 3, gapMs: 5 * MIN };
    expect(nextResumeSlotAt(0, pace)).toBe(0);
    for (const at of [0, MIN, 2 * MIN]) expect(takeResumeSlot(at, pace)).toBe(true);
    expect(takeResumeSlot(3 * MIN, pace)).toBe(false);
    expect(nextResumeSlotAt(3 * MIN, pace)).toBe(5 * MIN);
    expect(takeResumeSlot(5 * MIN, pace)).toBe(true);
    expect(nextResumeSlotAt(5 * MIN, pace)).toBe(6 * MIN);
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
  const order = limitResumeOrder(world, ({ releaseManagers }, { id }) => releaseManagers.has(id));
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
        resumed(limitRecoveryCommands(waiting, true, at, false, new Map(), order));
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
