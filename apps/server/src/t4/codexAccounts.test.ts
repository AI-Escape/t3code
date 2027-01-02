// oxlint-disable effecttsgo/node-builtin-import -- tests create temporary shadow homes and auth files.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { ProviderSessionId } from "@t3tools/contracts";
import { afterEach, describe, expect, it } from "vite-plus/test";

import { accountStateWritten } from "./accountStateFile.ts";
import {
  anotherCodexAccountFree,
  codexAccountByKey,
  codexAccountEnvironment,
  codexAccountFromSessionId,
  codexAccountSessionId,
  codexRolloutMatchesAccount,
  codexShadowLaunchArgs,
  codexSideProcessLaunch,
  endCodexAccountMark,
  ensureCodexShadowHome,
  everyCodexAccountUsedUp,
  hasCodexAccounts,
  isCodexAccountExhausted,
  markCodexAccountExhausted,
  pickCodexAccount,
  readCodexAuthInfo,
  readCodexRolloutOwner,
  resetCodexAccountState,
  resolveCodexReusableSessionId,
} from "./codexAccounts.ts";

const makeJwt = (payload: Record<string, unknown>): string => {
  const header = Buffer.from(JSON.stringify({ alg: "RS256", typ: "JWT" })).toString("base64url");
  const body = Buffer.from(JSON.stringify(payload)).toString("base64url");
  return `${header}.${body}.sig`;
};

const writeAuth = (
  dir: string,
  opts: { accountId: string; userId: string; email?: string; plan?: string },
) => {
  NodeFS.mkdirSync(dir, { recursive: true });
  const idToken = makeJwt({
    email: opts.email ?? `${opts.userId}@example.com`,
    "https://api.openai.com/auth": {
      chatgpt_account_id: opts.accountId,
      chatgpt_user_id: opts.userId,
      chatgpt_plan_type: opts.plan ?? "pro",
    },
  });
  NodeFS.writeFileSync(
    NodePath.join(dir, "auth.json"),
    JSON.stringify({
      auth_mode: "chatgpt",
      tokens: {
        access_token: `access-${opts.userId}`,
        refresh_token: `refresh-${opts.userId}`,
        id_token: idToken,
        account_id: opts.accountId,
      },
    }),
  );
};

const setup = () => {
  const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-codex-accts-"));
  const shared = NodePath.join(root, ".codex");
  const cfgDir = NodePath.join(root, "cfg");
  const home1 = NodePath.join(root, "homes", "acct-1");
  const home2 = NodePath.join(root, "homes", "acct-2");
  NodeFS.mkdirSync(shared, { recursive: true });
  NodeFS.mkdirSync(cfgDir, { recursive: true });
  NodeFS.writeFileSync(NodePath.join(shared, "config.toml"), 'model = "gpt-5.4"\n');
  NodeFS.writeFileSync(
    NodePath.join(shared, "models_cache.json"),
    JSON.stringify({ models: [{ slug: "gpt-5.4" }] }),
  );
  NodeFS.writeFileSync(NodePath.join(shared, "auth.json"), "{}");
  NodeFS.writeFileSync(NodePath.join(shared, "auth.json.lock"), "");
  NodeFS.mkdirSync(NodePath.join(shared, "t4-accounts"), { recursive: true });
  writeAuth(home1, { accountId: "acct-aaa", userId: "user-1", plan: "pro" });
  writeAuth(home2, { accountId: "acct-bbb", userId: "user-2", plan: "plus" });
  const listFile = NodePath.join(cfgDir, "accounts.json");
  NodeFS.writeFileSync(
    listFile,
    JSON.stringify({
      accounts: [
        { key: "acct-1", home: home1, label: "Account 1" },
        { key: "acct-2", home: home2, label: "Account 2" },
      ],
    }),
  );
  const env = {
    HOME: root,
    T4_CODEX_SHARED_HOME: shared,
    T4_CODEX_ACCOUNTS_FILE: listFile,
  } as NodeJS.ProcessEnv;
  return { root, shared, cfgDir, listFile, home1, home2, env };
};

afterEach(() => resetCodexAccountState());

describe("t4 codexAccounts", () => {
  it("stays inactive when no accounts file is configured or present", () => {
    expect(hasCodexAccounts({})).toBe(false);
    expect(hasCodexAccounts({ T4_CODEX_ACCOUNTS_FILE: "/nonexistent/accounts.json" })).toBe(false);
    expect(pickCodexAccount(1_000, {})).toEqual({ key: "main" });
    expect(markCodexAccountExhausted("main", null, 1_000, {})).toBeUndefined();
    expect(everyCodexAccountUsedUp(1_000, {})).toBe(false);
    expect(
      resolveCodexReusableSessionId(ProviderSessionId.make("provider-session:codex"), 1_000, {}),
    ).toBe("provider-session:codex");
  });

  it("picks accounts in order, marks exhaustion in state.json, and fails over cleanly", async () => {
    const { env, cfgDir, home1, home2 } = setup();
    expect(hasCodexAccounts(env)).toBe(true);
    expect(pickCodexAccount(1_000, env)).toEqual({
      key: "acct-1",
      home: home1,
      label: "Account 1",
    });
    expect(codexAccountEnvironment({ FOO: "1" }, pickCodexAccount(1_000, env))).toEqual({
      FOO: "1",
      CODEX_HOME: home1,
    });

    // Exhaust acct-1 -> acct-2 is free so thread goes on now.
    expect(markCodexAccountExhausted("acct-1", 50_000, 1_000, env)).toBe(1_000);
    expect(isCodexAccountExhausted("acct-1", 1_000, env)).toBe(true);
    expect(anotherCodexAccountFree("acct-1", 1_000, env)).toBe(true);
    expect(everyCodexAccountUsedUp(1_000, env)).toBe(false);
    expect(pickCodexAccount(1_000, env).key).toBe("acct-2");

    // Exhaust acct-2 too -> earliest reset (50_000), and pickCodexAccount picks soonest-freeing.
    expect(markCodexAccountExhausted("acct-2", 90_000, 2_000, env)).toBe(50_000);
    expect(anotherCodexAccountFree("acct-2", 2_000, env)).toBe(false);
    expect(everyCodexAccountUsedUp(2_000, env)).toBe(true);
    expect(pickCodexAccount(2_000, env)).toEqual({
      key: "acct-1",
      home: home1,
      label: "Account 1",
    });

    // Persisted with 0o600 and survives cache reset.
    await accountStateWritten(NodePath.join(cfgDir, "state.json"));
    expect(NodeFS.statSync(NodePath.join(cfgDir, "state.json")).mode & 0o777).toBe(0o600);
    resetCodexAccountState();
    expect(everyCodexAccountUsedUp(49_999, env)).toBe(true);
    expect(everyCodexAccountUsedUp(50_000, env)).toBe(false);
    expect(pickCodexAccount(50_000, env).home).toBe(home1);

    // Unknown reset defaults to +1h.
    markCodexAccountExhausted("acct-2", null, 60_000, env);
    expect(isCodexAccountExhausted("acct-2", 60_000 + 3_600_000 - 1, env)).toBe(true);
    expect(isCodexAccountExhausted("acct-2", 60_000 + 3_600_000, env)).toBe(false);
    expect(home2).toBeTruthy();
  });

  it("ends a used-up mark only when that account's usage shows room (AI-932)", () => {
    const { env } = setup();
    const window = (usedPercent: number, modelIds?: ReadonlyArray<string>) => ({
      id: `w-${usedPercent}`,
      kind: "weekly" as const,
      label: "Weekly",
      usedPercent,
      ...(modelIds && { modelIds }),
    });
    markCodexAccountExhausted("acct-1", 50_000, 1_000, env);
    markCodexAccountExhausted("acct-2", 60_000, 1_000, env);
    const marked = () => {
      const side = codexSideProcessLaunch({ homePath: "", launchArgs: "" }, {}, 1_000, env);
      expect(side.account?.key).toBe("acct-1");
      return side.account!;
    };
    for (const usage of [
      { windows: [] },
      { windows: [window(20), window(100)] },
      { windows: [window(20, ["gpt-6.3-astra"])] },
      { windows: [window(20)], unavailable: { reason: "probeFailed" as const } },
    ]) {
      endCodexAccountMark(marked(), usage, env);
      expect(everyCodexAccountUsedUp(1_000, env)).toBe(true);
    }
    const room = { windows: [window(20), window(0)] };
    // The account ran out again while its usage was being read.
    const before = marked();
    markCodexAccountExhausted("acct-1", 55_000, 1_000, env);
    endCodexAccountMark(before, room, env);
    expect(everyCodexAccountUsedUp(1_000, env)).toBe(true);
    endCodexAccountMark(marked(), room, env);
    expect(isCodexAccountExhausted("acct-1", 1_000, env)).toBe(false);
    expect(isCodexAccountExhausted("acct-2", 1_000, env)).toBe(true);
    expect(marked().markedUntil).toBeUndefined();
  });

  it("sees state clears and list reorders made externally by the dashboard", async () => {
    const { env, cfgDir, listFile, home1, home2 } = setup();
    markCodexAccountExhausted("acct-1", 50_000, 1_000, env);
    markCodexAccountExhausted("acct-2", 90_000, 1_000, env);
    expect(everyCodexAccountUsedUp(2_000, env)).toBe(true);

    // Dashboard clears state.json for acct-2.
    const stateFile = NodePath.join(cfgDir, "state.json");
    await accountStateWritten(stateFile);
    NodeFS.writeFileSync(stateFile, JSON.stringify({ exhaustedUntil: { "acct-1": 50_000 } }));
    const later = NodeFS.statSync(stateFile).mtimeMs / 1000 + 5;
    NodeFS.utimesSync(stateFile, later, later);
    expect(isCodexAccountExhausted("acct-2", 2_000, env)).toBe(false);
    expect(pickCodexAccount(2_000, env).key).toBe("acct-2");

    // Dashboard deletes state.json completely -> cache drops stale marks.
    NodeFS.rmSync(stateFile);
    expect(isCodexAccountExhausted("acct-1", 2_000, env)).toBe(false);

    // Dashboard reorders list and drops acct-1 -> acct-1 counts as exhausted.
    NodeFS.writeFileSync(listFile, JSON.stringify({ accounts: [{ key: "acct-2", home: home2 }] }));
    const listLater = NodeFS.statSync(listFile).mtimeMs / 1000 + 5;
    NodeFS.utimesSync(listFile, listLater, listLater);
    expect(isCodexAccountExhausted("acct-1", 2_000, env)).toBe(true);
    expect(codexAccountByKey("acct-1", env)).toBeNull();
    expect(codexAccountByKey("acct-2", env)?.home).toBe(home2);
    expect(home1).toBeTruthy();
  });

  it("goes by the newest marks while they are written, and keeps both of two in a row (AI-827)", async () => {
    const { env, cfgDir } = setup();
    const file = NodePath.join(cfgDir, "state.json");
    NodeFS.writeFileSync(file, JSON.stringify({ exhaustedUntil: {} }));
    markCodexAccountExhausted("acct-1", 50_000, 1_000, env);
    markCodexAccountExhausted("acct-2", 60_000, 1_000, env);
    // Our write has not landed yet, and another process touches the older file.
    NodeFS.utimesSync(file, 5, 5);
    expect(everyCodexAccountUsedUp(2_000, env)).toBe(true);
    await accountStateWritten(file);
    expect(everyCodexAccountUsedUp(2_000, env)).toBe(true);
    expect(JSON.parse(NodeFS.readFileSync(file, "utf8"))).toEqual({
      exhaustedUntil: { "acct-1": 50_000, "acct-2": 60_000 },
    });
    resetCodexAccountState();
    expect(everyCodexAccountUsedUp(2_000, env)).toBe(true);
  });

  it("keeps threads sticky on their current account until exhausted or removed, and migrates legacy sessions", () => {
    const { env } = setup();
    const s1 = codexAccountSessionId("acct-1");
    const s2 = codexAccountSessionId("acct-2");
    expect(codexAccountFromSessionId(s1)).toBe("acct-1");
    expect(codexAccountFromSessionId("provider-session:codex")).toBeNull();

    // Legacy session upgrades to the first free account.
    expect(
      resolveCodexReusableSessionId(ProviderSessionId.make("provider-session:codex"), 1_000, env),
    ).toBe(s1);

    // A thread on acct-2 stays on acct-2 while acct-2 is healthy (avoids unnecessary handoff).
    expect(resolveCodexReusableSessionId(s2, 1_000, env)).toBe(s2);

    // Once acct-2 hits its limit, the thread moves to acct-1.
    markCodexAccountExhausted("acct-2", 50_000, 1_000, env);
    expect(resolveCodexReusableSessionId(s2, 1_000, env)).toBe(s1);
  });

  it("materializes shadow CODEX_HOME with shared symlinks and private auth/locks/caches", () => {
    const { env, shared, home1 } = setup();
    ensureCodexShadowHome(home1, env);

    // Shared entries are symlinked to ~/.codex.
    expect(NodeFS.lstatSync(NodePath.join(home1, "sessions")).isSymbolicLink()).toBe(true);
    expect(NodeFS.readlinkSync(NodePath.join(home1, "sessions"))).toBe(
      NodePath.join(shared, "sessions"),
    );
    expect(NodeFS.lstatSync(NodePath.join(home1, "config.toml")).isSymbolicLink()).toBe(true);

    // Private entries are never symlinked from ~/.codex.
    expect(NodeFS.lstatSync(NodePath.join(home1, "auth.json")).isSymbolicLink()).toBe(false);
    expect(NodeFS.existsSync(NodePath.join(home1, "auth.json.lock"))).toBe(false);
    expect(NodeFS.existsSync(NodePath.join(home1, "t4-accounts"))).toBe(false);

    // models_cache.json is copied (private real file, not symlink) for turn-1 cleaned instructions.
    expect(NodeFS.lstatSync(NodePath.join(home1, "models_cache.json")).isSymbolicLink()).toBe(
      false,
    );
    expect(NodeFS.readFileSync(NodePath.join(home1, "models_cache.json"), "utf8")).toContain(
      "gpt-5.4",
    );

    // Side-process launch wires homePath, CODEX_HOME, and bundled marketplace override.
    const side = codexSideProcessLaunch({ homePath: "", launchArgs: "" }, { A: "1" }, 1_000, env);
    expect(side.homePath).toBe(home1);
    expect(side.environment.CODEX_HOME).toBe(home1);
    expect(side.launchArgs).toContain("marketplaces.openai-bundled.source=");
    expect(codexShadowLaunchArgs(home1, side.launchArgs)).toBe(side.launchArgs);
  });

  it("detects cross-account and cross-seat rollout mismatches from session_meta line 1", () => {
    const { root, home1, home2, env } = setup();
    const home1SeatB = NodePath.join(root, "homes", "acct-1-seat-b");
    writeAuth(home1SeatB, { accountId: "acct-aaa", userId: "user-99", plan: "team" });

    expect(readCodexAuthInfo(home1)).toEqual({
      accountId: "acct-aaa",
      userId: "user-1",
      email: "user-1@example.com",
      plan: "pro",
      hasCredentials: true,
    });

    const rollout = NodePath.join(root, "rollout.jsonl");
    NodeFS.writeFileSync(
      rollout,
      `${JSON.stringify({
        type: "session_meta",
        payload: { id: "thread-1", creator_account_id: "acct-aaa", creator_user_id: "user-1" },
      })}\n{"type":"event_msg","payload":{}}\n`,
    );

    expect(readCodexRolloutOwner(rollout)).toEqual({ accountId: "acct-aaa", userId: "user-1" });
    expect(codexRolloutMatchesAccount(rollout, { key: "acct-1", home: home1 }, env)).toBe(true);
    // Different account_id -> mismatch.
    expect(codexRolloutMatchesAccount(rollout, { key: "acct-2", home: home2 }, env)).toBe(false);
    // Same workspace account_id, different Team seat user_id -> mismatch.
    expect(codexRolloutMatchesAccount(rollout, { key: "seat-b", home: home1SeatB }, env)).toBe(
      false,
    );
    // Missing rollout file -> falls through safely (true).
    expect(
      codexRolloutMatchesAccount(
        NodePath.join(root, "missing.jsonl"),
        { key: "acct-2", home: home2 },
        env,
      ),
    ).toBe(true);
  });

  it("skips accounts whose auth.json is missing", () => {
    const { env, home1, home2 } = setup();
    NodeFS.rmSync(NodePath.join(home1, "auth.json"));
    expect(isCodexAccountExhausted("acct-1", 1_000, env)).toBe(true);
    expect(pickCodexAccount(1_000, env)).toEqual({
      key: "acct-2",
      home: home2,
      label: "Account 2",
    });
  });
});
