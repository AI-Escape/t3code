// oxlint-disable effecttsgo/node-builtin-import -- tests write temporary account state files.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import { ProviderInstanceId } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";

import { resetClaudeAccountState } from "./claudeAccounts.ts";
import { resetCodexAccountState } from "./codexAccounts.ts";
import { isThreadProviderBlocked, limitStillOn } from "./limitCapacity.ts";

const threadOf = (provider: string, model: string, usageLimitResetAt: string | null = null) => ({
  providerInstanceId: ProviderInstanceId.make(provider),
  modelSelection: {
    instanceId: ProviderInstanceId.make(provider),
    model,
  },
  usageLimitResetAt,
});

describe("limitCapacity (AI-556)", () => {
  it("limitStillOn checks whether usageLimitResetAt is strictly in the future", () => {
    const now = Date.parse("2026-12-19T12:00:00.000Z");
    expect(limitStillOn({ usageLimitResetAt: "2026-12-19T21:46:00.000Z" }, now)).toBe(true);
    expect(limitStillOn({ usageLimitResetAt: "2026-12-19T12:00:00.000Z" }, now)).toBe(false);
    expect(limitStillOn({ usageLimitResetAt: "2026-12-19T11:59:59.000Z" }, now)).toBe(false);
    expect(limitStillOn({ usageLimitResetAt: null }, now)).toBe(false);
  });

  it("blocks multi-account Codex and Claude independently of other candidates, and falls back to limitStillOn without account files", () => {
    const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-limit-cap-"));
    try {
      const now = Date.parse("2026-12-19T12:00:00.000Z");
      const futureIso = "2026-12-19T21:46:00.000Z";
      const futureMs = Date.parse(futureIso);
      const pastIso = "2026-12-19T11:00:00.000Z";

      // Single-account fallback (no T4_CODEX_ACCOUNTS_FILE / T4_CLAUDE_ACCOUNTS)
      const emptyEnv: NodeJS.ProcessEnv = { HOME: dir };
      expect(
        isThreadProviderBlocked(threadOf("codex", "gpt-6.2-sol", futureIso), now, emptyEnv),
      ).toBe(true);
      expect(
        isThreadProviderBlocked(threadOf("codex", "gpt-6.2-sol", pastIso), now, emptyEnv),
      ).toBe(false);
      expect(
        isThreadProviderBlocked(
          threadOf("claudeAgent", "claude-opus-5-5", futureIso),
          now,
          emptyEnv,
        ),
      ).toBe(true);
      expect(
        isThreadProviderBlocked(threadOf("antigravity", "gemini-4-neon", futureIso), now, emptyEnv),
      ).toBe(true);
      expect(
        isThreadProviderBlocked(threadOf("antigravity", "gemini-4-neon", pastIso), now, emptyEnv),
      ).toBe(false);

      // Configured multi-account Codex + Claude
      const claudeTok = NodePath.join(dir, "c1.token");
      NodeFS.writeFileSync(claudeTok, "tok-claude");
      const claudeState = NodePath.join(dir, "claude-state.json");
      NodeFS.writeFileSync(
        claudeState,
        JSON.stringify({ exhaustedUntil: {}, fableExhaustedUntil: { c1: futureMs } }),
      );

      const codexHome = NodePath.join(dir, "codex-1");
      NodeFS.mkdirSync(codexHome, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(codexHome, "auth.json"),
        JSON.stringify({ tokens: { access_token: "tok-codex" } }),
      );
      const codexList = NodePath.join(dir, "codex-accounts.json");
      NodeFS.writeFileSync(
        codexList,
        JSON.stringify({ accounts: [{ key: "fleet-1", home: codexHome }] }),
      );
      const codexState = NodePath.join(dir, "codex-state.json");
      NodeFS.writeFileSync(codexState, JSON.stringify({ exhaustedUntil: { "fleet-1": futureMs } }));

      const env: NodeJS.ProcessEnv = {
        HOME: dir,
        CLAUDE_CONFIG_DIR: dir,
        T4_CLAUDE_ACCOUNTS: claudeTok,
        T4_CLAUDE_ACCOUNTS_STATE: claudeState,
        T4_CODEX_ACCOUNTS_FILE: codexList,
        T4_CODEX_ACCOUNTS_STATE: codexState,
      };
      resetClaudeAccountState();
      resetCodexAccountState();

      // Codex exhausted, Claude regular free, Claude Fable exhausted:
      expect(isThreadProviderBlocked(threadOf("codex", "gpt-6.2-sol", futureIso), now, env)).toBe(
        true,
      );
      expect(
        isThreadProviderBlocked(threadOf("claudeAgent", "claude-opus-5-5", futureIso), now, env),
      ).toBe(false);
      expect(
        isThreadProviderBlocked(threadOf("claudeAgent", "claude-fable-5-2", futureIso), now, env),
      ).toBe(true);

      // Once Codex mark expires (or another account is added), Codex unblocks immediately:
      expect(
        isThreadProviderBlocked(threadOf("codex", "gpt-6.2-sol", futureIso), futureMs, env),
      ).toBe(false);
    } finally {
      resetClaudeAccountState();
      resetCodexAccountState();
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });
});
