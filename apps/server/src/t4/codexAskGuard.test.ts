// @effect-diagnostics nodeBuiltinImport:off - the test runs a real hook script in a temp folder.
// @effect-diagnostics processEnvInEffect:off - the guard reads its script from the env.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { codexAskGuard, hookPayload, refusalOf, refusedAnswers } from "./codexAskGuard.ts";

const question = {
  id: "q1",
  header: "Question",
  question: "Can you ask Devon?",
  options: [{ label: "Yes" }],
};

describe("t4 Codex ask guard (AI-172)", () => {
  it("reads the hook's refusal and nothing else", () => {
    const deny = JSON.stringify({
      hookSpecificOutput: {
        hookEventName: "PreToolUse",
        permissionDecision: "deny",
        permissionDecisionReason: "relay",
      },
    });
    expect(refusalOf(deny)).toBe("relay");
    expect(refusalOf("")).toBeUndefined();
    expect(refusalOf("not json")).toBeUndefined();
    expect(
      refusalOf(JSON.stringify({ hookSpecificOutput: { permissionDecision: "allow" } })),
    ).toBeUndefined();
  });

  it("sends the payload Claude Code would", () => {
    expect(hookPayload("t1", [question])).toEqual({
      hook_event_name: "PreToolUse",
      tool_name: "AskUserQuestion",
      session_id: "t1",
      tool_input: {
        questions: [
          { question: "Can you ask Devon?", header: "Question", options: [{ label: "Yes" }] },
        ],
      },
    });
  });

  it("answers each refused question with the reason", () => {
    expect(refusedAnswers([question], "relay").q1?.answers[0]).toContain("relay");
  });

  it.effect("runs the script named by T4_CODEX_ASK_GUARD with the thread id", () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-ask-guard-"));
      const script = NodePath.join(dir, "hook");
      NodeFS.writeFileSync(
        script,
        `#!/usr/bin/env bash\nin=$(cat)\ncase "$in" in *Devon*) printf '{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"%s"}}' "$T3CODE_THREAD_ID";; esac\n`,
      );
      NodeFS.chmodSync(script, 0o755);
      const previous = process.env.T4_CODEX_ASK_GUARD;
      process.env.T4_CODEX_ASK_GUARD = script;
      try {
        expect(yield* codexAskGuard("thread-9", [question])).toBe("thread-9");
        expect(
          yield* codexAskGuard("thread-9", [{ ...question, question: "Ship it?" }]),
        ).toBeUndefined();
        expect(yield* codexAskGuard(null, [question])).toBeUndefined();
        process.env.T4_CODEX_ASK_GUARD = NodePath.join(dir, "missing");
        expect(yield* codexAskGuard("thread-9", [question])).toBeUndefined();
      } finally {
        if (previous === undefined) delete process.env.T4_CODEX_ASK_GUARD;
        else process.env.T4_CODEX_ASK_GUARD = previous;
      }
    }),
  );
});
