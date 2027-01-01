// oxlint-disable effecttsgo/node-builtin-import -- the test runs a real hook script in a temp folder.
// oxlint-disable effecttsgo/process-env-in-effect -- the guard reads its script from the env.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { codexAskGuard, hookPayload, refusalOf, refusedAnswers } from "./codexAskGuard.ts";
import { useLauncher } from "./launchProcess.testkit.ts";

const question = {
  id: "q1",
  header: "Question",
  question: "Can you ask Devon?",
  options: [{ label: "Yes" }],
};

describe("t4 Codex ask guard (AI-172)", () => {
  const { startedHere } = useLauncher();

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

  it("sends the payload Claude Code would, including cwd when supplied", () => {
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
    expect(hookPayload("t1", [question], { cwd: "/t3/worktrees/ai-200" })).toEqual({
      hook_event_name: "PreToolUse",
      tool_name: "AskUserQuestion",
      session_id: "t1",
      cwd: "/t3/worktrees/ai-200",
      tool_input: {
        questions: [
          { question: "Can you ask Devon?", header: "Question", options: [{ label: "Yes" }] },
        ],
      },
    });
    expect(
      hookPayload("t1", [
        {
          ...question,
          header: "Production",
          question: "Ship the meal detection fix and recover one missed draft?",
          options: [
            {
              label: "Approve",
              description: "Deploy the fix and reprocess the one missed dinner.",
              preview: "![mockup](/t3/worktrees/demo/mockup.png)",
            },
            { label: "Changes needed", description: "   ", preview: "   " },
          ],
        },
      ]),
    ).toEqual({
      hook_event_name: "PreToolUse",
      tool_name: "AskUserQuestion",
      session_id: "t1",
      tool_input: {
        questions: [
          {
            question: "Ship the meal detection fix and recover one missed draft?",
            header: "Production",
            options: [
              {
                label: "Approve",
                description: "Deploy the fix and reprocess the one missed dinner.",
                preview: "![mockup](/t3/worktrees/demo/mockup.png)",
              },
              { label: "Changes needed" },
            ],
          },
        ],
      },
    });
  });

  it("answers each refused question with the reason", () => {
    expect(refusedAnswers([question], "relay").q1?.answers[0]).toContain("relay");
  });

  it.effect("runs comma-separated scripts in T4_CODEX_ASK_GUARD with thread id and cwd", () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-ask-guard-"));
      const rulesScript = NodePath.join(dir, "rules-hook");
      const uiScript = NodePath.join(dir, "ui-hook");
      NodeFS.writeFileSync(
        rulesScript,
        `#!/usr/bin/env bash\nin=$(cat)\ncase "$in" in *Devon*) printf '{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"%s"}}' "$T3CODE_THREAD_ID";; esac\n`,
      );
      NodeFS.writeFileSync(
        uiScript,
        `#!/usr/bin/env node
const data = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
if ((data.tool_input?.questions ?? []).some((q) => q.header === "UI")) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: { permissionDecision: "deny", permissionDecisionReason: "ui-gate:" + (data.cwd ?? "") },
  }));
}
`,
      );
      NodeFS.chmodSync(rulesScript, 0o755);
      NodeFS.chmodSync(uiScript, 0o755);
      const previous = process.env.T4_CODEX_ASK_GUARD;
      process.env.T4_CODEX_ASK_GUARD = `${rulesScript},${uiScript}`;
      try {
        expect(yield* codexAskGuard("thread-9", [question])).toBe("thread-9");
        const uiRefused = yield* codexAskGuard(
          "thread-9",
          [{ ...question, header: "UI", question: "Ship screen?" }],
          { cwd: "/t3/worktrees/demo" },
        );
        expect(uiRefused).toContain("ui-gate:");
        expect(uiRefused).toContain("/t3/worktrees/demo");
        expect(
          yield* codexAskGuard("thread-9", [{ ...question, question: "Ship it?" }]),
        ).toBeUndefined();
        expect(yield* codexAskGuard(null, [question])).toBeUndefined();
        expect(startedHere(dir)).toEqual([]);
        process.env.T4_CODEX_ASK_GUARD = NodePath.join(dir, "missing");
        expect(yield* codexAskGuard("thread-9", [question])).toBeUndefined();
      } finally {
        if (previous === undefined) delete process.env.T4_CODEX_ASK_GUARD;
        else process.env.T4_CODEX_ASK_GUARD = previous;
      }
    }),
  );
});
