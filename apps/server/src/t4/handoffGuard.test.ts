// oxlint-disable effecttsgo/node-builtin-import -- the test runs real hook scripts in a temp folder.
// oxlint-disable effecttsgo/process-env-in-effect -- the guard reads its scripts from the env.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { handoffGuard, handoffGuardCommands, handoffGuardPayload } from "./handoffGuard.ts";
import { useLauncher } from "./launchProcess.testkit.ts";

const sampleInput = {
  threadId: "thread-42",
  cwd: "/t3/worktrees/ai-609",
  message: "PR #119 is green - merge when ready (AI-609)",
  toReleaseManager: true,
  done: false,
  ask: true,
};

describe("t4 handoff guard (AI-609)", () => {
  const { startedHere } = useLauncher();

  it("parses comma-separated commands from T4_HANDOFF_GUARD", () => {
    expect(handoffGuardCommands({})).toEqual([]);
    expect(handoffGuardCommands({ T4_HANDOFF_GUARD: "" })).toEqual([]);
    expect(handoffGuardCommands({ T4_HANDOFF_GUARD: "   " })).toEqual([]);
    expect(handoffGuardCommands({ T4_HANDOFF_GUARD: "/defaults/lib/t4-handoff-guard" })).toEqual([
      "/defaults/lib/t4-handoff-guard",
    ]);
    expect(
      handoffGuardCommands({
        T4_HANDOFF_GUARD: " /defaults/lib/first-hook , , /defaults/lib/second-hook ",
      }),
    ).toEqual(["/defaults/lib/first-hook", "/defaults/lib/second-hook"]);
  });

  it("builds the PreToolUse payload and omits cwd when unset", () => {
    expect(handoffGuardPayload(sampleInput)).toEqual({
      hook_event_name: "PreToolUse",
      tool_name: "t3_handoff",
      session_id: "thread-42",
      cwd: "/t3/worktrees/ai-609",
      tool_input: {
        message: "PR #119 is green - merge when ready (AI-609)",
        toReleaseManager: true,
        done: false,
        ask: true,
      },
    });
    expect(handoffGuardPayload({ ...sampleInput, cwd: null })).toEqual({
      hook_event_name: "PreToolUse",
      tool_name: "t3_handoff",
      session_id: "thread-42",
      tool_input: {
        message: "PR #119 is green - merge when ready (AI-609)",
        toReleaseManager: true,
        done: false,
        ask: true,
      },
    });
    expect(
      handoffGuardPayload({
        threadId: "thread-42",
        message: "PR #119 green",
        toReleaseManager: true,
        done: true,
        ask: true,
      }),
    ).toEqual({
      hook_event_name: "PreToolUse",
      tool_name: "t3_handoff",
      session_id: "thread-42",
      tool_input: {
        message: "PR #119 green",
        toReleaseManager: true,
        done: true,
        ask: true,
      },
    });
    const pullRequest = { repository: "acme/theme", number: 12, checkout: "/srv/Code/theme" };
    expect(handoffGuardPayload({ ...sampleInput, pullRequest }).tool_input).toMatchObject({
      pullRequest,
    });
  });

  it.effect(
    "runs single and comma-separated T4_HANDOFF_GUARD scripts, forwarding cwd and T3CODE_THREAD_ID and failing open on errors",
    () =>
      Effect.gen(function* () {
        const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-handoff-guard-"));
        const secondMarker = NodePath.join(dir, "second-ran");
        const firstScript = NodePath.join(dir, "first-hook");
        const secondScript = NodePath.join(dir, "second-hook");
        const badJsonScript = NodePath.join(dir, "bad-json-hook");
        const emptyReasonScript = NodePath.join(dir, "empty-reason-hook");

        NodeFS.writeFileSync(
          firstScript,
          `#!/usr/bin/env node
const data = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
if ((data.tool_input?.message ?? "").includes("BLOCK_FIRST")) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      hookEventName: "PreToolUse",
      permissionDecision: "deny",
      permissionDecisionReason: "first:" + process.env.T3CODE_THREAD_ID + ":" + (data.cwd ?? "") + ":" + String(data.tool_input?.toReleaseManager),
    },
  }));
} else {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: { permissionDecision: "allow" },
  }));
}
`,
        );
        NodeFS.writeFileSync(
          secondScript,
          `#!/usr/bin/env node
const fs = require("node:fs");
const data = JSON.parse(fs.readFileSync(0, "utf8"));
fs.writeFileSync(${JSON.stringify(secondMarker)}, "ran");
if ((data.tool_input?.message ?? "").includes("BLOCK_SECOND")) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: {
      permissionDecision: "deny",
      permissionDecisionReason: "second:" + data.session_id + ":" + String(data.tool_input?.done) + ":" + String(data.tool_input?.ask),
    },
  }));
}
`,
        );
        NodeFS.writeFileSync(badJsonScript, `#!/usr/bin/env bash\nprintf 'not json at all'\n`);
        NodeFS.writeFileSync(
          emptyReasonScript,
          `#!/usr/bin/env bash\nprintf '{"hookSpecificOutput":{"permissionDecision":"deny","permissionDecisionReason":"   "}}'\n`,
        );
        for (const file of [firstScript, secondScript, badJsonScript, emptyReasonScript]) {
          NodeFS.chmodSync(file, 0o755);
        }

        const previous = process.env.T4_HANDOFF_GUARD;
        try {
          // Unset env allows without running anything.
          delete process.env.T4_HANDOFF_GUARD;
          expect(yield* handoffGuard(sampleInput)).toBeUndefined();

          // Single hook: allow and deny with forwarded cwd + T3CODE_THREAD_ID.
          process.env.T4_HANDOFF_GUARD = firstScript;
          expect(yield* handoffGuard(sampleInput)).toBeUndefined();
          expect(yield* handoffGuard({ ...sampleInput, message: "PR #119 BLOCK_FIRST" })).toBe(
            "first:thread-42:/t3/worktrees/ai-609:true",
          );

          // Comma-separated hooks: first denial stops before running the second hook.
          process.env.T4_HANDOFF_GUARD = `${firstScript},${secondScript}`;
          expect(
            yield* handoffGuard({ ...sampleInput, message: "PR #119 BLOCK_FIRST BLOCK_SECOND" }),
          ).toBe("first:thread-42:/t3/worktrees/ai-609:true");
          expect(NodeFS.existsSync(secondMarker)).toBe(false);

          // Comma-separated hooks: first allows, second runs and denies.
          expect(
            yield* handoffGuard({
              ...sampleInput,
              message: "PR #119 BLOCK_SECOND",
              done: true,
              ask: true,
            }),
          ).toBe("second:thread-42:true:true");
          expect(NodeFS.existsSync(secondMarker)).toBe(true);

          // Comma-separated hooks: both allow.
          expect(yield* handoffGuard(sampleInput)).toBeUndefined();

          // Missing script, non-JSON output, and blank denial reason fail open.
          process.env.T4_HANDOFF_GUARD = NodePath.join(dir, "missing-hook");
          expect(yield* handoffGuard(sampleInput)).toBeUndefined();

          process.env.T4_HANDOFF_GUARD = `${badJsonScript},${emptyReasonScript}`;
          expect(yield* handoffGuard(sampleInput)).toBeUndefined();

          expect(startedHere(dir)).toEqual([]);

          // Missing script followed by a denying hook still runs the denying hook.
          process.env.T4_HANDOFF_GUARD = `${NodePath.join(dir, "missing-hook")},${firstScript}`;
          expect(yield* handoffGuard({ ...sampleInput, message: "PR #119 BLOCK_FIRST" })).toBe(
            "first:thread-42:/t3/worktrees/ai-609:true",
          );
        } finally {
          if (previous === undefined) delete process.env.T4_HANDOFF_GUARD;
          else process.env.T4_HANDOFF_GUARD = previous;
          NodeFS.rmSync(dir, { recursive: true, force: true });
        }
      }),
  );
});
