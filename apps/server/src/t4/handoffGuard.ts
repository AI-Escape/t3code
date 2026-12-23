// oxlint-disable effecttsgo/node-builtin-import -- short hook subprocess per release handoff, outside adapter layers.
// oxlint-disable effecttsgo/global-timers -- the hook's own kill timer, inside a plain Promise.
/**
 * t4 fork (AI-609): owner-to-release-manager `t3_handoff` calls run configured PreToolUse hook
 * script(s) from `T4_HANDOFF_GUARD` identically across Claude Code, Codex, and Antigravity.
 */
import * as NodeChildProcess from "node:child_process";

import * as Effect from "effect/Effect";

import { refusalOf } from "./codexAskGuard.ts";

const HANDOFF_GUARD_TIMEOUT_MS = 15_000;

export interface HandoffGuardInput {
  readonly threadId: string;
  readonly cwd?: string | null | undefined;
  readonly message: string;
  readonly toReleaseManager: boolean;
  readonly done: boolean;
  readonly ask: boolean;
}

export const handoffGuardCommands = (
  env: NodeJS.ProcessEnv = process.env,
): ReadonlyArray<string> => {
  const raw = env.T4_HANDOFF_GUARD?.trim();
  if (raw === undefined || raw.length === 0) return [];
  return raw
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
};

export const handoffGuardPayload = (input: HandoffGuardInput) => ({
  hook_event_name: "PreToolUse" as const,
  tool_name: "t3_handoff" as const,
  session_id: input.threadId,
  ...(input.cwd ? { cwd: input.cwd } : {}),
  tool_input: {
    message: input.message,
    toReleaseManager: input.toReleaseManager,
    done: input.done,
    ask: input.ask,
  },
});

const runHook = (command: string, input: HandoffGuardInput) =>
  new Promise<string>((resolve) => {
    const payload = JSON.stringify(handoffGuardPayload(input));
    let out = "";
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const done = (value: string) => {
      if (!settled) {
        settled = true;
        if (timer !== undefined) clearTimeout(timer);
        resolve(value);
      }
    };
    try {
      const child = NodeChildProcess.spawn(command, [], {
        env: { ...process.env, T3CODE_THREAD_ID: input.threadId },
        stdio: ["pipe", "pipe", "ignore"],
      });
      timer = setTimeout(() => {
        child.kill("SIGKILL");
        done("");
      }, HANDOFF_GUARD_TIMEOUT_MS);
      child.stdout.on("data", (chunk: Buffer) => {
        out += chunk.toString("utf8");
      });
      child.on("error", () => done(""));
      child.on("close", () => done(out));
      child.stdin.on("error", () => undefined);
      child.stdin.end(payload);
    } catch {
      done("");
    }
  });

/** The reason to turn this release handoff away, or undefined to proceed. Never fails. */
export const handoffGuard = Effect.fn("t4.handoffGuard")(function* (input: HandoffGuardInput) {
  const commands = handoffGuardCommands();
  if (commands.length === 0 || input.threadId.trim().length === 0) return undefined;
  for (const command of commands) {
    const stdout = yield* Effect.promise(() => runHook(command, input));
    const refused = refusalOf(stdout);
    if (typeof refused === "string" && refused.trim().length > 0) return refused;
  }
  return undefined;
});
