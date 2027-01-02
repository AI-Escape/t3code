// oxlint-disable effecttsgo/global-timers -- the hook's own kill timer, inside a plain Promise.
/**
 * t4 fork (AI-609): owner-to-release-manager `t3_handoff` calls run configured PreToolUse hook
 * script(s) from `T4_HANDOFF_GUARD` identically across Claude Code, Codex, and Antigravity.
 */

import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { refusalOf } from "./codexAskGuard.ts";
import * as LaunchProcess from "./launchProcess.ts";
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

const HANDOFF_GUARD_TIMEOUT_MS = 15_000;

export interface HandoffGuardInput {
  readonly threadId: string;
  readonly cwd?: string | null | undefined;
  readonly message: string;
  readonly toReleaseManager: boolean;
  readonly done: boolean;
  readonly ask: boolean;
  /** Only for a PR of another project's repository: `cwd` is not a checkout of it (AI-924). */
  readonly pullRequest?:
    | { readonly repository: string; readonly number: number; readonly checkout: string }
    | undefined;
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
    ...(input.pullRequest === undefined ? {} : { pullRequest: input.pullRequest }),
  },
});

const serializeHandoffGuardPayload = (input: HandoffGuardInput): string =>
  JSON.stringify(handoffGuardPayload(input));

const runHook = (command: string, input: HandoffGuardInput) =>
  new Promise<string>((resolve) => {
    const payload = serializeHandoffGuardPayload(input);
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
      const child = LaunchProcess.spawn(command, [], {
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

  // t4 fork (AI-770): run handoff guard hooks on the thread's Session Box, waking BEFORE timeout.
  const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
  if (Option.isSome(boxesOpt)) {
    const box =
      (yield* boxesOpt.value.getBoxForThread(input.threadId)) ??
      (input.cwd ? yield* boxesOpt.value.getBoxForPath(input.cwd) : null);
    if (box !== null && box.state !== "terminated") {
      const ready = yield* boxesOpt.value
        .ensureBoxReady(box.boxId)
        .pipe(Effect.orElseSucceed(() => null));
      if (ready === null) return undefined;
      const payload = serializeHandoffGuardPayload(input);
      for (const command of commands) {
        const result = yield* boxesOpt.value
          .runCommand(ready.box.boxId, {
            command,
            args: [],
            cwd: input.cwd || ready.box.worktreePath,
            env: { T3CODE_THREAD_ID: input.threadId },
            cgroup: "work",
            stdin: payload,
            timeoutMs: HANDOFF_GUARD_TIMEOUT_MS,
            wakeIfStopped: false,
          })
          .pipe(Effect.orElseSucceed(() => null));
        const refused = result !== null && !result.timedOut ? refusalOf(result.stdout) : undefined;
        if (typeof refused === "string" && refused.trim().length > 0) return refused;
      }
      return undefined;
    }
  }

  for (const command of commands) {
    const stdout = yield* Effect.promise(() => runHook(command, input));
    const refused = refusalOf(stdout);
    if (typeof refused === "string" && refused.trim().length > 0) return refused;
  }
  return undefined;
});
