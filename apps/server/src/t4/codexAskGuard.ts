// oxlint-disable effecttsgo/node-builtin-import -- short hook process per question, outside the adapter's layers.
// oxlint-disable effecttsgo/global-timers -- the hook's own kill timer, inside a plain Promise.
/**
 * t4 fork (AI-172, AI-200): Codex and MCP async questions get the card checks Claude gets from
 * t4's PreToolUse hooks (`defaults/lib/t4-rules-hook` and `defaults/lib/claude-ui-gate`, named as
 * one or more comma-separated commands in `T4_CODEX_ASK_GUARD`). A refused question is returned
 * with the reason instead of being posted.
 */
import * as NodeChildProcess from "node:child_process";

import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

export interface GuardQuestion {
  readonly id: string;
  readonly header?: string | null | undefined;
  readonly question?: string | null | undefined;
  readonly options?:
    | ReadonlyArray<{
        readonly label: string;
        readonly description?: string | null | undefined;
        readonly preview?: string | null | undefined;
      }>
    | null
    | undefined;
}

export interface AskGuardOptions {
  readonly cwd?: string | null;
}

export const formatGuardQuestions = (questions: ReadonlyArray<GuardQuestion>) =>
  questions.map((q) => ({
    question: q.question ?? "",
    header: q.header ?? "",
    options: (q.options ?? []).map((o) => ({
      label: o.label,
      ...(o.description && o.description.trim().length > 0 ? { description: o.description } : {}),
      ...(o.preview && o.preview.trim().length > 0 ? { preview: o.preview } : {}),
    })),
  }));

const codexAskGuardCommands = (env: NodeJS.ProcessEnv = process.env): ReadonlyArray<string> => {
  const raw = env.T4_CODEX_ASK_GUARD?.trim();
  if (raw === undefined || raw.length === 0) return [];
  return raw
    .split(",")
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
};

/** The hook's refusal, if its output is one. */
export const refusalOf = (stdout: string): string | undefined => {
  try {
    const out = JSON.parse(stdout) as {
      hookSpecificOutput?: { permissionDecision?: string; permissionDecisionReason?: string };
    };
    const decision = out.hookSpecificOutput;
    return decision?.permissionDecision === "deny" && decision.permissionDecisionReason
      ? decision.permissionDecisionReason
      : undefined;
  } catch {
    return undefined;
  }
};

export const hookPayload = (
  threadId: string,
  questions: ReadonlyArray<GuardQuestion>,
  options?: AskGuardOptions,
) => ({
  hook_event_name: "PreToolUse",
  tool_name: "AskUserQuestion",
  session_id: threadId,
  ...(options?.cwd ? { cwd: options.cwd } : {}),
  tool_input: {
    questions: formatGuardQuestions(questions),
  },
});

const serializeHookPayload = (
  threadId: string,
  questions: ReadonlyArray<GuardQuestion>,
  options?: AskGuardOptions,
): string => JSON.stringify(hookPayload(threadId, questions, options));

const runHook = (
  command: string,
  threadId: string,
  questions: ReadonlyArray<GuardQuestion>,
  options?: AskGuardOptions,
) =>
  new Promise<string>((resolve) => {
    const input = serializeHookPayload(threadId, questions, options);
    let out = "";
    let settled = false;
    const done = (value: string) => {
      if (!settled) {
        settled = true;
        resolve(value);
      }
    };
    try {
      const child = NodeChildProcess.spawn(command, [], {
        env: { ...process.env, T3CODE_THREAD_ID: threadId },
        stdio: ["pipe", "pipe", "ignore"],
      });
      const timer = setTimeout(() => {
        child.kill("SIGKILL");
        done("");
      }, 30_000);
      child.stdout.on("data", (chunk: Buffer) => {
        out += chunk.toString("utf8");
      });
      child.on("error", () => done(""));
      child.on("close", () => {
        clearTimeout(timer);
        done(out);
      });
      child.stdin.on("error", () => undefined);
      child.stdin.end(input);
    } catch {
      done("");
    }
  });

/** The reason to turn this question away, or undefined to post it. Never fails. */
export const codexAskGuard = Effect.fn("t4.codexAskGuard")(function* (
  threadId: string | null | undefined,
  questions: ReadonlyArray<GuardQuestion>,
  options?: AskGuardOptions,
) {
  const commands = codexAskGuardCommands();
  if (commands.length === 0 || !threadId || questions.length === 0) return undefined;

  // t4 fork (AI-770): run ask guard hooks on the thread's Session Box, ensuring box ready BEFORE timeout.
  const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
  if (Option.isSome(boxesOpt)) {
    const box =
      (yield* boxesOpt.value.getBoxForThread(threadId)) ??
      (options?.cwd ? yield* boxesOpt.value.getBoxForPath(options.cwd) : null);
    if (box !== null && box.state !== "terminated") {
      const ready = yield* boxesOpt.value
        .ensureBoxReady(box.boxId)
        .pipe(Effect.orElseSucceed(() => null));
      if (ready === null) return undefined;
      const input = serializeHookPayload(threadId, questions, options);
      for (const command of commands) {
        const result = yield* boxesOpt.value
          .runCommand(ready.box.boxId, {
            command,
            args: [],
            cwd: options?.cwd || ready.box.worktreePath,
            env: { T3CODE_THREAD_ID: threadId },
            cgroup: "work",
            stdin: input,
            timeoutMs: 30_000,
            wakeIfStopped: false,
          })
          .pipe(Effect.orElseSucceed(() => null));
        const refused = result !== null && !result.timedOut ? refusalOf(result.stdout) : undefined;
        if (refused !== undefined) return refused;
      }
      return undefined;
    }
  }

  for (const command of commands) {
    const stdout = yield* Effect.promise(() => runHook(command, threadId, questions, options));
    const refused = refusalOf(stdout);
    if (refused !== undefined) return refused;
  }
  return undefined;
});

/** Codex's answer to a refused question: the reason, as the answer to each question. */
export const refusedAnswers = (
  questions: ReadonlyArray<GuardQuestion>,
  reason: string,
): Record<string, { readonly answers: ReadonlyArray<string> }> =>
  Object.fromEntries(
    questions.map((q) => [
      q.id,
      { answers: [`(Not posted to the user - t4 turned this question away.) ${reason}`] },
    ]),
  );
