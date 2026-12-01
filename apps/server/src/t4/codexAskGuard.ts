// @effect-diagnostics processEnvInEffect:off -- t4 settings come from the client container's env.
// @effect-diagnostics nodeBuiltinImport:off -- one short hook process per Codex question, outside the adapter's layers.
// @effect-diagnostics globalTimers:off -- the hook's own kill timer, inside a plain Promise.
/**
 * t4 fork (AI-172): Codex's questions get the card check Claude gets from t4's PreToolUse hook
 * (`defaults/lib/t4-rules-hook`, named by `T4_CODEX_ASK_GUARD`). A refused question is answered
 * with the reason instead of being posted.
 */
import * as NodeChildProcess from "node:child_process";

import * as Effect from "effect/Effect";

export interface GuardQuestion {
  readonly id: string;
  readonly header?: string | null;
  readonly question?: string | null;
  readonly options?: ReadonlyArray<{ readonly label: string }> | null;
}

export const codexAskGuardCommand = (env: NodeJS.ProcessEnv = process.env): string | undefined => {
  const command = env.T4_CODEX_ASK_GUARD?.trim();
  return command === undefined || command.length === 0 ? undefined : command;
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

export const hookPayload = (threadId: string, questions: ReadonlyArray<GuardQuestion>) => ({
  hook_event_name: "PreToolUse",
  tool_name: "AskUserQuestion",
  session_id: threadId,
  tool_input: {
    questions: questions.map((q) => ({
      question: q.question ?? "",
      header: q.header ?? "",
      options: (q.options ?? []).map((o) => ({ label: o.label })),
    })),
  },
});

const runHook = (command: string, threadId: string, questions: ReadonlyArray<GuardQuestion>) =>
  new Promise<string>((resolve) => {
    const input = JSON.stringify(hookPayload(threadId, questions));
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
      }, 8000);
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
) {
  const command = codexAskGuardCommand();
  if (command === undefined || !threadId || questions.length === 0) return undefined;
  const stdout = yield* Effect.promise(() => runHook(command, threadId, questions));
  return refusalOf(stdout);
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
