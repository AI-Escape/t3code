/**
 * t4 fork: background work Claude waits on without `t3_background_wait` (Monitors, checks, tests,
 * builds, `ui-proof`, `scripts/dev`, `devbox job`, `heavy`; AI-125, AI-133, AI-561).
 * Dev servers and watchers left running stay unmarked.
 */
import type { OrchestrationV2PendingBackgroundTask } from "@t3tools/contracts";

export const AUTO_AWAITED_BACKGROUND_TASK_NOTE =
  "already waited on for you - checks, tests, builds, devbox jobs and Monitors need no call";

const RUNS_CHECKS = new RegExp(
  String.raw`(?:^|[\s;&|(\x60/])(?:` +
    [
      String.raw`[\w.-]*check[\w-]*\.sh`,
      String.raw`[\w.-]*test[\w-]*\.sh`,
      "pytest",
      String.raw`py\.test`,
      "vitest",
      "jest",
      String.raw`playwright\s+test`,
      "tsc",
      "ruff",
      "mypy",
      "pyright",
      "eslint",
      "oxlint",
      String.raw`cargo\s+(?:test|build|check|clippy)`,
      String.raw`go\s+(?:test|build|vet)`,
      String.raw`(?:pnpm|npm|yarn|bun|vp|uv)\s+(?:run\s+|exec\s+)?(?:test|build|check|lint|typecheck)[\w:-]*`,
      String.raw`docker\s+(?:compose\s+)?build`,
      "make",
      "ui-proof",
      String.raw`scripts/dev[\w./-]*`,
      String.raw`devbox[ \t]+job[ \t]+(?!(?:list|ls|log|cancel|stop|help|-h|--help)(?=\s|$|[;&|)]))[^\s;&|)]+`,
    ].join("|") +
    String.raw`)(?=\s|$|[;&|)])`,
  "m",
);
// Match `heavy` only in command position, not as an argument like `rg heavy src/` or `--mode heavy`.
const RUNS_HEAVY =
  /(?:^|[;&|(\x60\n])[ \t]*(?:env[ \t]+)?(?:[A-Za-z_]\w*=\S*[ \t]+)*(?:\/[^\s;&|)]*\/)?heavy[ \t]+(?!(?:-h|--help)(?=\s|$|[;&|)]))[^\s;&|)]+(?=\s|$|[;&|)])/m;
const LEFT_RUNNING = /(?:^|\s)(?:--watch|watch|--serve)(?:\s|$)/;
// Long-lived daemon/dev-server commands that should never be attached by omitted-ID `t3_background_wait`.
const DAEMON_COMMAND =
  /(?:^|[\s;&|(\x60/])(?:tail\s+(?:-[A-Za-z]*f|--follow)\b|(?:pnpm|npm|yarn|bun|vp)\s+(?:run\s+)?dev(?:\s|$|[;&|)])|docker\s+(?:compose\s+)?up\b(?![^\n;&|]*(?:--detach\b|-d(?:\s|$)))|(?:next|astro|nuxt|remix)\s+dev\b|vite(?:\s+(?!build\b)|$|[;&|)])|http\.server\b|uvicorn\b|gunicorn\b|tailscale\s+serve\b|ngrok\b|cloudflared\b)/m;
// Heredoc bodies and quoted text (a commit message, a PR body) name commands they don't run.
const HEREDOC = /<<-?\s*(['"]?)(\w+)\1[^\n]*\n[\s\S]*?(?:\n\2(?=\n|$)|$)/g;
const QUOTED = /'[^']*'|"(?:[^"\\]|\\.)*"/g;
const runCommands = (command: string) => command.replace(HEREDOC, " ").replace(QUOTED, " ");

export const isNonDaemonBackgroundTask = (task: OrchestrationV2PendingBackgroundTask): boolean => {
  if (task.kind === "subagent") return false;
  if (task.kind === "monitor") return true;
  if (task.command === undefined) return true;
  if (LEFT_RUNNING.test(task.command)) return false;
  return !DAEMON_COMMAND.test(runCommands(task.command));
};

export const awaitsOnItsOwn = (task: OrchestrationV2PendingBackgroundTask): boolean => {
  if (task.kind === "monitor") return true;
  if (task.kind !== "command" || task.command === undefined) return false;
  if (LEFT_RUNNING.test(task.command)) return false;
  const stripped = runCommands(task.command);
  return RUNS_CHECKS.test(stripped) || RUNS_HEAVY.test(stripped);
};
