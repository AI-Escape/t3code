/**
 * t4 fork: background work Claude waits on without `t3_background_wait` (Monitors, checks, tests,
 * builds, `ui-proof`, `scripts/dev`, `devbox job`, `heavy`, proof prep, bounded wait loops;
 * AI-125, AI-133, AI-561, AI-698). Dev servers and watchers left running stay unmarked.
 */
import type { OrchestrationV2PendingBackgroundTask } from "@t3tools/contracts";

export const AUTO_AWAITED_BACKGROUND_TASK_NOTE =
  "already waited on for you - checks, tests, builds, devbox jobs and Monitors need no call";

const MAX_SHELL_DEPTH = 4;
const ENV_ASSIGNMENT = /^[A-Za-z_][A-Za-z0-9_]*=/;
const POSITIVE_TIMEOUT_DURATION = /^(?:\d+(?:\.\d+)?|\.\d+)[smhd]?$/;
const SHELL_NAMES = new Set(["bash", "sh", "zsh", "dash"]);
const CONTROL_KEYWORDS = new Set([
  "if",
  "then",
  "elif",
  "else",
  "fi",
  "do",
  "done",
  "while",
  "until",
  "coproc",
  "{",
  "}",
  "!",
]);
const DIRECT_CHECKS = new Set([
  "pytest",
  "py.test",
  "vitest",
  "jest",
  "tsc",
  "vue-tsc",
  "ruff",
  "mypy",
  "pyright",
  "eslint",
  "oxlint",
  "make",
  "ui-proof",
]);
const CHECK_SCRIPT_NAME = /^[\w.-]*(?:check|test|gate)[\w-]*\.sh$/;
const DEV_SCRIPT_PATH = /(?:^|\/)scripts\/dev[\w./-]*$/;
const PROOF_PREPARE_TOOL = /^(?:code|ai|plan|prod|comms)-proof$/;
const PYTHON_BIN = /^python(?:3(?:\.\d+)?)?$/;
const PYTHON_CHECK_MODULES = new Set(["pytest", "py.test", "mypy", "ruff", "pyright"]);
const PKG_RUNNERS = new Set(["pnpm", "npm", "yarn", "bun", "vp"]);
const PKG_CHECK_SUBCOMMAND = /^(?:test|build|check|lint|type-?check)[\w:-]*$/;
const PKG_VALUE_OPTS = new Set([
  "--filter",
  "-F",
  "-C",
  "--dir",
  "--prefix",
  "-w",
  "--workspace",
  "--cwd",
  "--config",
]);
const UV_VALUE_OPTS = new Set([
  "--directory",
  "--project",
  "--python",
  "-p",
  "--with",
  "--with-editable",
  "--with-requirements",
  "--extra",
  "--group",
  "--only-group",
  "--package",
  "--env-file",
  "--config-file",
  "--cache-dir",
  "--index",
  "--index-url",
  "--default-index",
  "-C",
]);
const UVX_VALUE_OPTS = new Set([
  "--from",
  "--with",
  "--with-editable",
  "--with-requirements",
  "--python",
  "-p",
  "--index",
  "--index-url",
  "--default-index",
  "--extra",
]);
const NPX_VALUE_OPTS = new Set(["-p", "--package", "--prefix", "-C", "--cache", "--userconfig"]);
const DOCKER_COMPOSE_VALUE_OPTS = new Set([
  "-f",
  "--file",
  "-p",
  "--project-name",
  "--profile",
  "--project-directory",
  "--env-file",
  "--ansi",
  "--progress",
  "--parallel",
]);
const DEVBOX_JOB_META = new Set(["list", "ls", "log", "cancel", "stop", "help", "-h", "--help"]);
const CARGO_CHECKS = new Set(["test", "build", "check", "clippy"]);
const GO_CHECKS = new Set(["test", "build", "vet"]);
const FRAMEWORK_DEV_BINS = new Set(["next", "astro", "nuxt", "remix"]);
const DAEMON_BINS = new Set(["uvicorn", "gunicorn", "ngrok", "cloudflared"]);
const PYTHON_DAEMON_MODULES = new Set(["http.server", "uvicorn", "gunicorn"]);
const PYTHON_VALUE_OPTS = new Set(["-W", "-X"]);
const TEXT_ONLY_CMDS = new Set(["echo", "printf", "true", "false", ":"]);
// Commands whose unquoted arguments are filenames/patterns/messages rather than executed checks.
const NON_CHECK_EXEC_CMDS = new Set([
  ...TEXT_ONLY_CMDS,
  "git",
  "rg",
  "grep",
  "egrep",
  "fgrep",
  "ls",
  "cd",
  "cat",
  "head",
  "tail",
  "less",
  "more",
  "sed",
  "awk",
  "find",
  "mkdir",
  "rm",
  "cp",
  "mv",
  "touch",
  "chmod",
  "chown",
  "wc",
  "sort",
  "diff",
  "jq",
  "stat",
  "file",
  "which",
  "type",
  "man",
  "curl",
  "wget",
  "export",
  "unset",
  "set",
]);
// Preserves detection for checks run behind unlisted wrappers (e.g. `docker compose run/exec`,
// `flock`, `node node_modules/.bin/vitest`) over unquoted tokens of an executable segment.
const RUNS_CHECKS_FALLBACK = new RegExp(
  String.raw`(?:^|[\s/])(?:` +
    [
      String.raw`[\w.-]*(?:check|test|gate)[\w-]*\.sh`,
      "pytest",
      String.raw`py\.test`,
      "vitest",
      "jest",
      String.raw`playwright\s+test`,
      "tsc",
      "vue-tsc",
      String.raw`vite\s+build`,
      String.raw`ty\s+check`,
      "ruff",
      "mypy",
      "pyright",
      "eslint",
      "oxlint",
      String.raw`cargo\s+(?:test|build|check|clippy)`,
      String.raw`go\s+(?:test|build|vet)`,
      String.raw`(?:pnpm|npm|yarn|bun|vp|uv)\s+(?:run\s+|exec\s+)?(?:test|build|check|lint|type-?check)[\w:-]*`,
      String.raw`docker\s+(?:compose\s+)?build`,
      "make",
      "ui-proof",
      String.raw`(?:code|ai|plan|prod|comms)-proof\s+prepare`,
      String.raw`scripts/dev[\w./-]*`,
      String.raw`devbox\s+job\s+(?!(?:list|ls|log|cancel|stop|help|-h|--help)(?=\s|$))\S+`,
    ].join("|") +
    String.raw`)(?=\s|$)`,
);

interface WrapperSpec {
  readonly valueOpts?: ReadonlySet<string>;
  readonly abortOpts?: ReadonlySet<string>;
}

const HELP_VERSION_OPTS = new Set(["-h", "--help", "--version"]);
const HELP_V_VERSION_OPTS = new Set(["-h", "--help", "-V", "--version"]);
const WRAPPER_SPECS: Readonly<Record<string, WrapperSpec>> = {
  time: {
    valueOpts: new Set(["-f", "--format", "-o", "--output"]),
    abortOpts: HELP_V_VERSION_OPTS,
  },
  nice: { valueOpts: new Set(["-n", "--adjustment"]), abortOpts: HELP_VERSION_OPTS },
  ionice: {
    valueOpts: new Set(["-c", "--class", "-n", "--classdata"]),
    abortOpts: new Set([
      "-h",
      "--help",
      "-V",
      "--version",
      "-p",
      "--pid",
      "-P",
      "--pgid",
      "-u",
      "--uid",
    ]),
  },
  choom: {
    valueOpts: new Set(["-n", "--adjust"]),
    abortOpts: new Set(["-h", "--help", "-V", "--version", "-p", "--pid"]),
  },
  nohup: { abortOpts: new Set(["--help", "--version"]) },
  setsid: { abortOpts: HELP_V_VERSION_OPTS },
  chronic: { abortOpts: HELP_V_VERSION_OPTS },
  stdbuf: {
    valueOpts: new Set(["-i", "--input", "-o", "--output", "-e", "--error"]),
    abortOpts: HELP_VERSION_OPTS,
  },
  exec: { valueOpts: new Set(["-a"]) },
  sudo: {
    valueOpts: new Set([
      "-u",
      "--user",
      "-g",
      "--group",
      "-C",
      "--close-from",
      "-D",
      "--chdir",
      "-h",
      "--host",
      "-p",
      "--prompt",
      "-r",
      "--role",
      "-R",
      "--chroot",
      "-t",
      "--type",
      "-T",
      "--command-timeout",
      "-U",
      "--other-user",
    ]),
    abortOpts: new Set(["-V", "--version"]),
  },
  "xvfb-run": {
    valueOpts: new Set([
      "-n",
      "--server-num",
      "-f",
      "--auth-file",
      "-e",
      "--error-file",
      "-s",
      "--server-args",
      "-w",
      "--wait",
      "-p",
      "--xauth-protocol",
    ]),
    abortOpts: new Set(["-h", "--help"]),
  },
  ".": {},
  source: {},
};
const ENV_VALUE_OPTS = new Set([
  "-u",
  "--unset",
  "-C",
  "--chdir",
  "-a",
  "--argv0",
  "--block-signal",
  "--default-signal",
  "--ignore-signal",
]);
const TIMEOUT_VALUE_OPTS = new Set(["-k", "--kill-after", "-s", "--signal"]);

interface ShellToken {
  readonly value: string;
  readonly quoted: boolean;
  readonly firstCharQuoted: boolean;
}

interface ShellSegment {
  readonly text: string;
  readonly backgrounded: boolean;
}

interface CommandAnalysis {
  readonly hasCheck: boolean;
  readonly hasWatcher: boolean;
  readonly hasForegroundDaemon: boolean;
  readonly hasBackgroundDaemon: boolean;
  readonly hasLoopKeyword: boolean;
  readonly hasSleep: boolean;
}

const EMPTY_ANALYSIS: CommandAnalysis = {
  hasCheck: false,
  hasWatcher: false,
  hasForegroundDaemon: false,
  hasBackgroundDaemon: false,
  hasLoopKeyword: false,
  hasSleep: false,
};

const basename = (command: string): string => {
  const slash = command.lastIndexOf("/");
  return slash >= 0 ? command.slice(slash + 1) : command;
};

const isWhitespace = (ch: string | undefined): boolean =>
  ch === " " || ch === "\t" || ch === "\r" || ch === "\n";

const isDigit = (ch: string | undefined): boolean => ch !== undefined && ch >= "0" && ch <= "9";

const isCommentBoundary = (prev: string | undefined): boolean =>
  prev === undefined || " \t\n;&|(".includes(prev);

function scanAnsiCQuoteEnd(input: string, start: number): number {
  let i = start + 2;
  while (i < input.length) {
    if (input[i] === "\\" && i + 1 < input.length) {
      i += 2;
      continue;
    }
    if (input[i] === "'") return i + 1;
    i += 1;
  }
  return input.length;
}

function scanArithmeticEnd(input: string, start: number): number {
  let i = start + 3;
  let depth = 0;
  while (i < input.length) {
    if (input[i] === "\\" && i + 1 < input.length) {
      i += 2;
      continue;
    }
    if (input[i] === "(") {
      depth += 1;
      i += 1;
      continue;
    }
    if (input[i] === ")") {
      if (depth > 0) {
        depth -= 1;
        i += 1;
        continue;
      }
      if (input[i + 1] === ")") return i + 2;
    }
    i += 1;
  }
  return input.length;
}

/**
 * Strip heredoc bodies while preserving their header lines (`<<EOF`), including heredocs inside
 * double-quoted command substitutions such as `git commit -m "$(cat <<'EOF'\n...\nEOF\n)"`.
 */
function stripHeredocs(command: string): string {
  const lines = command.split("\n");
  const out: string[] = [];
  let lineIndex = 0;
  let quote: "'" | '"' | null = null;
  const subStack: Array<{ outerQuote: '"' | null; parenDepth: number }> = [];
  const backtickStack: Array<'"' | null> = [];

  while (lineIndex < lines.length) {
    const line = lines[lineIndex]!;
    out.push(line);
    lineIndex += 1;

    const pending: Array<{ readonly delimiter: string; readonly stripTabs: boolean }> = [];
    for (let i = 0; i < line.length; i += 1) {
      const ch = line[i]!;
      if (quote === "'") {
        if (ch === "'") quote = null;
        continue;
      }
      if (ch === "\\" && i + 1 < line.length) {
        i += 1;
        continue;
      }
      if (quote === '"') {
        if (ch === '"') {
          quote = null;
        } else if (line.startsWith("$((", i)) {
          i = scanArithmeticEnd(line, i) - 1;
        } else if (line.startsWith("$(", i)) {
          subStack.push({ outerQuote: '"', parenDepth: 0 });
          quote = null;
          i += 1;
        } else if (ch === "`") {
          backtickStack.push('"');
          quote = null;
        }
        continue;
      }
      if (line.startsWith("$'", i)) {
        i = scanAnsiCQuoteEnd(line, i) - 1;
        continue;
      }
      if (line.startsWith("$((", i)) {
        i = scanArithmeticEnd(line, i) - 1;
        continue;
      }
      if (line.startsWith("$(", i)) {
        subStack.push({ outerQuote: null, parenDepth: 0 });
        i += 1;
        continue;
      }
      if (ch === "`") {
        if (backtickStack.length > 0) quote = backtickStack.pop()!;
        else backtickStack.push(null);
        continue;
      }
      if (ch === "(") {
        const top = subStack.at(-1);
        if (top !== undefined) top.parenDepth += 1;
        continue;
      }
      if (ch === ")") {
        const top = subStack.at(-1);
        if (top !== undefined) {
          if (top.parenDepth > 0) top.parenDepth -= 1;
          else quote = subStack.pop()!.outerQuote;
        }
        continue;
      }
      if (ch === "'" || ch === '"') {
        quote = ch;
        continue;
      }
      if (ch === "#" && isCommentBoundary(line[i - 1])) break;
      if (ch === "<" && line[i + 1] === "<" && line[i + 2] !== "<") {
        let j = i + 2;
        const stripTabs = line[j] === "-";
        if (stripTabs) j += 1;
        while (j < line.length && (line[j] === " " || line[j] === "\t")) j += 1;
        if (line[j] === "\\") j += 1;
        const delimQuote = line[j] === "'" || line[j] === '"' ? line[j]! : null;
        if (delimQuote !== null) j += 1;
        const start = j;
        while (j < line.length && /[A-Za-z0-9_.-]/.test(line[j]!)) j += 1;
        const delimiter = line.slice(start, j);
        if (delimiter.length > 0 && (delimQuote === null || line[j] === delimQuote)) {
          pending.push({ delimiter, stripTabs });
          i = delimQuote === null ? j - 1 : j;
        }
      }
    }

    for (const heredoc of pending) {
      while (lineIndex < lines.length) {
        const raw = lines[lineIndex]!;
        lineIndex += 1;
        const body = (heredoc.stripTabs ? raw.replace(/^\t+/, "") : raw).replace(/\r$/, "");
        if (body === heredoc.delimiter) break;
      }
    }
  }

  return out.join("\n");
}

/**
 * Split a heredoc-stripped shell string into simple-command segments outside quotes,
 * extracting `$(...)` and backtick command substitutions as separate executable segments
 * while keeping outer segments intact.
 */
function splitShellSegments(command: string): ReadonlyArray<ShellSegment> {
  const segments: ShellSegment[] = [];
  let current: string[] = [];
  let quote: "'" | '"' | null = null;
  const subStack: Array<{ outer: string[]; outerQuote: '"' | null; parenDepth: number }> = [];
  const backtickStack: Array<{ outer: string[]; outerQuote: '"' | null }> = [];

  const flush = (backgrounded = false) => {
    const text = current.join("").trim();
    if (text.length > 0) segments.push({ text, backgrounded });
    current = [];
  };

  for (let i = 0; i < command.length;) {
    const ch = command[i]!;
    if (quote === "'") {
      current.push(ch);
      if (ch === "'") quote = null;
      i += 1;
      continue;
    }
    if (ch === "\\" && i + 1 < command.length) {
      if (command[i + 1] === "\n") {
        i += 2;
        continue;
      }
      current.push(ch, command[i + 1]!);
      i += 2;
      continue;
    }
    if (quote === '"') {
      if (ch === '"') {
        quote = null;
        current.push(ch);
        i += 1;
      } else if (command.startsWith("$((", i)) {
        const end = scanArithmeticEnd(command, i);
        current.push(command.slice(i, end));
        i = end;
      } else if (command.startsWith("$(", i)) {
        subStack.push({ outer: current, outerQuote: '"', parenDepth: 0 });
        current = [];
        quote = null;
        i += 2;
      } else if (ch === "`") {
        backtickStack.push({ outer: current, outerQuote: '"' });
        current = [];
        quote = null;
        i += 1;
      } else {
        current.push(ch);
        i += 1;
      }
      continue;
    }

    if (command.startsWith("$'", i)) {
      const end = scanAnsiCQuoteEnd(command, i);
      current.push(command.slice(i, end));
      i = end;
      continue;
    }
    if (command.startsWith("$((", i)) {
      const end = scanArithmeticEnd(command, i);
      current.push(command.slice(i, end));
      i = end;
      continue;
    }
    if (command.startsWith("$(", i)) {
      subStack.push({ outer: current, outerQuote: null, parenDepth: 0 });
      current = [];
      i += 2;
      continue;
    }
    if (ch === "`") {
      if (backtickStack.length > 0) {
        flush();
        const frame = backtickStack.pop()!;
        frame.outer.push("$()");
        current = frame.outer;
        quote = frame.outerQuote;
      } else {
        backtickStack.push({ outer: current, outerQuote: null });
        current = [];
      }
      i += 1;
      continue;
    }
    if (ch === "'" || ch === '"') {
      quote = ch;
      current.push(ch);
      i += 1;
      continue;
    }
    if (ch === "#" && isCommentBoundary(command[i - 1])) {
      const nl = command.indexOf("\n", i);
      i = nl < 0 ? command.length : nl;
      continue;
    }
    const two = command.slice(i, i + 2);
    if (two === "&&" || two === "||") {
      flush();
      i += 2;
      continue;
    }
    if (ch === "(") {
      const top = subStack.at(-1);
      if (top !== undefined) top.parenDepth += 1;
      flush();
      i += 1;
      continue;
    }
    if (ch === ")") {
      const top = subStack.at(-1);
      flush();
      if (top !== undefined) {
        if (top.parenDepth > 0) {
          top.parenDepth -= 1;
        } else {
          subStack.pop();
          top.outer.push("$()");
          current = top.outer;
          quote = top.outerQuote;
        }
      }
      i += 1;
      continue;
    }
    if (ch === ";" || ch === "|" || ch === "\n") {
      flush();
      i += 1;
      continue;
    }
    if (ch === "&") {
      const prev = command[i - 1];
      const next = command[i + 1];
      if (prev === ">" || prev === "<" || next === ">") current.push(ch);
      else flush(true);
      i += 1;
      continue;
    }
    current.push(ch);
    i += 1;
  }

  flush();
  while (subStack.length > 0) {
    current = subStack.pop()!.outer;
    flush();
  }
  while (backtickStack.length > 0) {
    current = backtickStack.pop()!.outer;
    flush();
  }
  return segments;
}

function matchRedirectionOperator(input: string, index: number): number {
  const ch = input[index];
  if (ch === "&") return input.startsWith("&>>", index) ? 3 : input.startsWith("&>", index) ? 2 : 0;
  if (ch === "<") {
    if (input.startsWith("<<<", index) || input.startsWith("<<-", index)) return 3;
    if (
      input.startsWith("<<", index) ||
      input.startsWith("<&", index) ||
      input.startsWith("<>", index)
    ) {
      return 2;
    }
    return 1;
  }
  if (ch === ">") {
    if (
      input.startsWith(">>", index) ||
      input.startsWith(">&", index) ||
      input.startsWith(">|", index)
    ) {
      return 2;
    }
    return 1;
  }
  return 0;
}

function readShellWord(
  segment: string,
  start: number,
): { readonly token: ShellToken; readonly nextIndex: number } {
  let i = start;
  let value = "";
  let quoted = false;
  let firstCharQuoted = false;
  let hasChars = false;

  while (i < segment.length) {
    const ch = segment[i]!;
    if (isWhitespace(ch) || matchRedirectionOperator(segment, i) > 0) break;

    if (ch === "'") {
      if (!hasChars) firstCharQuoted = true;
      quoted = true;
      hasChars = true;
      i += 1;
      while (i < segment.length && segment[i] !== "'") {
        value += segment[i]!;
        i += 1;
      }
      if (segment[i] === "'") i += 1;
      continue;
    }
    if (ch === '"') {
      if (!hasChars) firstCharQuoted = true;
      quoted = true;
      hasChars = true;
      i += 1;
      while (i < segment.length && segment[i] !== '"') {
        if (segment[i] === "\\" && i + 1 < segment.length) {
          const next = segment[i + 1]!;
          if (next === "\n") {
            i += 2;
            continue;
          }
          value += '"\\$`'.includes(next) ? next : `\\${next}`;
          i += 2;
          continue;
        }
        value += segment[i]!;
        i += 1;
      }
      if (segment[i] === '"') i += 1;
      continue;
    }
    if (ch === "$" && segment[i + 1] === "'") {
      if (!hasChars) firstCharQuoted = true;
      quoted = true;
      hasChars = true;
      i += 2;
      while (i < segment.length && segment[i] !== "'") {
        if (segment[i] === "\\" && i + 1 < segment.length) {
          const esc = segment[i + 1]!;
          value += esc === "n" ? "\n" : esc === "t" ? "\t" : esc === "r" ? "\r" : esc;
          i += 2;
          continue;
        }
        value += segment[i]!;
        i += 1;
      }
      if (segment[i] === "'") i += 1;
      continue;
    }
    if (ch === "\\" && i + 1 < segment.length) {
      if (segment[i + 1] === "\n") {
        i += 2;
        continue;
      }
      if (!hasChars) firstCharQuoted = true;
      quoted = true;
      hasChars = true;
      value += segment[i + 1]!;
      i += 2;
      continue;
    }
    hasChars = true;
    value += ch;
    i += 1;
  }

  return { token: { value, quoted, firstCharQuoted }, nextIndex: i };
}

/** Tokenize one simple command segment into POSIX words, discarding redirections. */
function tokenizeSegment(segment: string): ReadonlyArray<ShellToken> {
  const tokens: ShellToken[] = [];
  let i = 0;
  let skipNextWord = false;

  while (i < segment.length) {
    while (i < segment.length && isWhitespace(segment[i])) i += 1;
    if (i >= segment.length || segment[i] === "#") break;

    let redirPos = i;
    while (redirPos < segment.length && isDigit(segment[redirPos])) redirPos += 1;
    const redirLen =
      redirPos === i || segment[redirPos] === "<" || segment[redirPos] === ">"
        ? matchRedirectionOperator(segment, redirPos)
        : 0;
    if (redirLen > 0) {
      i = redirPos + redirLen;
      if (i < segment.length && !isWhitespace(segment[i])) {
        i = readShellWord(segment, i).nextIndex;
      } else {
        skipNextWord = true;
      }
      continue;
    }

    const { token, nextIndex } = readShellWord(segment, i);
    i = nextIndex;
    if (skipNextWord) {
      skipNextWord = false;
      continue;
    }
    tokens.push(token);
  }

  return tokens;
}

function isPositiveTimeoutDuration(value: string | undefined): boolean {
  return (
    value !== undefined && POSITIVE_TIMEOUT_DURATION.test(value) && Number.parseFloat(value) > 0
  );
}

function skipOptions(
  tokens: ReadonlyArray<ShellToken>,
  start: number,
  valueOpts?: ReadonlySet<string>,
  abortOpts?: ReadonlySet<string>,
): number | null {
  let i = start;
  while (i < tokens.length) {
    const arg = tokens[i]!.value;
    if (arg === "--") return i + 1;
    if (abortOpts?.has(arg)) return null;
    if (valueOpts?.has(arg)) {
      i += 2;
      continue;
    }
    if (arg.startsWith("-")) {
      i += 1;
      continue;
    }
    break;
  }
  return i;
}

interface UnwrappedCommand {
  readonly tokens: ReadonlyArray<ShellToken>;
  readonly hasBoundedTimeout: boolean;
  readonly envSplitScript?: string;
}

function unwrapCommandWrappers(initial: ReadonlyArray<ShellToken>): UnwrappedCommand {
  let tokens = initial;
  let hasBoundedTimeout = false;

  while (tokens.length > 0) {
    const first = tokens[0]!;
    if (!first.firstCharQuoted && ENV_ASSIGNMENT.test(first.value)) {
      tokens = tokens.slice(1);
      continue;
    }

    const base = basename(first.value);
    if (base === "env") {
      let i = 1;
      while (i < tokens.length) {
        const arg = tokens[i]!.value;
        if (arg === "--") {
          i += 1;
          break;
        }
        if (HELP_VERSION_OPTS.has(arg)) return { tokens: [], hasBoundedTimeout };
        if (arg === "-S" || arg === "--split-string") {
          const splitScript = tokens[i + 1]?.value;
          return {
            tokens: [],
            hasBoundedTimeout,
            ...(splitScript === undefined ? {} : { envSplitScript: splitScript }),
          };
        }
        if (arg.startsWith("--split-string=")) {
          return {
            tokens: [],
            hasBoundedTimeout,
            envSplitScript: arg.slice("--split-string=".length),
          };
        }
        if (ENV_VALUE_OPTS.has(arg)) {
          i += 2;
          continue;
        }
        if (arg.startsWith("-") || ENV_ASSIGNMENT.test(arg)) {
          i += 1;
          continue;
        }
        break;
      }
      tokens = tokens.slice(i);
      continue;
    }

    if (base === "timeout") {
      const nextIndex = skipOptions(tokens, 1, TIMEOUT_VALUE_OPTS, HELP_VERSION_OPTS);
      if (nextIndex === null) return { tokens: [], hasBoundedTimeout };
      if (isPositiveTimeoutDuration(tokens[nextIndex]?.value)) hasBoundedTimeout = true;
      tokens = tokens.slice(nextIndex + 1);
      continue;
    }

    if (base === "command") {
      let i = 1;
      while (i < tokens.length) {
        const arg = tokens[i]!.value;
        if (arg === "--") {
          i += 1;
          break;
        }
        if (
          arg.startsWith("-") &&
          !arg.startsWith("--") &&
          (arg.includes("v") || arg.includes("V"))
        ) {
          return { tokens: [], hasBoundedTimeout };
        }
        if (arg.startsWith("-")) {
          i += 1;
          continue;
        }
        break;
      }
      tokens = tokens.slice(i);
      continue;
    }

    if (base === "devbox" && tokens[1]?.value === "run") {
      const nextIndex = skipOptions(tokens, 2, undefined, new Set(["-h", "--help"]));
      if (nextIndex === null) return { tokens: [], hasBoundedTimeout };
      tokens = tokens.slice(nextIndex);
      continue;
    }

    const spec = WRAPPER_SPECS[base];
    if (spec !== undefined) {
      const nextIndex = skipOptions(tokens, 1, spec.valueOpts, spec.abortOpts);
      if (nextIndex === null) return { tokens: [], hasBoundedTimeout };
      tokens = tokens.slice(nextIndex);
      continue;
    }

    break;
  }

  return { tokens, hasBoundedTimeout };
}

function parseShellInvocation(args: ReadonlyArray<ShellToken>): {
  readonly script?: string;
  readonly hasStdinFlag: boolean;
  readonly firstPositionalIndex: number;
} {
  let hasC = false;
  let hasStdinFlag = false;
  let i = 0;

  while (i < args.length) {
    const arg = args[i]!.value;
    if (arg === "--" || arg === "-") {
      i += 1;
      break;
    }
    if (arg === "--rcfile" || arg === "--init-file") {
      i += 2;
      continue;
    }
    if (arg.startsWith("--")) {
      i += 1;
      continue;
    }
    if ((arg.startsWith("-") || arg.startsWith("+")) && arg.length > 1) {
      const flags = arg.slice(1);
      if (arg.startsWith("-")) {
        if (flags.includes("c")) hasC = true;
        if (flags.includes("s")) hasStdinFlag = true;
      }
      // `-o pipefail`, `-euo pipefail`, `+o errexit`, `-O globstar` each take the next arg.
      i += flags.includes("o") || flags.includes("O") ? 2 : 1;
      continue;
    }
    break;
  }

  return {
    ...(hasC && i < args.length ? { script: args[i]!.value } : {}),
    hasStdinFlag,
    firstPositionalIndex: i,
  };
}

function hasWatcherToken(base: string, tokens: ReadonlyArray<ShellToken>): boolean {
  if (base === "watch") return true;
  const allowBareWatch = !NON_CHECK_EXEC_CMDS.has(base);
  for (let i = 1; i < tokens.length; i += 1) {
    const token = tokens[i]!;
    if (token.quoted) continue;
    const val = token.value;
    if (
      val === "--watch" ||
      val === "--watch=true" ||
      val === "--serve" ||
      val === "--serve=true"
    ) {
      return true;
    }
    if (allowBareWatch && val === "watch") return true;
  }
  return false;
}

function pythonModuleInvocation(
  args: ReadonlyArray<ShellToken>,
): { readonly name: string; readonly rest: ReadonlyArray<ShellToken> } | undefined {
  let i = 0;
  while (i < args.length) {
    const arg = args[i]!.value;
    if (arg === "-m") {
      const name = args[i + 1]?.value;
      return name === undefined ? undefined : { name, rest: args.slice(i + 2) };
    }
    if (PYTHON_VALUE_OPTS.has(arg)) {
      i += 2;
      continue;
    }
    if (arg === "-c" || arg === "--") return undefined;
    if (arg.startsWith("-")) {
      i += 1;
      continue;
    }
    return undefined;
  }
  return undefined;
}

function classifyDirectCommand(
  tokens: ReadonlyArray<ShellToken>,
  depth: number,
  inTimeout: boolean,
): { readonly isCheck: boolean; readonly isDaemon: boolean } {
  if (tokens.length === 0) return { isCheck: false, isDaemon: false };
  const rawCmd = tokens[0]!.value;
  const base = basename(rawCmd);
  const args = tokens.slice(1);

  if (TEXT_ONLY_CMDS.has(base)) return { isCheck: false, isDaemon: false };

  if (PKG_RUNNERS.has(base)) {
    let i = skipOptions(tokens, 1, PKG_VALUE_OPTS) ?? tokens.length;
    if (i >= tokens.length) return { isCheck: false, isDaemon: false };
    const sub = tokens[i]!.value;
    if (sub === "run" || sub === "exec" || sub === "dlx") {
      i = skipOptions(tokens, i + 1, PKG_VALUE_OPTS) ?? tokens.length;
      if (i >= tokens.length) return { isCheck: false, isDaemon: false };
    }
    const target = tokens[i]!.value;
    if (target === "dev") return { isCheck: false, isDaemon: true };
    if (PKG_CHECK_SUBCOMMAND.test(target)) return { isCheck: true, isDaemon: false };
    if (depth < MAX_SHELL_DEPTH) {
      return classifyDirectCommand(tokens.slice(i), depth + 1, inTimeout);
    }
    return { isCheck: false, isDaemon: false };
  }

  if (base === "npx" || base === "bunx") {
    const i = skipOptions(tokens, 1, NPX_VALUE_OPTS) ?? tokens.length;
    return i < tokens.length && depth < MAX_SHELL_DEPTH
      ? classifyDirectCommand(tokens.slice(i), depth + 1, inTimeout)
      : { isCheck: false, isDaemon: false };
  }

  if (base === "uv") {
    const subIndex = skipOptions(tokens, 1, UV_VALUE_OPTS) ?? tokens.length;
    const sub = tokens[subIndex]?.value;
    if (sub === "run") {
      const i = skipOptions(tokens, subIndex + 1, UV_VALUE_OPTS) ?? tokens.length;
      return i < tokens.length && depth < MAX_SHELL_DEPTH
        ? classifyDirectCommand(tokens.slice(i), depth + 1, inTimeout)
        : { isCheck: false, isDaemon: false };
    }
    if (sub === "tool" && tokens[subIndex + 1]?.value === "run") {
      const i = skipOptions(tokens, subIndex + 2, UV_VALUE_OPTS) ?? tokens.length;
      return i < tokens.length && depth < MAX_SHELL_DEPTH
        ? classifyDirectCommand(tokens.slice(i), depth + 1, inTimeout)
        : { isCheck: false, isDaemon: false };
    }
    return { isCheck: sub !== undefined && PKG_CHECK_SUBCOMMAND.test(sub), isDaemon: false };
  }

  if (base === "uvx") {
    const i = skipOptions(tokens, 1, UVX_VALUE_OPTS) ?? tokens.length;
    return i < tokens.length && depth < MAX_SHELL_DEPTH
      ? classifyDirectCommand(tokens.slice(i), depth + 1, inTimeout)
      : { isCheck: false, isDaemon: false };
  }

  if (base === "poetry" && args[0]?.value === "run" && depth < MAX_SHELL_DEPTH) {
    return classifyDirectCommand(tokens.slice(2), depth + 1, inTimeout);
  }

  // Daemons
  if (base === "tail") {
    if (inTimeout) return { isCheck: false, isDaemon: false };
    let following = false;
    let hasPid = false;
    for (const arg of args) {
      if (arg.value === "--") break;
      if (arg.value === "--pid" || arg.value.startsWith("--pid=")) {
        hasPid = true;
      } else if (
        arg.value === "--follow" ||
        arg.value.startsWith("--follow=") ||
        /^-[A-Za-z]*[fF][A-Za-z]*$/.test(arg.value)
      ) {
        following = true;
      }
    }
    return { isCheck: false, isDaemon: following && !hasPid };
  }
  if (DAEMON_BINS.has(base)) return { isCheck: false, isDaemon: true };
  if (base === "tailscale" && args[0]?.value === "serve") return { isCheck: false, isDaemon: true };
  if (FRAMEWORK_DEV_BINS.has(base) && args[0]?.value === "dev") {
    return { isCheck: false, isDaemon: true };
  }
  if (base === "vite") {
    const firstArg = args[0]?.value;
    if (firstArg === "build") return { isCheck: true, isDaemon: false };
    if (
      firstArg === "-h" ||
      firstArg === "--help" ||
      firstArg === "-v" ||
      firstArg === "--version"
    ) {
      return { isCheck: false, isDaemon: false };
    }
    return { isCheck: false, isDaemon: true };
  }
  if (base === "docker") {
    let subIndex = 1;
    if (tokens[subIndex]?.value === "compose") {
      subIndex = skipOptions(tokens, subIndex + 1, DOCKER_COMPOSE_VALUE_OPTS) ?? tokens.length;
    }
    const sub = tokens[subIndex]?.value;
    if (sub === "build" || (sub === "buildx" && tokens[subIndex + 1]?.value === "build")) {
      return { isCheck: true, isDaemon: false };
    }
    if (sub === "up") {
      let detached = false;
      for (const arg of tokens.slice(subIndex + 1)) {
        if (arg.value === "--") break;
        if (
          arg.value === "-d" ||
          arg.value === "--detach" ||
          arg.value === "--wait" ||
          /^-[A-Za-z]*d[A-Za-z]*$/.test(arg.value)
        ) {
          detached = true;
          break;
        }
      }
      return { isCheck: false, isDaemon: !detached };
    }
  }
  if (PYTHON_BIN.test(base)) {
    const mod = pythonModuleInvocation(args);
    if (mod !== undefined) {
      if (PYTHON_DAEMON_MODULES.has(mod.name)) return { isCheck: false, isDaemon: true };
      if (PYTHON_CHECK_MODULES.has(mod.name)) return { isCheck: true, isDaemon: false };
      if (mod.name === "playwright" && mod.rest[0]?.value === "test") {
        return { isCheck: true, isDaemon: false };
      }
      if (mod.name === "ty" && mod.rest[0]?.value === "check") {
        return { isCheck: true, isDaemon: false };
      }
    }
    return { isCheck: false, isDaemon: false };
  }

  // Checks, builds, proofs, devbox job, heavy
  if (DIRECT_CHECKS.has(base) || CHECK_SCRIPT_NAME.test(base) || DEV_SCRIPT_PATH.test(rawCmd)) {
    return { isCheck: true, isDaemon: false };
  }
  if (base === "playwright" && args[0]?.value === "test") return { isCheck: true, isDaemon: false };
  if (base === "ty" && args[0]?.value === "check") return { isCheck: true, isDaemon: false };
  if (PROOF_PREPARE_TOOL.test(base) && args[0]?.value === "prepare") {
    return { isCheck: true, isDaemon: false };
  }
  if (base === "cargo") {
    const sub = args[0]?.value.startsWith("+") ? args[1]?.value : args[0]?.value;
    if (sub !== undefined && CARGO_CHECKS.has(sub)) return { isCheck: true, isDaemon: false };
  }
  if (base === "go" && args[0] !== undefined && GO_CHECKS.has(args[0].value)) {
    return { isCheck: true, isDaemon: false };
  }
  if (base === "devbox" && args[0]?.value === "job") {
    const next = args[1]?.value;
    return { isCheck: next !== undefined && !DEVBOX_JOB_META.has(next), isDaemon: false };
  }
  if (base === "heavy") {
    const nextIndex = skipOptions(tokens, 1, new Set(["--mem"]), new Set(["-h", "--help"]));
    return { isCheck: nextIndex !== null && nextIndex < tokens.length, isDaemon: false };
  }

  if (!NON_CHECK_EXEC_CMDS.has(base)) {
    const unquoted = tokens
      .filter((token) => !token.quoted)
      .map((token) => token.value)
      .join(" ");
    if (RUNS_CHECKS_FALLBACK.test(unquoted)) return { isCheck: true, isDaemon: false };
  }

  return { isCheck: false, isDaemon: false };
}

function analyzeTokens(
  rawTokens: ReadonlyArray<ShellToken>,
  depth: number,
  inTimeout: boolean,
): CommandAnalysis {
  let start = 0;
  let hasLoopKeyword = false;
  while (start < rawTokens.length) {
    const token = rawTokens[start]!;
    if (!token.quoted && CONTROL_KEYWORDS.has(token.value)) {
      if (token.value === "while" || token.value === "until") hasLoopKeyword = true;
      start += 1;
      continue;
    }
    break;
  }

  const { tokens, hasBoundedTimeout, envSplitScript } = unwrapCommandWrappers(
    rawTokens.slice(start),
  );
  const boundedTimeout = inTimeout || hasBoundedTimeout;

  if (envSplitScript !== undefined) {
    if (depth >= MAX_SHELL_DEPTH) return { ...EMPTY_ANALYSIS, hasLoopKeyword };
    const inner = analyzeScript(envSplitScript, depth + 1, boundedTimeout);
    return { ...inner, hasLoopKeyword: hasLoopKeyword || inner.hasLoopKeyword };
  }
  if (tokens.length === 0) return { ...EMPTY_ANALYSIS, hasLoopKeyword };

  const base = basename(tokens[0]!.value);
  if (TEXT_ONLY_CMDS.has(base)) return { ...EMPTY_ANALYSIS, hasLoopKeyword };
  if (base === "sleep") {
    return { ...EMPTY_ANALYSIS, hasLoopKeyword, hasSleep: true };
  }

  if (SHELL_NAMES.has(base)) {
    const invocation = parseShellInvocation(tokens.slice(1));
    if (invocation.script !== undefined) {
      if (depth >= MAX_SHELL_DEPTH) return { ...EMPTY_ANALYSIS, hasLoopKeyword };
      const inner = analyzeScript(invocation.script, depth + 1, boundedTimeout);
      return {
        hasCheck: inner.hasCheck || (boundedTimeout && inner.hasLoopKeyword && inner.hasSleep),
        hasWatcher: inner.hasWatcher,
        hasForegroundDaemon: inner.hasForegroundDaemon,
        hasBackgroundDaemon: inner.hasBackgroundDaemon,
        hasLoopKeyword: hasLoopKeyword || inner.hasLoopKeyword,
        hasSleep: inner.hasSleep,
      };
    }
    if (
      !invocation.hasStdinFlag &&
      invocation.firstPositionalIndex < tokens.length - 1 &&
      depth < MAX_SHELL_DEPTH
    ) {
      const inner = analyzeTokens(
        tokens.slice(1 + invocation.firstPositionalIndex),
        depth + 1,
        boundedTimeout,
      );
      return { ...inner, hasLoopKeyword: hasLoopKeyword || inner.hasLoopKeyword };
    }
    return { ...EMPTY_ANALYSIS, hasLoopKeyword };
  }

  const watcher = hasWatcherToken(base, tokens);
  const { isCheck, isDaemon } = classifyDirectCommand(tokens, depth, boundedTimeout);
  return {
    hasCheck: isCheck,
    hasWatcher: watcher,
    hasForegroundDaemon: isDaemon,
    hasBackgroundDaemon: false,
    hasLoopKeyword,
    hasSleep: false,
  };
}

function analyzeScript(script: string, depth: number, inTimeout: boolean): CommandAnalysis {
  let hasCheck = false;
  let hasWatcher = false;
  let hasForegroundDaemon = false;
  let hasBackgroundDaemon = false;
  let hasLoopKeyword = false;
  let hasSleep = false;

  for (const segment of splitShellSegments(stripHeredocs(script))) {
    const tokens = tokenizeSegment(segment.text);
    if (tokens.length === 0) continue;
    const result = analyzeTokens(tokens, depth, inTimeout);
    hasCheck ||= result.hasCheck;
    hasWatcher ||= result.hasWatcher;
    if (segment.backgrounded) {
      hasBackgroundDaemon ||= result.hasForegroundDaemon || result.hasBackgroundDaemon;
    } else {
      hasForegroundDaemon ||= result.hasForegroundDaemon;
      hasBackgroundDaemon ||= result.hasBackgroundDaemon;
    }
    hasLoopKeyword ||= result.hasLoopKeyword;
    hasSleep ||= result.hasSleep;
  }

  if (inTimeout && hasLoopKeyword && hasSleep) hasCheck = true;

  return {
    hasCheck,
    hasWatcher,
    hasForegroundDaemon,
    hasBackgroundDaemon,
    hasLoopKeyword,
    hasSleep,
  };
}

export const isNonDaemonBackgroundTask = (task: OrchestrationV2PendingBackgroundTask): boolean => {
  if (task.kind === "subagent") return false;
  if (task.kind === "monitor") return true;
  if (task.command === undefined) return true;
  const analysis = analyzeScript(task.command, 0, false);
  if (analysis.hasWatcher || analysis.hasForegroundDaemon) return false;
  return !analysis.hasBackgroundDaemon || analysis.hasCheck;
};

export const awaitsOnItsOwn = (task: OrchestrationV2PendingBackgroundTask): boolean => {
  if (task.kind === "monitor") return true;
  if (task.kind !== "command" || task.command === undefined) return false;
  const analysis = analyzeScript(task.command, 0, false);
  return !analysis.hasWatcher && !analysis.hasForegroundDaemon && analysis.hasCheck;
};
