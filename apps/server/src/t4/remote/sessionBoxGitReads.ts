/**
 * t4 fork (AI-854): git of a Session Box runs in places of that box, and a refresh sends the reads it
 * will need in one trip. Those are the ones the folder's last refresh of that kind used, so the git
 * code knows nothing of it and a wrong guess costs one more trip. See docs/t4/DESIGN.md.
 */
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";

import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";

/** The box that holds a folder, or null for a folder on this machine. */
export const sessionBoxOfFolder = Effect.fnUntraced(function* (cwd: string) {
  const boxes = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
  if (Option.isNone(boxes)) return null;
  const box = yield* boxes.value.getBoxForPath(cwd);
  return box !== null && box.state !== "terminated" ? { boxes: boxes.value, box } : null;
});

/** This machine's disk says nothing about such a folder. */
export const isOnSessionBox = (cwd: string) =>
  Effect.map(sessionBoxOfFolder(cwd), (folder) => folder !== null);

const FOREGROUND_PLACES = 4;
const BACKGROUND_PLACES = 2;

interface Places {
  readonly foreground: Semaphore.Semaphore;
  readonly background: Semaphore.Semaphore;
  users: number;
}
const placesByBox = new Map<string, Places>();

/** Runs git of a box in one of that box's places. Its background reads never take them all. */
export const inSessionBoxPlace = <A, E, R>(
  boxId: string,
  isBackground: boolean,
  effect: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> =>
  Effect.acquireUseRelease(
    Effect.sync(() => {
      const places = placesByBox.get(boxId) ?? {
        foreground: Semaphore.makeUnsafe(FOREGROUND_PLACES),
        background: Semaphore.makeUnsafe(BACKGROUND_PLACES),
        users: 0,
      };
      places.users += 1;
      placesByBox.set(boxId, places);
      return places;
    }),
    (places) => (isBackground ? places.background : places.foreground).withPermit(effect),
    (places) =>
      Effect.sync(() => {
        places.users -= 1;
        if (places.users === 0) placesByBox.delete(boxId);
      }),
  );

export interface SessionBoxGitRead {
  readonly args: ReadonlyArray<string>;
  readonly env: Readonly<Record<string, string>>;
}

export interface SessionBoxGitAnswer {
  readonly exitCode: number;
  readonly stdout: Uint8Array;
  readonly stderr: Uint8Array;
}

type AskSessionBox = (
  reads: ReadonlyArray<SessionBoxGitRead>,
) => Effect.Effect<ReadonlyArray<SessionBoxGitAnswer | null> | null>;

export interface SessionBoxGitRefresh {
  readonly cwd: string;
  /**
   * The answer to a read from a trip this refresh made, now or for an earlier read. Null when the
   * caller has to run the command itself. Each answer serves one read: code that reads the branch
   * again wants to see whether it moved.
   */
  readonly answer: (
    read: SessionBoxGitRead,
    ask: AskSessionBox,
  ) => Effect.Effect<SessionBoxGitAnswer | null>;
  /** From here on only newer answers count, as after a command that may have changed something. */
  readonly forget: () => void;
}

/** The refresh a git command belongs to. */
export const CurrentSessionBoxGitRefresh = Context.Reference<SessionBoxGitRefresh | null>(
  "t3/t4/CurrentSessionBoxGitRefresh",
  { defaultValue: () => null },
);

/** Since the answer came. Code that waited, say for GitHub, wants to know how things are now. */
const ANSWER_MAX_AGE_MS = 5_000;
// Together well below the 128 KiB Linux allows for one argument.
const MAX_READS = 48;
const MAX_READ_CHARS = 2_000;
const MAX_REMEMBERED_REFRESHES = 1_024;

interface PlannedRead {
  readonly key: string;
  readonly read: SessionBoxGitRead;
  /** Counts the `forget`s before it: reads on both sides of one never share a trip. */
  readonly phase: number;
}

interface HeldAnswer {
  readonly reply: Deferred.Deferred<SessionBoxGitAnswer | null>;
  /** Without an end while the trip is under way, however slow the box is. */
  freshUntilMs: number;
}

interface RememberedRefresh {
  readonly branch: string | null;
  readonly reads: ReadonlyArray<PlannedRead>;
}

const readKey = (read: SessionBoxGitRead) => JSON.stringify([read.args, read.env]);

/** A read of one certain commit is of no use to another folder. */
const COMMIT_ID = /[\da-f]{40}/;

const escapeRegExp = (text: string) => text.replace(/[\\^$.*+?()[\]{}|/-]/g, "\\$&");

/** The reads another branch needs: its name as a whole ref, or as the branch of a config key. */
const readsForBranch = (remembered: RememberedRefresh, branch: string | null) => {
  if (remembered.branch === null || branch === null || remembered.branch === branch) {
    return remembered.reads;
  }
  const name = new RegExp(`(^|[/.])${escapeRegExp(remembered.branch)}(?=$|[@.])`, "g");
  return remembered.reads.map(({ read, phase }): PlannedRead => {
    const renamed = {
      ...read,
      args: read.args.map((arg) => arg.replace(name, (_, before: string) => before + branch)),
    };
    return { key: readKey(renamed), read: renamed, phase };
  });
};

/** `plans` in order: what this folder used last, then what its project needs in other situations. */
const makeRefresh = (cwd: string, plans: ReadonlyArray<ReadonlyArray<PlannedRead>>) => {
  const used = new Map<string, PlannedRead>();
  const answers = new Map<string, HeldAnswer>();
  let phase = 0;
  let open = true;
  let boxAnswers = true;

  const answer: SessionBoxGitRefresh["answer"] = Effect.fnUntraced(function* (read, ask) {
    const now = yield* Clock.currentTimeMillis;
    if (!open) return null;
    const key = readKey(read);
    const held = answers.get(key);
    answers.delete(key);
    if (!used.has(key)) used.set(key, { key, read, phase });
    if (!boxAnswers) return null;
    if (held !== undefined && now <= held.freshUntilMs) return yield* Deferred.await(held.reply);
    const isThisRead = (candidate: PlannedRead) => candidate.key === key;
    const plan = plans.find((candidates) => candidates.some(isThisRead)) ?? [];
    const position = plan.findIndex(isThisRead);
    const next = plan
      .slice(position + 1)
      .filter(
        (candidate) =>
          candidate.phase === plan[position]!.phase &&
          !used.has(candidate.key) &&
          now > (answers.get(candidate.key)?.freshUntilMs ?? -Infinity),
      );
    if (next.length === 0) return null;
    const asked = next.map((candidate) => {
      const entry: HeldAnswer = { reply: Deferred.makeUnsafe(), freshUntilMs: Infinity };
      answers.set(candidate.key, entry);
      return entry;
    });
    const got = yield* ask([read, ...next.map((candidate) => candidate.read)]).pipe(
      Effect.onExit((exit) =>
        Effect.map(Clock.currentTimeMillis, (arrivedAtMs) => {
          const values = Exit.isSuccess(exit) ? exit.value : null;
          // A box that did not answer is asked command by command, each with its own time limit.
          if (values === null) boxAnswers = false;
          asked.forEach((entry, index) => {
            entry.freshUntilMs = arrivedAtMs + ANSWER_MAX_AGE_MS;
            Deferred.doneUnsafe(entry.reply, Exit.succeed(values?.[index + 1] ?? null));
          });
        }),
      ),
    );
    return got?.[0] ?? null;
  });

  return {
    refresh: {
      cwd,
      answer,
      forget: () => {
        phase += 1;
        answers.clear();
      },
    } satisfies SessionBoxGitRefresh,
    /** Ends it: a fiber it left behind gets no more answers. Returns the reads it used. */
    close: () => {
      open = false;
      answers.clear();
      return [...used.values()];
    },
  };
};

export const makeSessionBoxGitRefreshes = () => {
  const remembered = new Map<string, RememberedRefresh>();
  const remember = (key: string, refresh: RememberedRefresh) => {
    remembered.delete(key);
    remembered.set(key, refresh);
    if (remembered.size <= MAX_REMEMBERED_REFRESHES) return;
    const oldest = remembered.keys().next().value;
    if (oldest !== undefined) remembered.delete(oldest);
  };

  /** Runs one refresh of a folder on a box. `kind` names the code that refreshes. */
  return <A, E, R>(
    input: {
      readonly cwd: string;
      readonly kind: string;
      readonly projectId: string;
      readonly branch: () => string | null;
    },
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E, R> =>
    Effect.suspend(() => {
      const own = `${input.kind}\0${input.cwd}`;
      const shared = `${input.kind}\0\0${input.projectId}`;
      const planFrom = (key: string) => {
        const last = remembered.get(key);
        return last === undefined ? [] : readsForBranch(last, input.branch());
      };
      const { refresh, close } = makeRefresh(input.cwd, [planFrom(own), planFrom(shared)]);
      return effect.pipe(
        Effect.provideService(CurrentSessionBoxGitRefresh, refresh),
        Effect.onExit((exit) =>
          Effect.sync(() => {
            const reads = close().slice(0, MAX_READS);
            if (Exit.isFailure(exit) || reads.length === 0) return;
            const branch = input.branch();
            remember(own, { branch, reads });
            // A branch without an upstream, say, needs other reads than one with an open pull
            // request. Together they serve a new folder, and one whose situation changed.
            const keys = new Set(reads.map((read) => read.key));
            remember(shared, {
              branch,
              reads: [...reads, ...planFrom(shared).filter((read) => !keys.has(read.key))]
                .filter(({ key }) => !COMMIT_ID.test(key))
                .slice(0, MAX_READS),
            });
          }),
        ),
      );
    });
};

const READ_COMMANDS = new Set([
  "diff-index",
  "for-each-ref",
  "ls-files",
  "ls-tree",
  "merge-base",
  "rev-list",
  "rev-parse",
  "show-ref",
  "status",
]);
const CONFIG_READS = new Set(["--get", "--get-all", "--get-regexp", "--list", "-l"]);

/** Whether a git command only reads and is small enough to share a trip. */
export const isSharedSessionBoxRead = (read: SessionBoxGitRead) => {
  let at = 0;
  while (read.args[at] === "-c") at += 2;
  const command = read.args[at];
  const rest = read.args.slice(at + 1);
  const reads =
    command === undefined
      ? false
      : READ_COMMANDS.has(command) ||
        (command === "config" && rest.some((arg) => CONFIG_READS.has(arg))) ||
        (command === "symbolic-ref" &&
          rest.every((arg) => arg === "--quiet" || arg === "--short" || arg === "HEAD")) ||
        (command === "remote" && (rest.length === 0 || rest[0] === "get-url"));
  return (
    reads &&
    // Made for one comparison, so the next refresh must not ask for it again.
    read.env["GIT_INDEX_FILE"] === undefined &&
    readKey(read).length <= MAX_READ_CHARS &&
    !read.args.some((arg) => arg.includes("\0"))
  );
};

/** A longer output goes its usual way, with the limits of its own command. */
const MAX_ANSWER_BYTES = 1024 * 1024;
const READ_LANES = 4;
const TRIP_TIMEOUT_MS = 30_000;

export const shellQuote = (text: string) => `'${text.replaceAll("'", `'\\''`)}'`;

/** One script, and the environment that all of its commands have in common. */
const makeTrip = (reads: ReadonlyArray<SessionBoxGitRead>) => {
  const env = Object.fromEntries(
    Object.entries(reads[0]?.env ?? {}).filter(([name, value]) =>
      reads.every((read) => read.env[name] === value),
    ),
  );
  const run = (read: SessionBoxGitRead, index: number) => {
    const own = Object.entries(read.env).filter(([name]) => env[name] === undefined);
    return [
      `r ${index}`,
      ...(own.length === 0 ? [] : ["env", ...own.map(([name, value]) => `${name}=${value}`)]).map(
        shellQuote,
      ),
      "git",
      ...read.args.map(shellQuote),
    ].join(" ");
  };
  const lanes = Array.from({ length: READ_LANES }, (_, lane) =>
    reads.flatMap((read, index) => (index % READ_LANES === lane ? [run(read, index)] : [])),
  ).filter((lane) => lane.length > 0);
  const script = `d=$(mktemp -d) || exit 1
trap 'rm -rf "$d"' EXIT
trap 'exit 143' HUP INT TERM
r() { n=$1; shift; "$@" >"$d/$n.o" 2>"$d/$n.e" </dev/null; echo $? >"$d/$n.c"; }
${lanes.map((lane) => `(\n${lane.join("\n")}\n) &`).join("\n")}
wait
i=0
while [ "$i" -lt ${reads.length} ]; do
  o=$(wc -c <"$d/$i.o"); e=$(wc -c <"$d/$i.e")
  if [ $((o + e)) -gt ${MAX_ANSWER_BYTES} ]; then echo "- 0 0"; else
    echo "$(cat "$d/$i.c") $((o)) $((e))"
    cat "$d/$i.o" "$d/$i.e"
  fi
  i=$((i + 1))
done
`;
  return { env, script };
};

/** Answers framed as `code outBytes errBytes` and a line end, or `- 0 0` for one that is too long. */
export const parseFramedAnswers = (output: Buffer, count: number) => {
  const answers: Array<SessionBoxGitAnswer | null> = [];
  let at = 0;
  while (answers.length < count) {
    const lineEnd = output.indexOf(10, at);
    if (lineEnd === -1) return null;
    const line = output.toString("latin1", at, lineEnd);
    const header = /^(\d+|-) (\d+) (\d+)$/.exec(line);
    if (header === null) return null;
    const stdoutEnd = lineEnd + 1 + Number(header[2]);
    const stderrEnd = stdoutEnd + Number(header[3]);
    if (stderrEnd > output.length) return null;
    answers.push(
      header[1] === "-"
        ? null
        : {
            exitCode: Number(header[1]),
            stdout: output.subarray(lineEnd + 1, stdoutEnd),
            stderr: output.subarray(stdoutEnd, stderrEnd),
          },
    );
    at = stderrEnd;
  }
  return answers;
};

/**
 * Runs the reads on a running box in one trip, four at a time. Never starts a box and never counts
 * as activity. Null when the box gave no complete answer.
 */
export const readFromSessionBox = (
  boxes: T4SessionBoxManager.T4SessionBoxManager["Service"],
  input: {
    readonly boxId: string;
    readonly cwd: string;
    readonly reads: ReadonlyArray<SessionBoxGitRead>;
  },
) =>
  Effect.suspend(() => {
    const chunks: Array<Uint8Array> = [];
    const { env, script } = makeTrip(input.reads);
    return boxes
      .runCommand(input.boxId, {
        command: "sh",
        args: ["-c", script],
        cwd: input.cwd,
        env,
        cgroup: "work",
        timeoutMs: TRIP_TIMEOUT_MS,
        // Collected as bytes here: a file name need not be UTF-8.
        onStdoutChunk: (chunk) => chunks.push(chunk),
        maxOutputBytes: 1,
        wakeIfStopped: false,
        touchActivity: false,
      })
      .pipe(
        Effect.map((result) =>
          result === null || result.timedOut || result.code !== 0
            ? null
            : parseFramedAnswers(Buffer.concat(chunks), input.reads.length),
        ),
        Effect.orElseSucceed(() => null),
      );
  }).pipe(
    (trip) => inSessionBoxPlace(input.boxId, true, trip),
    Effect.withSpan("SessionBoxGitReads.trip", {
      kind: "client",
      attributes: { "git.cwd": input.cwd, "git.reads": input.reads.length },
    }),
  );
