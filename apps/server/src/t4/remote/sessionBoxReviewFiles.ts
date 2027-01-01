/**
 * t4 fork (AI-855): the steps between git commands that read a review's files, for a folder on a
 * Session Box. On this machine's disk every new file there looked deleted and was left out.
 * A shell script because a box holds no T3 code for this, and one call costs less than each step.
 */
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  inSessionBoxPlace,
  parseFramedAnswers,
  type SessionBoxGitAnswer,
  shellQuote,
} from "./sessionBoxGitReads.ts";
import type * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

export class SessionBoxReviewError extends Schema.TaggedError<SessionBoxReviewError>()(
  "SessionBoxReviewError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}

export interface SessionBoxFolder {
  readonly boxes: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly box: T4SessionBoxRow;
  readonly cwd: string;
  /** A background read never starts a box and never counts as activity. */
  readonly isBackground: boolean;
}

const SCRIPT_TIMEOUT_MS = 60_000;

export const runSessionBoxScript = Effect.fnUntraced(function* (
  folder: SessionBoxFolder,
  input: {
    readonly script: string;
    readonly env?: Readonly<Record<string, string>>;
    readonly stdin?: string;
    /** A step between git commands: the box runs already, and a lost connection must not repeat it. */
    readonly once?: boolean;
  },
) {
  const chunks: Array<Uint8Array> = [];
  const result = yield* folder.boxes
    .runCommand(folder.box.boxId, {
      command: "bash",
      args: ["-c", input.script],
      cwd: folder.cwd,
      env: { ...input.env },
      cgroup: "work",
      stdin: input.stdin ?? "",
      timeoutMs: SCRIPT_TIMEOUT_MS,
      // Collected as bytes here: file contents and names need not be UTF-8.
      onStdoutChunk: (chunk) => chunks.push(chunk),
      maxOutputBytes: 1,
      wakeIfStopped: !folder.isBackground && input.once !== true,
      touchActivity: !folder.isBackground,
      // An interrupted step ends before the steps that undo it, such as removing git's lock.
      ...(input.once ? { stopGraceMs: 5_000 } : {}),
    })
    .pipe(
      Effect.mapError(
        (cause) => new SessionBoxReviewError({ message: "The Session Box did not answer.", cause }),
      ),
      (run) => inSessionBoxPlace(folder.box.boxId, folder.isBackground, run),
    );
  if (result === null || result.timedOut) {
    return yield* new SessionBoxReviewError({ message: "The Session Box did not answer." });
  }
  return { code: result.code, stdout: Buffer.concat(chunks) };
});

const MAX_COMPARISON_BYTES = 16 * 1024 * 1024;

/**
 * Makes the temporary index that holds new files, on the box, as `prepareReviewIndex` does here.
 * With `compare`, git runs once against it in the same call.
 */
export const prepareSessionBoxReviewIndex = Effect.fn("SessionBoxReview.prepareIndex")(function* (
  folder: SessionBoxFolder,
  input: {
    readonly env: Readonly<Record<string, string>>;
    readonly untrackedPaths: ReadonlyArray<string>;
    readonly maxBytes: number;
    readonly allowPartial: boolean;
    readonly indexPath: string | undefined;
    readonly isolated: boolean;
    readonly gitConfigArgs: ReadonlyArray<string>;
    readonly compare: ReadonlyArray<string> | undefined;
  },
) {
  const git = ["git", ...input.gitConfigArgs.map(shellQuote)].join(" ");
  const tempIndex = `${git} -c core.splitIndex=false -c splitIndex.sharedIndexExpire=never`;
  const script = `t=\${TMPDIR:-/tmp}
find "$t" -maxdepth 1 -name 't3code-review-index-*' -mmin +10 -exec rm -rf {} + 2>/dev/null
d=$(mktemp -d "$t/t3code-review-index-XXXXXX") || exit 1
end() { rm -rf "$d"; [ "$1" = 0 ] && echo "$2"; exit "$1"; }
trap 'end 143' HUP INT TERM
declare -A deleted
${
  input.isolated
    ? ""
    : `while IFS= read -r -d '' f; do deleted["/$f"]=1; done < <(${git} diff --cached --no-renames --name-only --diff-filter=D -z HEAD -- 2>/dev/null)`
}
while IFS= read -r -d '' f; do
  [ -n "\${deleted["/$f"]-}" ] && continue
  case $f in */)
    git -C "./$f" rev-parse --verify --quiet HEAD >/dev/null 2>&1 </dev/null
    [ $? = 1 ] && continue ;;
  esac
  printf './%s\\0' "$f"
done >"$d/listed"
xargs -0 -r stat --printf '%s %n\\0' -- <"$d/listed" >"$d/sizes" 2>/dev/null
case $? in 0|123) ;; *) end 1 ;; esac
LC_ALL=C sort -z -n -s -k1,1 "$d/sizes" >"$d/sorted" || end 1
bytes=0 omitted=0
while IFS= read -r -d '' f; do
  bytes=$((bytes + \${f%% *}))
  [ "$bytes" -gt ${input.maxBytes} ] && { omitted=1; break; }
  f=\${f#* }
  printf '%s\\0' "\${f#./}"
done <"$d/sorted" >"$d/add"
[ -s "$d/add" ] || end 0 "none $omitted"
${input.allowPartial ? "" : `[ "$omitted" = 1 ] && end 0 "none 1"`}
i=${input.indexPath === undefined ? "$(git rev-parse --git-path index)" : shellQuote(input.indexPath)}
export GIT_INDEX_FILE="$d/index"
${
  input.isolated
    ? ""
    : `if [ -e "$i" ]; then
  cp "$i" "$d/index" && touch -d "@$(stat -c %Y "$i")" "$d/index" || end 1
else
  ${git} read-tree --empty || end 1
fi
${tempIndex} update-index --no-split-index || end 1`
}
${tempIndex} -c core.preloadIndex=false --literal-pathspecs add --sparse --intent-to-add --pathspec-from-file="$d/add" --pathspec-file-nul >/dev/null 2>&1 || end 0 changed
echo "index $omitted $d"
${
  input.compare === undefined
    ? ""
    : `git ${input.compare.map(shellQuote).join(" ")} >"$d/o" 2>"$d/e" </dev/null
c=$?
o=$(wc -c <"$d/o") e=$(wc -c <"$d/e")
if [ $((o + e)) -gt ${MAX_COMPARISON_BYTES} ]; then echo "- 0 0"; else
  echo "$c $((o)) $((e))"
  cat "$d/o" "$d/e" || end 1
  [ "$c" = 0 ] && rm -rf "$d"
fi`
}
exit 0
`;
  const result = yield* runSessionBoxScript(folder, {
    script,
    env: input.env,
    stdin: input.untrackedPaths.map((path) => `${path}\0`).join(""),
  });
  const lineEnd = result.stdout.indexOf(10);
  const header = /^(?:(changed)|none ([01])|index ([01]) (.+))$/.exec(
    result.stdout.toString("utf8", 0, Math.max(0, lineEnd)),
  );
  // Never taken for "no new files": that is how they went missing.
  if (result.code !== 0 || header === null) {
    return yield* new SessionBoxReviewError({
      message: "Could not prepare the new files for review on the Session Box.",
    });
  }
  if (header[1] !== undefined) return { changed: true } as const;
  if (header[2] !== undefined) {
    return { changed: false, indexFile: undefined, omitted: header[2] === "1" } as const;
  }
  const compared: SessionBoxGitAnswer | null | undefined =
    input.compare === undefined
      ? undefined
      : parseFramedAnswers(result.stdout.subarray(lineEnd + 1), 1)?.[0];
  return {
    changed: false,
    indexFile: `${header[4]!}/index`,
    omitted: header[3] === "1",
    // Without one, as after a cut or very long answer, the caller runs the command itself.
    ...(compared ? { compared } : {}),
  } as const;
});

const FILE_ERRORS: Readonly<Record<number, string>> = {
  3: "Could not resolve the file.",
  4: "The file resolves outside the review workspace.",
  5: "The path is not a file.",
  6: "The file exceeds the 1 MB expansion limit.",
};

/** The bytes of one file of the folder, with the checks a file on this machine gets. */
export const readSessionBoxReviewFile = Effect.fn("SessionBoxReview.readFile")(function* (
  folder: SessionBoxFolder,
  input: { readonly root: string; readonly file: string; readonly maxBytes: number },
) {
  const { code, stdout } = yield* runSessionBoxScript(folder, {
    script: `r=$(realpath -e -- ${shellQuote(input.root)}) && f=$(realpath -e -- ${shellQuote(input.file)}) || exit 3
case $f in "$r"/*) ;; *) exit 4 ;; esac
[ -f "$f" ] || exit 5
[ "$(stat -c %s -- "$f")" -le ${input.maxBytes} ] || exit 6
exec cat -- "$f"
`,
  });
  if (code !== 0) {
    return yield* new SessionBoxReviewError({
      message: FILE_ERRORS[code ?? 0] ?? "Could not read the file.",
    });
  }
  return new Uint8Array(stdout);
});
