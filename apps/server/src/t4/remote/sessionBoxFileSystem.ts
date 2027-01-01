/**
 * t4 fork (AI-862): the disk that holds a folder. Git commands of a folder on a Session Box run on
 * that box, so the steps between them must use the box's disk too, or a commit finds no index.
 */
import * as ByteSize from "effect/ByteSize";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as PlatformError from "effect/PlatformError";

import { sessionBoxOfFolder, shellQuote } from "./sessionBoxGitReads.ts";
import { runSessionBoxScript, type SessionBoxFolder } from "./sessionBoxReviewFiles.ts";

/** What the git code needs around its commands. Anything else does not compile for such a folder. */
export type FolderFileSystem = Pick<
  FileSystem.FileSystem,
  | "exists"
  | "makeDirectory"
  | "makeTempDirectoryScoped"
  | "readFileString"
  | "realPath"
  | "remove"
  | "rename"
  | "writeFile"
> & {
  readonly stat: (
    path: string,
  ) => Effect.Effect<
    Pick<FileSystem.File.Info, "type" | "mtime" | "size">,
    PlatformError.PlatformError
  >;
  /** Copies an index and keeps its time in whole seconds, or git trusts entries it must check. */
  readonly copyIndex: (
    from: string,
    to: string,
  ) => Effect.Effect<void, PlatformError.PlatformError>;
};

const EXIT_NOT_FOUND = 10;
const EXIT_EXISTS = 11;

const errorTag = (code: number | null): PlatformError.SystemErrorTag =>
  code === EXIT_NOT_FOUND ? "NotFound" : code === EXIT_EXISTS ? "AlreadyExists" : "Unknown";

const requireFile = (path: string) =>
  `[ -e ${shellQuote(path)} ] || [ -L ${shellQuote(path)} ] || exit ${EXIT_NOT_FOUND}`;

const makeSessionBoxFileSystem = (folder: SessionBoxFolder): FolderFileSystem => {
  /** One call to the box. The errors have the kinds that a file on this machine gives. */
  const run = (method: string, path: string, script: string, stdin?: string) =>
    runSessionBoxScript(folder, {
      script,
      once: true,
      ...(stdin === undefined ? {} : { stdin }),
    }).pipe(
      Effect.mapError((cause) =>
        PlatformError.systemError({
          _tag: "Unknown",
          module: "FileSystem",
          method,
          pathOrDescriptor: path,
          description: cause.message,
          cause,
        }),
      ),
      Effect.flatMap(({ code, stdout }) =>
        code === 0
          ? Effect.succeed(stdout)
          : Effect.fail(
              PlatformError.systemError({
                _tag: errorTag(code),
                module: "FileSystem",
                method,
                pathOrDescriptor: path,
                description: stdout.toString("utf8").trim().slice(0, 500),
              }),
            ),
      ),
    );
  const remove: FolderFileSystem["remove"] = (path, options) =>
    run(
      "remove",
      path,
      `${options?.force ? "" : requireFile(path)}
rm ${options?.recursive ? "-r" : ""} -f -- ${shellQuote(path)} 2>&1`,
    );

  return {
    remove,
    copyIndex: (from, to) =>
      run(
        "copyIndex",
        from,
        `${requireFile(from)}
{ cp -- ${shellQuote(from)} ${shellQuote(to)} && touch -d "@$(stat -L -c %Y -- ${shellQuote(from)})" -- ${shellQuote(to)}; } 2>&1`,
      ),
    exists: (path) =>
      run("exists", path, `[ -e ${shellQuote(path)} ] && echo yes\nexit 0`).pipe(
        Effect.map((found) => found.length > 0),
      ),
    makeDirectory: (path, options) =>
      run(
        "makeDirectory",
        path,
        options?.recursive
          ? `mkdir -p -- ${shellQuote(path)} 2>&1`
          : `[ -e ${shellQuote(path)} ] && exit ${EXIT_EXISTS}\nmkdir -- ${shellQuote(path)} 2>&1`,
      ),
    makeTempDirectoryScoped: (options) => {
      const parent =
        options?.directory === undefined ? '"${TMPDIR:-/tmp}"' : shellQuote(options.directory);
      return Effect.acquireRelease(
        run(
          "makeTempDirectoryScoped",
          options?.directory ?? "",
          `mktemp -d ${parent}/${shellQuote(options?.prefix ?? "")}XXXXXXXX 2>&1`,
        ).pipe(Effect.map((path) => path.toString("utf8").replace(/\n$/, ""))),
        (path) =>
          remove(path, { recursive: true, force: true }).pipe(Effect.ignore({ log: "Debug" })),
      );
    },
    readFileString: (path) =>
      run("readFileString", path, `${requireFile(path)}\nexec cat -- ${shellQuote(path)}`).pipe(
        Effect.map((bytes) => bytes.toString("utf8")),
      ),
    realPath: (path) =>
      run(
        "realPath",
        path,
        `[ -e ${shellQuote(path)} ] || exit ${EXIT_NOT_FOUND}\nrealpath -e -- ${shellQuote(path)} 2>&1`,
      ).pipe(Effect.map((real) => real.toString("utf8").replace(/\n$/, ""))),
    // `mv` renames in one step, because every caller's two files are in one folder.
    rename: (from, to) =>
      run(
        "rename",
        from,
        `${requireFile(from)}\nmv -f -T -- ${shellQuote(from)} ${shellQuote(to)} 2>&1`,
      ),
    stat: (path) =>
      run(
        "stat",
        path,
        `${requireFile(path)}\nLC_ALL=C stat -L --printf '%Y %s %F' -- ${shellQuote(path)} 2>&1`,
      ).pipe(
        Effect.map((stats) => {
          const [mtime = "0", size = "0", ...type] = stats.toString("utf8").split(" ");
          return {
            type:
              type.join(" ") === "directory"
                ? "Directory"
                : type[0] === "regular"
                  ? "File"
                  : "Unknown",
            mtime: Option.some(DateTime.toDateUtc(DateTime.makeUnsafe(Number(mtime) * 1_000))),
            size: ByteSize.bytes(Number(size)),
          } as const;
        }),
      ),
    // With `wx` the shell creates the file only if it is not there, as git does for its lock.
    writeFile: (path, data, options) =>
      run(
        "writeFile",
        path,
        `${options?.flag === "wx" ? "set -C" : ""}
{ base64 -d >${shellQuote(path)}; } 2>&1 && exit 0
[ -e ${shellQuote(path)} ] && exit ${EXIT_EXISTS}
exit 1`,
        Buffer.from(data).toString("base64"),
      ),
  };
};

/** Adds the one step that Effect's file system has no name for. */
export const withCopyIndex = (local: FileSystem.FileSystem): FolderFileSystem => ({
  ...local,
  copyIndex: Effect.fnUntraced(function* (from, to) {
    const { mtime } = yield* local.stat(from);
    yield* local.copyFile(from, to);
    const time = Option.match(mtime, {
      onNone: () => 0,
      onSome: (date) => Math.max(0, Math.floor(date.getTime() / 1_000)),
    });
    yield* local.utimes(to, time, time);
  }),
});

/**
 * The file system that holds a folder: `local` for one on this machine. For the steps between the
 * git commands of an action that a person asked for, which have started the box already.
 */
export const fileSystemOfFolder = Effect.fnUntraced(function* (
  cwd: string,
  local: FileSystem.FileSystem,
) {
  const held = yield* sessionBoxOfFolder(cwd);
  return held === null
    ? withCopyIndex(local)
    : makeSessionBoxFileSystem({ ...held, cwd, isBackground: false });
});
