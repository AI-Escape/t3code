// oxlint-disable effecttsgo/node-builtin-import -- file I/O in the thread that keeps the lists.
/**
 * t4 fork (AI-944): which files of `~/private` and `~/artifacts` each Session Box had, for the
 * session's next disk. The thread that takes files from the boxes runs this: a list can hold over
 * 50,000 files, and each step with one takes 20 ms. `HomeFileList` and `SentHomeFile` say the format.
 */
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";
import * as NodeZlib from "node:zlib";

import { inFileTurn, replaceFile } from "./sessionBoxFileWrites.ts";
import {
  ARTIFACTS_FOLDER,
  errorCode,
  isSameVersion,
  locateFile,
  PRIVATE_FOLDER,
  type HomeFolder,
  type LocalDir,
} from "./sessionBoxHomeFiles.ts";

const gzip = NodeUtil.promisify(NodeZlib.gzip);
const gunzip = NodeUtil.promisify(NodeZlib.gunzip);

const FOLDERS = [PRIVATE_FOLDER, ARTIFACTS_FOLDER] as const;
type FolderName = HomeFolder["name"];

// Every file call in T3 shares Node's four threads.
const LOOKS_AT_ONCE = 4;
const MAX_LOGGED_NAMES = 20;

/**
 * The path inside the folder, and the size and time of mserv's copy. A fourth field `1`: the session
 * had the file and this disk did not have it yet. A path can have several rows, one per version.
 */
type Row = readonly [rel: string, size: number, mtimeMs: number, notOnDisk?: 1];
type Rows = Record<FolderName, ReadonlyArray<Row>>;

/**
 * `home-files/<boxId>.json.gz` beside the saved copies, as gzipped JSON, made anew at each check:
 * `{"version":1,"instanceId":"i-0abc","private":[["notes/a.md",12,1767355200000.5]],"artifacts":[]}`.
 * `instanceId` is the machine whose disk was listed, or null when no disk was.
 */
type HomeFileList = { readonly instanceId: string | null } & Rows;

export interface HomeFileVersion {
  readonly rel: string;
  readonly size: number;
  readonly mtimeMs: number;
}

/** Files on their way between threads: copying 50,000 objects takes the sender 13 ms, this 5. */
export interface PackedFiles {
  readonly rels: string;
  /** Size and time of each, in turn. */
  readonly numbers: Float64Array<ArrayBuffer>;
}

export const packFiles = (files: ReadonlyArray<HomeFileVersion>): PackedFiles => {
  const numbers = new Float64Array(files.length * 2);
  const rels = files.map((file, at) => {
    numbers[2 * at] = file.size;
    numbers[2 * at + 1] = file.mtimeMs;
    return file.rel;
  });
  return { rels: rels.join("\0"), numbers };
};

const unpackRows = ({ rels, numbers }: PackedFiles): Array<Row> =>
  numbers.length === 0
    ? []
    : rels.split("\0").map((rel, at) => [rel, numbers[2 * at]!, numbers[2 * at + 1]!]);

/** What a folder on a box held when T3 compared it with mserv. */
export interface ComparedFolder {
  /** Files that mserv holds as the box has them. */
  readonly held: PackedFiles;
  /** Paths of the box's other files. */
  readonly notHeld: ReadonlyArray<string>;
}

export interface SaveHomeFileList {
  readonly boxId: string;
  readonly instanceId: string | null;
  /** Boxes the session had before. Their lists count until this box has its own. */
  readonly earlierBoxIds: ReadonlyArray<string>;
  /** Length of `<boxId>.sent` before the box was listed: the files in it up to there are covered. */
  readonly sentBytes: number;
  /** Null for a folder that was not read in full. */
  readonly folders: Readonly<Record<FolderName, ComparedFolder | null>>;
}

export interface FindHomeFiles {
  readonly boxId: string;
  readonly instanceId: string | null;
  readonly earlierBoxIds: ReadonlyArray<string>;
  /** A disk of its own has all files but those it did not get yet. */
  readonly disk: "new" | "its own";
  /** Whether a disk of its own still waits for `~/artifacts` files. */
  readonly artifactsUnfinished: boolean;
  /** Folders and files that go to the box anyway. Null: nothing of that folder is looked for. */
  readonly covered: Readonly<Record<FolderName, ReadonlyArray<string> | null>>;
}

/** Files of the list that the box may need and mserv still has as noted. */
export type FoundHomeFiles = Readonly<Record<FolderName, ReadonlyArray<HomeFileVersion>>>;

/** One JSON line in `home-files/<boxId>.sent`: a file the box sent since its list was made. */
export type SentHomeFile = readonly [
  folder: FolderName,
  rel: string,
  size: number,
  mtimeMs: number,
];

const NO_ROWS: Rows = { private: [], artifacts: [] };

const pathsOf = (dir: string, boxId: string) => {
  // A box names itself in its requests.
  if (!/^[\w-]+$/.test(boxId)) throw new Error("not a box id");
  return {
    list: NodePath.join(dir, `${boxId}.json.gz`),
    sent: NodePath.join(dir, `${boxId}.sent`),
  };
};

const readIfThere = async (path: string): Promise<Buffer | null> => {
  try {
    return await NodeFS.promises.readFile(path);
  } catch (cause) {
    if (errorCode(cause) === "ENOENT") return null;
    throw cause;
  }
};

export const sentBytesOf = async (dir: string, boxId: string): Promise<number> => {
  try {
    return (await NodeFS.promises.stat(pathsOf(dir, boxId).sent)).size;
  } catch {
    return 0;
  }
};

/** For a box whose saved copy goes too. What stays does no harm. */
export const removeHomeFileList = async (dir: string, boxId: string): Promise<void> => {
  const { list, sent } = pathsOf(dir, boxId);
  for (const path of [list, sent]) {
    await NodeFS.promises.rm(path, { force: true }).catch(() => undefined);
  }
};

const isRow = (row: unknown): row is Row =>
  Array.isArray(row) &&
  typeof row[0] === "string" &&
  typeof row[1] === "number" &&
  typeof row[2] === "number";

const unpackList = async (packed: Buffer): Promise<HomeFileList> => {
  const list = JSON.parse((await gunzip(packed)).toString("utf8")) as Record<string, unknown>;
  if (list.version !== 1) throw new Error(`unknown version ${String(list.version)}`);
  const rows = (name: FolderName) => {
    const found = list[name];
    if (!Array.isArray(found) || !found.every(isRow)) throw new Error(`no rows for ${name}`);
    return found;
  };
  return {
    instanceId: typeof list.instanceId === "string" ? list.instanceId : null,
    private: rows("private"),
    artifacts: rows("artifacts"),
  };
};

/** The last version of each file. A line that was cut off is left out. */
const parseSent = (lines: Buffer): Rows => {
  const last = { private: new Map<string, Row>(), artifacts: new Map<string, Row>() };
  for (const line of lines.toString("utf8").split("\n")) {
    try {
      const [folder, ...row] = JSON.parse(line) as ReadonlyArray<unknown>;
      if ((folder === "private" || folder === "artifacts") && isRow(row)) {
        last[folder].set(row[0], row);
      }
    } catch {
      // Cut off, or the empty end.
    }
  }
  return { private: [...last.private.values()], artifacts: [...last.artifacts.values()] };
};

/** What the box sent took the place of its earlier version on mserv. */
const joinSent = (rows: ReadonlyArray<Row>, sent: ReadonlyArray<Row>): ReadonlyArray<Row> => {
  if (sent.length === 0) return rows;
  const rels = new Set(sent.map(([rel]) => rel));
  return [...rows.filter(([rel]) => !rels.has(rel)), ...sent];
};

const bothFolders = <T>(of: (name: FolderName) => T): Record<FolderName, T> => ({
  private: of("private"),
  artifacts: of("artifacts"),
});

export function makeHomeFileLists(
  options: { readonly homeDir: string; readonly dir: string },
  log: (level: "info" | "warning", message: string, fields: Record<string, unknown>) => void,
) {
  const { homeDir, dir } = options;

  /** Null when there is none. A broken one counts as none, or its box could never save another. */
  const readList = async (boxId: string): Promise<HomeFileList | null> => {
    const packed = await readIfThere(pathsOf(dir, boxId).list);
    if (packed === null) return null;
    try {
      return await unpackList(packed);
    } catch (cause) {
      const reason = cause instanceof Error ? cause.message : String(cause);
      log("warning", "t4 session box file list cannot be read", { boxId, reason });
      return null;
    }
  };

  const readSent = async (boxId: string): Promise<Buffer> =>
    (await readIfThere(pathsOf(dir, boxId).sent)) ?? Buffer.alloc(0);

  /** The box's own list, else what the session's earlier boxes had. */
  const readOwnOrEarlier = async (
    boxId: string,
    earlierBoxIds: ReadonlyArray<string>,
  ): Promise<HomeFileList> => {
    const own = await readList(boxId);
    if (own !== null) return own;
    const earlier: Array<Rows> = [];
    for (const earlierId of earlierBoxIds) {
      const list = (await readList(earlierId)) ?? NO_ROWS;
      const sent = parseSent(await readSent(earlierId));
      earlier.push(bothFolders((name) => joinSent(list[name], sent[name])));
    }
    return { instanceId: null, ...bothFolders((name) => earlier.flatMap((rows) => rows[name])) };
  };

  const writeList = async (boxId: string, list: HomeFileList) => {
    await NodeFS.promises.mkdir(dir, { recursive: true, mode: 0o700 });
    const packed = await gzip(JSON.stringify({ version: 1, ...list }));
    await replaceFile(pathsOf(dir, boxId).list, packed, 0o600);
  };

  /** Ends the first `bytes` of what the box sent. More can have come since they were read. */
  const dropSent = (boxId: string, bytes: number) => {
    const { sent } = pathsOf(dir, boxId);
    return bytes === 0
      ? Promise.resolve()
      : inFileTurn(sent, async () => {
          const since = (await readSent(boxId)).subarray(bytes);
          if (since.byteLength === 0) await NodeFS.promises.rm(sent, { force: true });
          else await replaceFile(sent, since, 0o600);
        });
  };

  const findInFolder = async (
    folder: HomeFolder,
    rows: ReadonlyArray<Row>,
    covered: ReadonlyArray<string> | null,
  ) => {
    if (covered === null) return { found: [], changed: [] };
    const coveredPaths = new Set(covered);
    const isCovered = (rel: string) => {
      for (let end = rel.length; end > 0; end = rel.lastIndexOf("/", end - 1)) {
        if (coveredPaths.has(rel.slice(0, end))) return true;
      }
      return false;
    };
    const versions = new Map<string, Array<Row>>();
    for (const row of rows) {
      const [rel] = row;
      const known = versions.get(rel);
      if (known !== undefined) known.push(row);
      else if (folder.safeRelPath(rel) !== null && !isCovered(rel)) versions.set(rel, [row]);
    }
    const waiting = [...versions];
    const found: Array<HomeFileVersion> = [];
    const changed: Array<string> = [];
    const seen = new Map<string, LocalDir>();
    let next = 0;
    const lookAtNext = async () => {
      while (next < waiting.length) {
        const [rel, noted] = waiting[next]!;
        next += 1;
        const local = await locateFile(folder, homeDir, rel, { create: false, seen });
        if (
          local.kind === "file" &&
          noted.some(([, size, mtimeMs]) => isSameVersion(local.stat, { size, mtimeMs }))
        ) {
          found.push({ rel, size: local.stat.size, mtimeMs: local.stat.mtimeMs });
        } else changed.push(`~/${folder.name}/${rel}`);
      }
    };
    await Promise.all(Array.from({ length: LOOKS_AT_ONCE }, lookAtNext));
    return { found, changed };
  };

  return {
    /** Adds what the box sent, in one write. Never rejects. */
    noteSent: async (boxId: string, files: ReadonlyArray<SentHomeFile>): Promise<void> => {
      if (files.length === 0) return;
      try {
        const { sent } = pathsOf(dir, boxId);
        const lines = files.map((file) => `${JSON.stringify(file)}\n`).join("");
        await inFileTurn(sent, async () => {
          await NodeFS.promises.mkdir(dir, { recursive: true, mode: 0o700 });
          await NodeFS.promises.appendFile(sent, lines, { mode: 0o600 });
        });
      } catch (cause) {
        const reason = cause instanceof Error ? cause.message : String(cause);
        log("warning", "t4 session box files are not noted; a new disk may not get them back", {
          boxId,
          count: files.length,
          reason,
        });
      }
    },

    /** Replaces the box's list, and keeps what the session had and this disk did not get yet. */
    save: async (input: SaveHomeFileList): Promise<void> => {
      const { boxId, instanceId } = input;
      const before = await readOwnOrEarlier(boxId, input.earlierBoxIds);
      const isSameDisk = instanceId !== null && before.instanceId === instanceId;
      const sent = parseSent((await readSent(boxId)).subarray(0, input.sentBytes));
      let notOnDisk = 0;
      const merge = (name: FolderName): ReadonlyArray<Row> => {
        const compared = input.folders[name];
        const asMissing = ([rel, size, mtimeMs]: Row): Row => [rel, size, mtimeMs, 1];
        if (compared === null) {
          return joinSent(isSameDisk ? before[name] : before[name].map(asMissing), sent[name]);
        }
        const held = unpackRows(compared.held);
        const heldRels = new Set(held.map(([rel]) => rel));
        const notHeld = new Set(compared.notHeld);
        const kept: Array<Row> = [];
        for (const row of before[name]) {
          const [rel, size, mtimeMs, wasMissing] = row;
          if (heldRels.has(rel)) continue;
          if (notHeld.has(rel)) kept.push([rel, size, mtimeMs]);
          else if (!isSameDisk || wasMissing === 1) kept.push(asMissing(row));
        }
        // What the box sent and has no longer was deleted there.
        return [
          ...held,
          ...joinSent(
            kept,
            sent[name].filter(([rel]) => notHeld.has(rel)),
          ),
        ];
      };
      const list: HomeFileList = { instanceId, ...bothFolders(merge) };
      for (const { name } of FOLDERS) notOnDisk += list[name].filter((row) => row[3] === 1).length;
      await writeList(boxId, list);
      log("info", "t4 session box file list saved", {
        boxId,
        instanceId,
        private: list.private.length,
        artifacts: list.artifacts.length,
        notOnDisk,
      });
      await dropSent(boxId, input.sentBytes);
    },

    find: async (input: FindHomeFiles): Promise<FoundHomeFiles> => {
      const { boxId, instanceId, disk } = input;
      let list = await readOwnOrEarlier(boxId, input.earlierBoxIds);
      if (disk === "new") {
        // The next disk's own files are noted from here on, and must not mix with these.
        const sent = await readSent(boxId);
        if (sent.byteLength > 0) {
          const rows = parseSent(sent);
          list = {
            instanceId: list.instanceId,
            ...bothFolders((name) => joinSent(list[name], rows[name])),
          };
          await writeList(boxId, list).then(
            () => dropSent(boxId, sent.byteLength),
            (cause: unknown) =>
              log("warning", "t4 session box file list cannot be written", {
                boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
              }),
          );
        }
      }
      const isThisDisk =
        disk === "its own" && instanceId !== null && list.instanceId === instanceId;
      const wanted = (name: FolderName): ReadonlyArray<Row> => {
        if (!isThisDisk) return list[name];
        if (name === "artifacts" && !input.artifactsUnfinished) return [];
        return list[name].filter((row) => row[3] === 1);
      };
      const inPrivate = await findInFolder(
        PRIVATE_FOLDER,
        wanted("private"),
        input.covered.private,
      );
      const inArtifacts = await findInFolder(
        ARTIFACTS_FOLDER,
        wanted("artifacts"),
        input.covered.artifacts,
      );
      const changed = [...inPrivate.changed, ...inArtifacts.changed];
      if (changed.length > 0) {
        log("info", "t4 session box does not get files that changed on mserv since it had them", {
          boxId,
          count: changed.length,
          names: changed.slice(0, MAX_LOGGED_NAMES),
        });
      }
      if (inPrivate.found.length + inArtifacts.found.length > 0) {
        log("info", "t4 session box gets files of its list", {
          boxId,
          disk,
          private: inPrivate.found.length,
          artifacts: inArtifacts.found.length,
        });
      }
      return { private: inPrivate.found, artifacts: inArtifacts.found };
    },
  };
}
