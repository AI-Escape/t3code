/**
 * t4 fork (AI-827): writes the Claude and Codex accounts' `state.json` off the main thread, where
 * one `open` on a busy disk stopped all of T3 for over a second.
 */
// oxlint-disable-next-line effecttsgo/node-builtin-import -- temp file + rename from plain code.
import * as NodeFSP from "node:fs/promises";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- the state file's folder.
import * as NodePath from "node:path";

interface StateWrite {
  readonly contents: string;
  readonly onWritten: (mtimeMs: number) => void;
}

const newest = new Map<string, StateWrite>();
const writing = new Map<string, Promise<void>>();

const writeUntilNewest = async (file: string): Promise<void> => {
  for (let write = newest.get(file); write !== undefined; write = newest.get(file)) {
    newest.delete(file);
    try {
      await NodeFSP.mkdir(NodePath.dirname(file), { recursive: true });
      await NodeFSP.writeFile(`${file}.tmp`, write.contents, { mode: 0o600 });
      // Before the rename: after it, the file can already be another process's.
      const { mtimeMs } = await NodeFSP.stat(`${file}.tmp`);
      await NodeFSP.rename(`${file}.tmp`, file);
      write.onWritten(mtimeMs);
    } catch {
      // Best effort: the state in memory still steers this process.
    }
  }
  writing.delete(file);
};

/** One write at a time for each file; of the states given meanwhile, only the last is written. */
export const writeAccountState = (
  file: string,
  state: unknown,
  onWritten: (mtimeMs: number) => void,
): void => {
  newest.set(file, { contents: JSON.stringify(state, null, 2), onWritten });
  if (!writing.has(file)) writing.set(file, writeUntilNewest(file));
};

/** While true, the state in memory is newer than the file. */
export const isAccountStateWriting = (file: string): boolean => writing.has(file);

/** Test hook: resolves once the last state given for `file` is on disk. */
export const accountStateWritten = (file: string): Promise<void> =>
  writing.get(file) ?? Promise.resolve();
