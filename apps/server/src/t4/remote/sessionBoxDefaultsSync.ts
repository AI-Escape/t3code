/**
 * t4 fork (AI-822): puts a changed `/defaults` or `/client` on a Session Box that is already
 * running, through endpoints every baked session agent has. Bootstrap does this for other boxes.
 */
import { agentFsWrite, runRemoteCommand, type SessionBoxTarget } from "./RemoteProcessTransport.ts";

// Relative to `/`. Bootstrap writes the first one itself.
const VERSION_FILES = { defaults: "defaults/.defaults-hash", client: "client/.client-hash" };

const READ_VERSIONS_SCRIPT = `for file; do echo "$(cat "$file" 2>/dev/null)"; done`;

// $1 archive, $2 folder, $3 version file, $4 version. rsync renames each finished file into place,
// so a hook or CLI that starts meanwhile never reads half of one. A cut-off run leaves no version.
const UNPACK_SCRIPT = `umask 022
work=$(mktemp -d) || exit 1
trap 'rm -rf "$work" "$1"' EXIT
mkdir "$work/new" && tar -xf "$1" -C "$work/new" && rm -f "$3" &&
  rsync -a --checksum --force "$work/new/" "$2/" && echo "$4" > "$3"`;

export interface SessionBoxFolderBundle {
  readonly folder: keyof typeof VERSION_FILES;
  readonly version: string;
  readonly archive: Buffer;
}

/** Sends the folders whose version on the box differs, and returns which ones those were. */
export async function sendChangedFolders(
  target: SessionBoxTarget,
  bundles: ReadonlyArray<SessionBoxFolderBundle>,
): Promise<ReadonlyArray<SessionBoxFolderBundle["folder"]>> {
  const run = async (script: string, args: ReadonlyArray<string>, timeoutMs: number) => {
    const result = await runRemoteCommand(target, {
      command: "sh",
      args: ["-c", script, "sh", ...args],
      cwd: "/",
      cgroup: "work",
      timeoutMs,
    });
    if (result.code !== 0) {
      throw new Error(`exit ${result.code ?? result.signal}: ${result.stderr.slice(0, 300)}`);
    }
    return result.stdout;
  };

  const versions = await run(
    READ_VERSIONS_SCRIPT,
    bundles.map(({ folder }) => VERSION_FILES[folder]),
    30_000,
  );
  const onBox = versions.split("\n");
  const changed = bundles.filter(({ version }, index) => onBox[index] !== version);
  for (const { folder, version, archive } of changed) {
    const archivePath = `/tmp/t4-${folder}-update`;
    await agentFsWrite(target, { path: archivePath, content: archive, mode: 0o600 }, 60_000);
    await run(
      UNPACK_SCRIPT,
      [archivePath.slice(1), folder, VERSION_FILES[folder], version],
      120_000,
    );
  }
  return changed.map(({ folder }) => folder);
}
