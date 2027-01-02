/** t4 fork (AI-923): the requests in which a Session Box sends its files. */
import * as NodeWorkerThreads from "node:worker_threads";
import * as Effect from "effect/Effect";

import type { BoxFile } from "./sessionBoxFileSync.ts";
import type { BoxFileRoute } from "./sessionBoxFiles.ts";
import type { T4SessionBoxManager } from "./T4SessionBoxManager.ts";

type Manager = Pick<T4SessionBoxManager["Service"], "takeBoxFiles">;

interface SentFile {
  readonly boxId: string;
  readonly relPath: string;
  readonly sha256: string;
  readonly contentB64: string;
  readonly mode?: number | null | undefined;
  readonly mtimeMs?: number | null | undefined;
}

const send = (mgr: Manager, route: BoxFileRoute, body: Buffer) =>
  mgr
    .takeBoxFiles(route, new Uint8Array(body))
    .pipe(Effect.map((answer) => ({ status: answer.status, body: JSON.parse(answer.body) })));

const sendSingle = (route: "artifact-sync" | "private-sync") => (mgr: Manager, file: SentFile) =>
  send(mgr, route, Buffer.from(JSON.stringify(file))).pipe(
    Effect.flatMap(({ status, body }) =>
      status === 200
        ? Effect.succeed(
            body as { readonly ok: true; readonly path: string; readonly size: number },
          )
        : Effect.fail({
            status,
            operation: /^Session box (\S+) failed/.exec(body.error)?.[1],
          }),
    ),
  );

/** Each fails with the status and the operation that the answer names. */
export const sendArtifact = sendSingle("artifact-sync");
export const sendPrivate = sendSingle("private-sync");

/** The body of `/api/t4/internal/file-sync`, as a box makes it. */
export const fileSyncBody = (
  boxId: string,
  files: ReadonlyArray<Omit<BoxFile, "area"> & { readonly area: string }>,
  version = 1,
) =>
  Buffer.concat([
    Buffer.from(
      `${JSON.stringify({
        v: version,
        boxId,
        files: files.map((file) => ({ ...file, bytes: file.bytes !== null })),
      })}\n`,
    ),
    ...files.flatMap(({ bytes }) => (bytes === null ? [] : [bytes])),
  ]);

export const sendFiles = (mgr: Manager, boxId: string, files: ReadonlyArray<BoxFile>) =>
  send(mgr, "file-sync", fileSyncBody(boxId, files)).pipe(
    Effect.map(({ body }) => body.results as ReadonlyArray<{ readonly state: string }>),
  );

const turnOf = (path: string) => `t4-box-files:file:${path}`;

/**
 * Resolves once somebody has the turn of this file or waits for it, in whichever thread:
 * `locks.query` lists only what the calling thread asked for.
 */
export const untilInTurn = async (path: string) => {
  const isFree = () =>
    NodeWorkerThreads.locks.request(turnOf(path), { ifAvailable: true }, (lock) => lock !== null);
  while (await isFree()) await new Promise((resolve) => setImmediate(resolve));
};

/** Waits for the turn of this file as a copy does, without a copy slot. */
export const untilTurnComes = (path: string) =>
  NodeWorkerThreads.locks.request(turnOf(path), async () => undefined);
