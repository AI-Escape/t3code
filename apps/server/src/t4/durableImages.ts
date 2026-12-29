/**
 * t4 fork: the container's `/tmp` is emptied on restart and T3 serves embedded images from their
 * path, so when a reply is final each existing `![alt](/tmp/....png)` is copied to
 * `~/artifacts/images/` (T4_DURABLE_IMAGES_DIR) and the link rewritten.
 */
// oxlint-disable-next-line effecttsgo/node-builtin-import -- small synchronous copies, once per finished reply.
import * as NodeCrypto from "node:crypto";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- small synchronous copies, once per finished reply.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- small synchronous copies, once per finished reply.
import * as NodePath from "node:path";

import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

const TMP_IMAGE = /(!\[[^\]]*\]\(<?)(\/tmp\/[^)\s>]+?\.(?:png|jpe?g|gif|webp|svg))(>?\))/gi;

const imagesDir = (env: NodeJS.ProcessEnv) =>
  env.T4_DURABLE_IMAGES_DIR?.trim() ||
  (env.T4_SERVER_CONFIG ? NodePath.join(NodeOS.homedir(), "artifacts", "images") : undefined);

/** The text with every existing `/tmp` image copied and relinked; unchanged when there are none. */
export function persistTmpImages(text: string, env: NodeJS.ProcessEnv = process.env): string {
  if (!text.includes("](/tmp/") && !text.includes("](</tmp/")) return text;
  const dir = imagesDir(env);
  if (dir === undefined) return text;
  return text.replace(TMP_IMAGE, (whole, open: string, source: string, close: string) => {
    try {
      const stat = NodeFS.statSync(source);
      if (!stat.isFile()) return whole;
      const tag = NodeCrypto.createHash("sha1")
        .update(`${source}:${stat.size}:${stat.mtimeMs}`)
        .digest("hex")
        .slice(0, 10);
      const target = NodePath.join(dir, `${tag}-${NodePath.basename(source)}`);
      if (!NodeFS.existsSync(target)) {
        NodeFS.mkdirSync(dir, { recursive: true });
        NodeFS.copyFileSync(source, target);
      }
      return `${open}${target}${close}`;
    } catch {
      return whole;
    }
  });
}

/**
 * t4 fork (AI-770): pulls remote Session Box `/tmp/*` AND worktree-embedded card images via
 * `POST /media/collect` into `~/artifacts/images/` on `mserv`, then applies local `persistTmpImages`.
 */
export const persistAssistantImages = Effect.fn("t4.durableImages.persistAssistantImages")(
  function* (
    threadId: string,
    text: string,
    env: NodeJS.ProcessEnv = process.env,
    worktreePath?: string | null,
  ) {
    let resolved = text;
    if (text.includes("![")) {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isSome(boxesOpt)) {
        resolved = yield* boxesOpt.value
          .collectAndPersistRemoteMedia(threadId, resolved, worktreePath)
          .pipe(Effect.orElseSucceed(() => resolved));
      }
    }
    return persistTmpImages(resolved, env);
  },
);
