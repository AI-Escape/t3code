/**
 * t4 fork (AI-914): the agents' own conversation files on a Session Box. A box is rebuilt from its
 * saved copy, which held only its main session's conversation, so a helper that went on afterwards
 * failed with "No conversation found".
 */
import type { OrchestrationV2ThreadShell, ProviderInstanceId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as ServerConfig from "../../config.ts";
import * as ProjectionStore from "../../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import { resolveAntigravityInstanceDirectories } from "../../provider/antigravityAuthSupport.ts";
import type * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

/** Where the conversation of a thread's agent is, by the provider's own name for it. */
export interface SessionBoxConversation {
  readonly driver: string;
  readonly nativeSessionId: string;
  readonly antigravityProfileDir: string | null;
  readonly usedAtMs: number;
}

/** Antigravity keeps its conversations in a folder per provider instance. */
export const antigravityProfileDirOf = Effect.fn("t4.antigravityProfileDirOf")(function* (
  instanceId: ProviderInstanceId,
) {
  const [config, digest, path] = yield* Effect.all([
    Effect.serviceOption(ServerConfig.ServerConfig),
    Effect.serviceOption(Digest.Digest),
    Effect.serviceOption(Path.Path),
  ]);
  if (Option.isNone(config) || Option.isNone(digest) || Option.isNone(path)) return null;
  const directories = yield* resolveAntigravityInstanceDirectories(
    config.value.stateDir,
    instanceId,
  ).pipe(
    Effect.provideService(Digest.Digest, digest.value),
    Effect.provideService(Path.Path, path.value),
    Effect.orElseSucceed(() => null),
  );
  return directories?.profile ?? null;
});

/** The conversation an open thread goes on with, or null when it has none. */
const readConversation = Effect.fn("t4.readConversation")(function* (
  thread: OrchestrationV2ThreadShell,
) {
  if (thread.activeProviderThreadId === null) return null;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const { providerThreads } = yield* projections.getThreadRecords(thread.id, ["providerThreads"], {
    providerThreadIds: [thread.activeProviderThreadId],
  });
  const current = providerThreads[0];
  const nativeSessionId = current?.nativeThreadRef?.nativeId?.trim();
  if (current === undefined || !nativeSessionId) return null;
  return {
    driver: current.driver,
    nativeSessionId,
    antigravityProfileDir:
      current.driver === "antigravity"
        ? yield* antigravityProfileDirOf(current.providerInstanceId)
        : null,
    usedAtMs: DateTime.toEpochMillis(thread.updatedAt),
  } satisfies SessionBoxConversation;
});

/**
 * The conversations of the open threads beside a box's main one. They come from the folder each
 * thread works in: `delegate_task` does not attach its helpers to the box.
 */
export const readHelperConversations = Effect.fn("t4.readHelperConversations")(function* (
  box: Pick<T4SessionBoxRow, "threadId" | "worktreePath">,
) {
  const management = yield* ThreadManagementService.ThreadManagementService;
  const { threads } = yield* management.getShellSnapshot({
    location: "active",
    unsettledOnly: true,
    worktreePath: box.worktreePath,
  });
  const found = yield* Effect.forEach(
    threads.filter(({ id }) => id !== box.threadId),
    (thread) =>
      readConversation(thread).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning(
            "t4 session box copy leaves out a helper",
            { threadId: thread.id },
            cause,
          ).pipe(Effect.as(null)),
        ),
      ),
  );
  return found.filter((conversation) => conversation !== null);
});

const CLAUDE_PROJECTS = "/home/max/.claude/projects";

/**
 * Whether the box has no conversation `nativeSessionId` for Claude to resume. Starts the box, which
 * the turn needs anyway. A box that cannot answer leaves the resume to the CLI.
 */
export const boxLacksClaudeConversation = Effect.fn("t4.boxLacksClaudeConversation")(
  function* (
    boxes: Pick<
      T4SessionBoxManager.T4SessionBoxManager["Service"],
      "ensureBoxReady" | "fsStat" | "fsList"
    >,
    { boxId }: Pick<T4SessionBoxRow, "boxId">,
    nativeSessionId: string,
  ) {
    const { box } = yield* boxes.ensureBoxReady(boxId, { waitUntilFree: true });
    const projects = yield* boxes.fsStat(box, CLAUDE_PROJECTS);
    if (projects === null) return false;
    if (!projects.exists) return true;
    const folders = yield* boxes.fsList(box, CLAUDE_PROJECTS);
    if (folders === null) return false;
    for (const { name } of folders) {
      const file = yield* boxes.fsStat(box, `${CLAUDE_PROJECTS}/${name}/${nativeSessionId}.jsonl`);
      if (file === null || (file.exists && file.size !== 0)) return false;
    }
    return true;
  },
  Effect.orElseSucceed(() => false),
);
