/**
 * t4 fork: an MCP tool's `threadId` that names no thread exactly is resolved like t4's own refs
 * (id prefix, short id or title) before the tool runs, so the tool's checks apply to the resolved
 * thread. One that matches none or several is passed on unchanged and fails as before.
 */
import { ThreadId } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as SqlClient from "effect/sql/SqlClient";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { resolveThreadRef } from "./T4Threads.ts";

export const resolveThreadIdParam = Effect.fn("t4.resolveThreadIdParam")(
  function* <P>(params: P) {
    if (!Predicate.hasProperty(params, "threadId") || typeof params.threadId !== "string") {
      return params;
    }
    const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
    if (Option.isNone(threads)) return params;
    const ref = params.threadId.trim();
    if (ref.length === 0) return params;
    const exact = yield* threads.value
      .getThreadShell(ThreadId.make(ref))
      .pipe(Effect.orElseSucceed(() => null));
    if (exact !== null && exact.deletedAt === null) return params;
    const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
    if (Option.isSome(sqlOpt)) {
      const rows = yield* sqlOpt.value<{
        readonly thread_id: string;
        readonly title: string;
        readonly archived_at: string | null;
      }>`
        SELECT thread_id, title, archived_at
        FROM orchestration_v2_projection_threads
        WHERE deleted_at IS NULL
      `.pipe(NodeSqliteClient.readOnly, Effect.option);
      if (Option.isSome(rows)) {
        const found = resolveThreadRef(
          ref,
          rows.value.map((row) => ({
            id: ThreadId.make(row.thread_id),
            title: row.title,
            archivedAt:
              row.archived_at === null
                ? null
                : Option.getOrElse(DateTime.make(row.archived_at), () => DateTime.makeUnsafe(0)),
          })),
        );
        return found.type === "found" ? { ...params, threadId: found.thread.id } : params;
      }
    }
    const active = yield* threads.value
      .getShellSnapshot({ location: "active" })
      .pipe(Effect.orElseSucceed(() => null));
    if (active === null) return params;
    const activeFound = resolveThreadRef(
      ref,
      active.threads.filter((thread) => thread.deletedAt === null),
    );
    if (activeFound.type === "found") return { ...params, threadId: activeFound.thread.id };
    if (activeFound.type === "ambiguous") return params;
    const archived = yield* threads.value
      .getShellSnapshot({ location: "archive" })
      .pipe(Effect.orElseSucceed(() => null));
    if (archived === null) return params;
    const archivedFound = resolveThreadRef(
      ref,
      archived.archivedThreads.filter((thread) => thread.deletedAt === null),
    );
    return archivedFound.type === "found"
      ? { ...params, threadId: archivedFound.thread.id }
      : params;
  },
  // Best effort: whatever goes wrong here, the tool gets the reference as given.
  (effect, params) =>
    effect.pipe(
      Effect.catchCauseIf(
        (cause) => !Cause.hasInterruptsOnly(cause),
        () => Effect.succeed(params),
      ),
    ),
);

/** A tool handler whose `threadId` is resolved first (resolveThreadIdParam). */
export const withThreadRef = <Handler>(handle: Handler): Handler =>
  (typeof handle === "function"
    ? (params: unknown) =>
        resolveThreadIdParam(params).pipe(
          Effect.flatMap((resolved) =>
            (handle as (params: unknown) => Effect.Effect<unknown>)(resolved),
          ),
        )
    : handle) as Handler;
