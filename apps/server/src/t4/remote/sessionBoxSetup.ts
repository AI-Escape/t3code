/**
 * t4 fork (AI-940): what a Session Box runs in its worktree after it was rebuilt from a saved copy.
 */
import { linkOriginIsFenced, ThreadId } from "@t3tools/contracts";
import { resolveProjectScripts, setupProjectScript } from "@t3tools/shared/projectScripts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as ServerSettings from "../../serverSettings.ts";

/**
 * The command of the project's setup script, or null when it has none or the thread may not run
 * it: the same rule as `ProjectSetupScriptRunner`, whose script runs in a new worktree.
 */
export const readSetupCommand = Effect.fn("t4.readSetupCommand")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projects = yield* ProjectService.ProjectService;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const thread = yield* threads.getThreadShell(ThreadId.make(threadId));
  // A thread that cannot be found might be a link's.
  if (thread === null) return null;
  if (thread.linkOrigin !== undefined && linkOriginIsFenced(thread.linkOrigin)) return null;
  const project = yield* projects.getById(thread.projectId);
  if (Option.isNone(project)) return null;
  const settings = yield* serverSettings.getSettings;
  return setupProjectScript(resolveProjectScripts(settings, project.value))?.command ?? null;
});
