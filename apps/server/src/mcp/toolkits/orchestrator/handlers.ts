import { OrchestratorMcpFailure } from "@t3tools/contracts";
import { OrchestratorToolkit } from "./tools.ts";
import * as Effect from "effect/Effect";

import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Option from "effect/Option";
import * as PeerForwarding from "../../../peer/PeerForwarding.ts";
import * as PeerLinkRequests from "../../../peer/PeerLinkRequests.ts";
import * as PeerLinks from "../../../peer/PeerLinks.ts";
import * as RemoteDelegation from "../../../peer/RemoteDelegation.ts";
import * as ThreadHandoff from "../../../peer/handoff/ThreadHandoff.ts";
import * as ScheduledTasks from "../../../scheduledTasks/ScheduledTaskService.ts";
import { AUTO_AWAITED_BACKGROUND_TASK_NOTE } from "../../../t4/autoAwait.ts";
import * as T4Config from "../../../t4/T4Config.ts";
import * as T4Delivery from "../../../t4/T4Delivery.ts";
import { isRunning } from "../../../t4/T4Threads.ts";
import * as Wakes from "../../../t4/wakes.ts";
import { readCaller, unavailable } from "../../threadAccess.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import * as ToolFailures from "../../ToolFailures.ts";
import * as OrchestratorMcpService from "../../OrchestratorMcpService.ts";
import * as ThreadMetadataMcpService from "../../ThreadMetadataMcpService.ts";

// A linked machine with Thread groups on answers with groups; this machine's setting still decides.
const groupsHidden = Effect.map(
  McpInvocationContext.McpInvocationContext,
  (scope) => scope.threadGroups !== true,
);
const withoutGroup = <T extends { readonly group?: unknown }>({ group: _, ...thread }: T) => thread;

const UNMATCHED_WAIT_CODES = {
  finished: "task_not_found_finished",
  never_listed: "task_not_found_never_listed",
} as const;

const handlers = {
  orchestrator_capabilities: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.capabilities(scope, input);
    }),
  ),
  delegate_task: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.delegateTask(scope, input);
    }),
  ),
  task_status: McpToolAccess.actsAsCaller(({ taskId }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.taskStatus(scope, taskId);
    }),
  ),
  task_cancel: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.cancelTask(scope, input);
    }),
  ),
  t3_workflow_stop: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const { threads } = yield* readCaller();
        return yield* threads.stopWorkflow(input).pipe(
          Effect.as({}),
          Effect.mapError(
            (cause) =>
              new OrchestratorMcpFailure({
                code:
                  cause.reason === "unavailable" || cause.reason === "stop-failed"
                    ? "orchestration_error"
                    : "invalid_request",
                message: cause.message,
              }),
          ),
        );
      }),
  ),
  // Claude can start a turn by itself before T3 starts its run, so a live-run check would refuse the mark.
  t3_background_wait: McpToolAccess.readsAsCaller((input) =>
    Effect.gen(function* () {
      const { scope, threads } = yield* readCaller();
      const caller = yield* McpInvocationContext.requireThreadScope(scope, "t3_background_wait");
      const taskIds = [
        ...(input.taskIds ?? []),
        ...(input.taskId === undefined ? [] : [input.taskId]),
      ];
      const waiting = input.waiting ?? true;
      // t4 fork (AI-125): clearing needs no ids; 158 calls a week invented "placeholder" for one.
      if (taskIds.length === 0 && waiting) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "Pass `taskIds`, the background task ids to wait on.",
        });
      }
      return yield* threads
        .awaitBackgroundTasks({
          threadId: caller.thread.threadId,
          taskIds,
          awaited: waiting,
          needsUserAction: input.needsUserAction === true,
        })
        .pipe(
          Effect.map((result) => {
            const autoAwaited = new Set(result.autoAwaited ?? []);
            const knownIds = [...result.matched, ...(result.alreadyCompleted ?? [])];
            const allAutoAwaited =
              waiting && knownIds.length > 0 && knownIds.every((taskId) => autoAwaited.has(taskId));
            const notes: Array<string> = [];
            if (result.unmatched.length > 0) {
              notes.push(`No known background task for ${result.unmatched.join(", ")}.`);
            }
            if (allAutoAwaited) {
              notes.push(result.autoAwaitedNote ?? AUTO_AWAITED_BACKGROUND_TASK_NOTE);
            }
            return {
              matched: result.matched,
              unmatched: result.unmatched,
              ...(result.alreadyCompleted?.length
                ? { alreadyCompleted: result.alreadyCompleted }
                : {}),
              ...(waiting && result.matched.length === 0 && result.alreadyCompleted?.length
                ? { status: "already_completed" as const, taskIds: result.alreadyCompleted }
                : {}),
              ...(notes.length === 0 ? {} : { note: notes.join(" ") }),
            };
          }),
          Effect.mapError((cause) => {
            const failure = new OrchestratorMcpFailure({
              code:
                cause.reason === "unmatched"
                  ? "task_not_found"
                  : cause.reason === "unsupported" || cause.reason === "user_action_unsupported"
                    ? "invalid_request"
                    : "orchestration_error",
              message: cause.message,
            });
            // The agent reads one failure; analytics also learns whether the id was ever a task.
            return cause.unmatchedKind === undefined
              ? failure
              : Object.defineProperty(failure, ToolFailures.FailureCode, {
                  value: UNMATCHED_WAIT_CODES[cause.unmatchedKind],
                });
          }),
        );
    }),
  ),
  schedule_task: McpToolAccess.either(
    (input) => input.scheduledTaskId === undefined,
    McpToolAccess.startsThreads(
      () => ({}),
      ({ prompt, schedule, ...input }) =>
        Effect.gen(function* () {
          if (prompt === undefined || schedule === undefined) {
            return yield* new OrchestratorMcpFailure({
              code: "invalid_request",
              message: "A new scheduled task needs `prompt` and `schedule`.",
            });
          }
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          // t4 fork: a task posted into a thread is a wake - t4's limits and
          // its "WAKE (scheduled …)" header (t4/wakes.ts).
          const t4Enabled = Option.isSome(yield* Effect.serviceOption(T4Config.T4ServerConfig));
          const { caller } = yield* readCaller();
          const wakeSchedule = schedule as Wakes.WakeSchedule;
          const boundThreadId =
            input.threadId ??
            ((input.bindToCurrentThread ??
            (caller !== undefined && (input.projectId ?? caller.projectId) === caller.projectId))
              ? caller?.id
              : undefined);
          if (!t4Enabled || boundThreadId === undefined || wakeSchedule.type === "webhook") {
            return yield* service.scheduleTask(scope, { ...input, prompt, schedule });
          }
          const scheduledTasks = yield* ScheduledTasks.ScheduledTaskService;
          const { tasks } = yield* scheduledTasks.list().pipe(Effect.mapError(unavailable));
          const pending = tasks.filter(
            (task) => task.threadId === boundThreadId && task.enabled && task.nextRunAt !== null,
          ).length;
          const now = yield* Clock.currentTimeMillis;
          const refused =
            Wakes.wakeNoteRefusal(prompt) ?? Wakes.wakeRefusal(wakeSchedule, pending, now);
          if (refused !== undefined) {
            return yield* new OrchestratorMcpFailure({ code: "invalid_request", message: refused });
          }
          const derivedTitle = prompt.split("\n")[0]?.trim() ?? "";
          return yield* service.scheduleTask(scope, {
            ...input,
            schedule,
            title: input.title ?? (derivedTitle.length > 0 ? derivedTitle.slice(0, 80) : "Wake"),
            prompt: Wakes.wakePrompt({
              note: prompt,
              scheduledAtLabel: `${DateTime.formatIso(DateTime.makeUnsafe(now)).slice(0, 16).replace("T", " ")} UTC`,
              byTitle: caller?.title,
              recurring: wakeSchedule.type !== "once",
            }),
          });
        }),
      // A scheduled run starts long after its caller, with nothing to carry the link.
      { refused: "schedule tasks in this environment" },
    ),
    McpToolAccess.writes(
      ({
        scheduledTaskId,
        prompt,
        title,
        schedule,
        enabled,
        freshSession,
        bindToCurrentThread,
        sendMode,
      }) =>
        Effect.gen(function* () {
          if (scheduledTaskId === undefined) return yield* Effect.die("unreachable");
          // t4 fork: the same cap on a wake's note when it is rewritten.
          const tooLong = prompt === undefined ? undefined : Wakes.wakeNoteRefusal(prompt);
          if (tooLong !== undefined) {
            return yield* new OrchestratorMcpFailure({ code: "invalid_request", message: tooLong });
          }
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service.updateScheduledTask(scope, {
            scheduledTaskId,
            prompt,
            title,
            schedule,
            enabled,
            freshSession,
            bindToCurrentThread,
            sendMode,
          });
        }),
    ),
  ),
  list_scheduled_tasks: McpToolAccess.reads(({ all, finished, ...input }) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      const result = yield* service.listScheduledTasks(scope, input);
      // t4 fork (AI-93): one task in full by id; list rows are compact.
      if (input.scheduledTaskId !== undefined) return { tasks: [], task: result.tasks[0] };
      // t4 fork: a thread sees its own pending tasks unless it asks for all.
      const { caller } = yield* readCaller();
      if (all === true || caller === undefined || input.projectId !== undefined) {
        const ran = (task: (typeof result.tasks)[number]) =>
          task.schedule.type === "once" && task.nextRunAt === null;
        const left = finished === true ? 0 : result.tasks.filter(ran).length;
        const rows = OrchestratorMcpService.scheduledTaskRows(
          left === 0 ? result.tasks : result.tasks.filter((task) => !ran(task)),
        );
        if (left === 0) return rows;
        const note = `${left} one-shot task${left === 1 ? "" : "s"} that already ran left out - pass \`finished\` to include them.`;
        return { ...rows, more: rows.more === undefined ? note : `${rows.more} ${note}` };
      }
      return OrchestratorMcpService.scheduledTaskRows(
        result.tasks.filter((task) => task.boundThreadId === caller.id && task.nextRunAt !== null),
      );
    }),
  ),
  delete_scheduled_task: McpToolAccess.writes((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.deleteScheduledTask(scope, input);
    }),
  ),
  request_secret: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.requestSecret(scope, input);
    }),
  ),
  create_threads: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.createThreads(scope, input);
    }),
  ),
  t3_thread_list: McpToolAccess.afterForwarding(
    McpToolAccess.readsHistory((input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.listThreads(scope, input);
      }),
    ),
    (_input, _environmentId, listed) =>
      Effect.map(groupsHidden, (hidden) =>
        hidden ? { ...listed, threads: listed.threads.map(withoutGroup) } : listed,
      ),
  ),
  t3_thread_read: McpToolAccess.afterForwarding(
    McpToolAccess.readsHistory((input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.readThread(scope, input);
      }),
    ),
    (_input, _environmentId, read) =>
      Effect.map(groupsHidden, (hidden) =>
        hidden ? { ...read, thread: withoutGroup(read.thread) } : read,
      ),
  ),
  t3_thread_update: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* ThreadMetadataMcpService.ThreadMetadataMcpService;
        return yield* service.update(scope, input);
      }),
  ),
  t3_thread_send: McpToolAccess.afterForwarding(
    McpToolAccess.writesThreads(
      (input) => [input.threadId],
      (input) =>
        Effect.gen(function* () {
          const scope = yield* McpInvocationContext.McpInvocationContext;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          // t4 fork: a message from another thread carries t4's sender header
          // and delivery notes; archived targets are refused (T4Delivery).
          const t4 = yield* Effect.serviceOption(T4Delivery.T4Delivery);
          const { caller, threads } = yield* readCaller();
          if (Option.isSome(t4) && caller !== undefined && caller.id !== input.threadId) {
            const target = yield* threads
              .getThreadShell(input.threadId)
              .pipe(Effect.mapError(unavailable));
            if (target !== null) {
              // t4 fork: a plain message from another thread waits for a running turn
              // to end instead of cutting the command it runs; `steer`/`restart` cut in (AI-93).
              // A steer to an idle thread has nothing to cut into, so it queues (AI-125).
              const mode =
                (input.mode ?? "auto") === "auto" || (input.mode === "steer" && !isRunning(target))
                  ? ("queue" as const)
                  : input.mode;
              const message = yield* t4.value
                .decorate({ sender: caller, target, text: input.message, queued: mode === "queue" })
                .pipe(
                  Effect.mapError(
                    (error) =>
                      new OrchestratorMcpFailure({
                        code: "thread_not_sendable",
                        message: error.message,
                      }),
                  ),
                );
              return yield* service.sendToThread(scope, { ...input, message, mode });
            }
          }
          return yield* service.sendToThread(scope, input);
        }),
    ),
    // There the thread's parent is here, so only this side can make a follow-up a task.
    (input, environmentId, sent) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const remote = yield* RemoteDelegation.RemoteDelegation;
        return yield* remote.followUp(scope, environmentId, input, sent);
      }),
  ),
  t3_thread_wait: McpToolAccess.reads((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const service = yield* OrchestratorMcpService.OrchestratorMcpService;
      return yield* service.waitForThread(scope, input);
    }),
  ),
  t3_thread_handoff: McpToolAccess.writesThreads(
    () => [],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const handoff = yield* ThreadHandoff.ThreadHandoff;
        // An agent only asks: the user confirms in the thread and picks the machine.
        const proposed = yield* handoff
          .propose(scope, {
            environmentId: input.environmentId,
            projectId: input.projectId,
            continuationPrompt: input.continuationPrompt,
          })
          .pipe(
            Effect.mapError(
              (error) =>
                new OrchestratorMcpFailure({
                  code:
                    error.reason === "not_found"
                      ? "thread_not_found"
                      : error.reason === "refused"
                        ? "invalid_request"
                        : "orchestration_error",
                  message: error.message,
                }),
            ),
          );
        return {
          state: "proposed" as const,
          environmentId: proposed.environmentId ?? null,
          label: proposed.label ?? null,
          message: `The user was asked to confirm the move${
            proposed.label === undefined ? "" : ` to ${proposed.label}`
          } in a card. End your turn: the thread moves if they accept and stays here if they decline. Do not ask again.`,
        };
      }),
  ),
  t3_environment_links: McpToolAccess.reads(() =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const forwarding = yield* PeerForwarding.PeerForwarding;
      return yield* forwarding.links(scope);
    }),
  ),
  // A link lets every agent here reach the other environment, so it is an
  // environment setting: full access, and never for linked work.
  t3_environment_link: McpToolAccess.writesEnvironment((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const requests = yield* PeerLinkRequests.PeerLinkRequests;
      return yield* requests.request(scope, input);
    }),
  ),
  t3_environment_unlink: McpToolAccess.writesEnvironment(({ environmentId }) =>
    Effect.gen(function* () {
      const links = yield* PeerLinks.PeerLinks;
      const result = yield* links
        .unlink(environmentId)
        .pipe(
          Effect.mapError(
            (error) =>
              new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message }),
          ),
        );
      return { environmentId, ...result };
    }),
  ),
  t3_thread_interrupt: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.interruptThread(scope, input);
      }),
  ),
  t3_thread_force_stop: McpToolAccess.writesThreads(
    (input) => [input.threadId],
    (input) =>
      Effect.gen(function* () {
        const scope = yield* McpInvocationContext.McpInvocationContext;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        return yield* service.forceStopThread(scope, input);
      }),
  ),
} satisfies McpToolAccess.Handlers<typeof OrchestratorToolkit.tools>;

export const layer = McpToolAccess.toLayer(OrchestratorToolkit, handlers);
