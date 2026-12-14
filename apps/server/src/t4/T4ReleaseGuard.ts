/** t4 fork: a hold belongs to a PR. A thread may owe several releases and be busy on another. */
import { ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import { describeHold, dueAt, prOfHandoff } from "./T4Releases.ts";
import { releaseMerges } from "./T4ReleaseWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Store from "./T4Store.ts";
import { isRetired, isRunning, lastActivityMs, stateOf } from "./T4Threads.ts";

const HOUR = 3600_000;
const DAY = 24 * HOUR;
type Row = T4Store.T4ReleaseRow;

export const onlyHeld = (
  queue: ReadonlyArray<Pick<Row, "ownerThreadId" | "state" | "dependency">>,
  ownerThreadId: string,
) => {
  const mine = queue.filter(
    (row) => row.ownerThreadId === ownerThreadId && row.state !== "shipped",
  );
  return mine.length > 0 && mine.every((row) => row.state === "held" && !row.dependency);
};

interface Obligation {
  readonly key: string;
  readonly label: string;
  readonly since: number;
  readonly ready: boolean;
}

const obligations = (
  manager: string,
  queue: ReadonlyArray<Row>,
  world: T4Ledger.T4World,
  scheduled: ReadonlyArray<{ threadId: string; text: string }>,
  merged: ReadonlyMap<number, number>,
  now: number,
) => {
  const owed = world.live.filter((entry) => entry.toThreadId === manager);
  const list: Obligation[] = [];
  const paused = (id: string | null) => {
    const owner = id ? world.byId.get(id) : undefined;
    return (
      owner &&
      (isRetired(owner) || owner.pendingRuntimeRequest || stateOf(owner, now) === "snoozed")
    );
  };
  const future = (pr: number, owner?: string | null) =>
    scheduled.some(
      (task) =>
        (task.threadId === manager || task.threadId === owner) &&
        new RegExp(`#${pr}\\b`).test(task.text),
    );
  for (const row of queue) {
    const d = row.dependency;
    if (!d || d.managerThreadId !== manager || paused(row.ownerThreadId) || dueAt(d) > now)
      continue;
    if (future(row.pr, row.ownerThreadId)) continue;
    list.push({
      key: `hold:${d.id}:${d.outcome ?? "pending"}`,
      label: `#${row.pr}: ${describeHold(row)}`,
      since: dueAt(d),
      ready: !!d.outcome,
    });
  }
  // Only release assignments to the recorded owner count. A done + ask
  // may leave this as the only live direction of the handoff.
  const assignments = new Set<number>();
  for (const entry of world.live) {
    if (entry.kind !== "handoff" || entry.fromThreadId !== manager) continue;
    const pr = prOfHandoff(entry.summary);
    if (!pr || assignments.has(pr) || future(pr, entry.toThreadId) || paused(entry.toThreadId))
      continue;
    const row = queue.find(
      (r) => r.projectId === entry.projectId && r.pr === pr && r.ownerThreadId === entry.toThreadId,
    );
    if (!row || row.state === "held" || row.state === "shipped") continue;
    assignments.add(pr);
    const since = Math.max(
      Date.parse(entry.updatedAt ?? entry.createdAt),
      Date.parse(row.updatedAt),
    );
    list.push({
      key: `assignment:${entry.id}:${pr}:${since}`,
      since,
      ready: false,
      label: `#${pr} unanswered release assignment to "${world.byId.get(entry.toThreadId)?.title ?? row.ownerTitle ?? entry.toThreadId}"`,
    });
  }
  for (const entry of owed) {
    if (onlyHeld(queue, entry.fromThreadId) || paused(entry.fromThreadId)) continue;
    const mine = queue.filter((row) => row.ownerThreadId === entry.fromThreadId);
    const at = Date.parse(entry.updatedAt ?? entry.createdAt);
    if (!mine.length) {
      const pr = /#(\d+)\b/.exec(entry.summary)?.[1];
      if (pr && future(Number(pr), entry.fromThreadId)) continue;
      list.push({
        key: `ask:${entry.id}:${at}`,
        since: at,
        ready: false,
        label: `"${entry.fromTitle}"`,
      });
    }
    for (const row of mine) {
      if (
        row.state === "held" ||
        row.state === "shipped" ||
        future(row.pr, row.ownerThreadId) ||
        assignments.has(row.pr)
      )
        continue;
      const since = Date.parse(row.updatedAt);
      list.push({
        key: `pr:${row.pr}:${row.ownerThreadId}:${since}`,
        since,
        ready: false,
        label: `#${row.pr} ${row.state} (${entry.fromTitle})`,
      });
    }
  }
  for (const row of queue) {
    const since = merged.get(row.pr);
    if (
      since === undefined ||
      assignments.has(row.pr) ||
      now - since < DAY ||
      paused(row.ownerThreadId) ||
      future(row.pr, row.ownerThreadId) ||
      owed.some((entry) => entry.fromThreadId === row.ownerThreadId)
    )
      continue;
    list.push({
      key: `merge:${row.pr}:${since}`,
      since,
      ready: false,
      label: `PR #${row.pr} merged and no production deploy contains it yet.`,
    });
  }
  return list;
};

export const sweep = Effect.gen(function* () {
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const runWatch = yield* T4RunWatch.T4RunWatch;
  const scheduled = yield* ScheduledTasks.ScheduledTaskService;
  const world = yield* ledger.world();
  const now = yield* Clock.currentTimeMillis;
  const assigned = yield* store.releaseManagers();
  const managers = world.threads.filter(
    (thread) =>
      ledger.isReleaseManager(world, thread) &&
      (assigned.get(thread.projectId) ?? thread.id) === thread.id &&
      !isRetired(thread) &&
      !thread.pendingRuntimeRequest &&
      stateOf(thread, now) !== "snoozed",
  );
  if (!managers.length) return;
  const watching = yield* runWatch.watchingThreads;
  const { tasks } = yield* scheduled.list();
  const upcoming = (list: typeof tasks) =>
    list
      .filter(
        (task) =>
          task.threadId &&
          task.enabled &&
          task.nextRunAt !== null &&
          Date.parse(String(task.nextRunAt)) > now,
      )
      .map((task) => ({ threadId: task.threadId!, text: `${task.title} ${task.prompt}` }));
  const future = upcoming(tasks);
  for (const rm of managers) {
    const queue = yield* store.releaseQueue({ projectId: rm.projectId });
    const items = obligations(rm.id, queue, world, future, yield* releaseMerges(queue), now);
    if (!items.length) continue;
    const prefix = `release-guard:${rm.id}`;
    const dailyKey = prefix + ":daily";
    const marks = yield* store.metaValues([
      prefix,
      dailyKey,
      ...items.map((item) => prefix + ":" + item.key),
    ]);
    const elapsed = (key: string) => now - Number(marks.get(key) ?? -Infinity);
    const idle = !isRunning(rm) && now - lastActivityMs(rm) >= 10 * 60_000;
    const daily = elapsed(dailyKey) >= DAY;
    const due = items.flatMap((item) => {
      const last = marks.get(prefix + ":" + item.key);
      const age = now - item.since;
      const phase =
        item.ready && !last
          ? "ready"
          : age >= DAY
            ? daily
              ? "daily"
              : undefined
            : age >= 2 * HOUR && (!last || last === "ready")
              ? "reminder"
              : undefined;
      return phase ? [{ ...item, phase }] : [];
    });
    // Preserve fast recovery for a newly abandoned handoff with no wake at all.
    const early = items.filter(
      (item) => !item.key.startsWith("hold:") && now - item.since < 2 * HOUR,
    );
    const abandoned =
      !due.length &&
      early.length &&
      idle &&
      elapsed(prefix) >= HOUR &&
      !watching.has(rm.id) &&
      !future.some((task) => task.threadId === rm.id) &&
      !world.live.some((e) => e.fromThreadId === rm.id);
    if (!due.length && !abandoned) continue;
    const selected = abandoned ? early : due;
    const text = abandoned
      ? `t4: you still owe ${early.length} release${early.length === 1 ? "" : "s"} (${early.map((e) => e.label).join("; ")}) and nothing is set to wake you. Check the release and set a workflow watch if it is still running.`
      : `t4 release follow-up. Recheck each blocker and the user's latest instructions. This grants no merge approval. Record the next state or blocker in release_queue.\n` +
        due
          .map(
            (item) =>
              `- ${item.phase === "daily" ? "Open over 24 hours" : item.phase === "ready" ? "Dependency changed" : "No progress for 2 hours"}: ${item.label}`,
          )
          .join("\n");
    const fresh = yield* threads.getThreadShell(ThreadId.make(rm.id));
    if (
      !fresh ||
      isRetired(fresh) ||
      fresh.pendingRuntimeRequest ||
      stateOf(fresh, now) === "snoozed" ||
      (isRunning(fresh) && abandoned)
    )
      continue;
    const stillCurrent = Effect.gen(function* () {
      const latest = yield* ledger.world();
      const current = yield* store.releaseQueue({ projectId: rm.projectId });
      const assignedTo = (yield* store.releaseManagers()).get(rm.projectId);
      if (!ledger.isReleaseManager(latest, fresh) || (assignedTo && assignedTo !== rm.id))
        return false;
      const valid = obligations(
        rm.id,
        current,
        latest,
        upcoming((yield* scheduled.list()).tasks),
        yield* releaseMerges(current),
        now,
      );
      return selected.every((item) => valid.some((v) => v.key === item.key));
    }).pipe(
      Effect.provideService(T4Store.T4Store, store),
      Effect.orElseSucceed(() => false),
    );
    const sent = yield* delivery
      .deliver({
        target: fresh,
        text,
        patient: true,
        force: true,
        createdBy: "system",
        creationSource: "server",
        deliveryKey: abandoned
          ? `idle:${marks.get(prefix) ?? "first"}`
          : due
              .map(
                (item) =>
                  item.key +
                  ":" +
                  item.phase +
                  (item.phase === "daily" ? (marks.get(dailyKey) ?? "") : ""),
              )
              .join(","),
        stillCurrent,
      })
      .pipe(Effect.isSuccess);
    if (!sent) continue;
    yield* store.setMeta(prefix, String(now));
    if (due.some((item) => item.phase === "daily")) yield* store.setMeta(dailyKey, String(now));
    for (const item of due) yield* store.setMeta(prefix + ":" + item.key, item.phase);
  }
}).pipe(Effect.ignoreCause({ log: true }));
