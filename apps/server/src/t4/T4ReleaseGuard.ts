/** t4 fork: a hold belongs to a PR. A thread may owe several releases and be busy on another. */
import { type OrchestrationV2ThreadShell, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReleaseAlert from "./T4ReleaseAlert.ts";
import { describeHold, dueAt } from "./rmBrief.ts";
import { prsOfHandoff } from "./T4Releases.ts";
import { releaseMerges } from "./T4ReleaseWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Store from "./T4Store.ts";
import {
  hasBlockingRuntimeRequest,
  isRetired,
  isRunning,
  isSnoozed,
  lastActivityMs,
} from "./T4Threads.ts";

const HOUR = 3600_000;
const DAY = 24 * HOUR;
type Row = T4Store.T4ReleaseRow;

const rmHasNonSecretCard = (t: {
  readonly pendingRuntimeRequest?: OrchestrationV2ThreadShell["pendingRuntimeRequest"];
}) => t.pendingRuntimeRequest != null && t.pendingRuntimeRequest.userOnly !== true;

export const onlyHeld = (
  queue: ReadonlyArray<Pick<Row, "ownerThreadId" | "state" | "dependency" | "userPause">>,
  ownerThreadId: string,
) => {
  const mine = queue.filter(
    (row) => row.ownerThreadId === ownerThreadId && row.state !== "shipped",
  );
  return mine.length > 0 && mine.every((row) => row.state === "held" && row.userPause === true);
};

interface Obligation {
  readonly key: string;
  readonly label: string;
  readonly since: number;
  readonly ready: boolean;
  readonly dailyOnly?: boolean;
}

const loadBlockers = Effect.fn("t4.T4ReleaseGuard.loadBlockers")(function* (
  projectId: string | undefined,
  queue: ReadonlyArray<Row>,
) {
  const store = yield* T4Store.T4Store;
  const map = new Map<string, Row>();
  for (const row of queue) map.set(`${row.projectId}:${row.pr}`, row);
  const extraProjects = new Set<string>();
  for (const row of queue) {
    const b = row.dependency?.blockedBy;
    if (b && "pr" in b && b.project !== projectId && b.project !== row.projectId) {
      extraProjects.add(b.project);
    }
  }
  for (const pid of extraProjects) {
    const other = yield* store.releaseQueue({ projectId: pid });
    for (const row of other) map.set(`${row.projectId}:${row.pr}`, row);
  }
  return map;
});

const obligations = (
  manager: string,
  queue: ReadonlyArray<Row>,
  blockers: ReadonlyMap<string, Row>,
  world: T4Ledger.T4World,
  scheduled: ReadonlyArray<{ threadId: string; text: string }>,
  merged: ReadonlyMap<number, number>,
  now: number,
) => {
  const owed = world.live.filter((entry) => entry.toThreadId === manager);
  const list: Obligation[] = [];
  const paused = (id: string | null) => {
    const owner = id ? world.byId.get(id) : undefined;
    return owner && (isRetired(owner) || hasBlockingRuntimeRequest(owner) || isSnoozed(owner, now));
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
    if (d.outcome) {
      list.push({
        key: `hold:${d.id}:${d.outcome}`,
        label: `#${row.pr}: ${describeHold(row)}`,
        since: dueAt(d),
        ready: true,
      });
      continue;
    }
    if ("pr" in d.blockedBy) {
      const blockedPr = d.blockedBy.pr;
      const blocker =
        blockers.get(`${d.blockedBy.project}:${blockedPr}`) ??
        (row.projectId === undefined ? queue.find((r) => r.pr === blockedPr) : undefined);
      const bareHeld =
        blocker !== undefined &&
        blocker.state === "held" &&
        !blocker.dependency &&
        !blocker.userPause;
      const untracked = blocker === undefined || blocker.state === "shipped";
      if (bareHeld || untracked) {
        list.push({
          key: `hold:${d.id}:blocked-untracked`,
          label: `#${row.pr}: ${describeHold(row)} (blocker #${d.blockedBy.pr} is ${bareHeld ? "held without blockedBy or userPause" : blocker?.state === "shipped" ? "already shipped" : "not in release_queue"})`,
          since: dueAt(d),
          ready: true,
        });
      } else {
        // Blocker PR is open and tracked in release_queue: T3 wakes immediately when it ships
        // or drops, so only check daily instead of churning every 2 hours (AI-500).
        list.push({
          key: `hold:${d.id}:pending`,
          label: `#${row.pr}: ${describeHold(row)}`,
          since: dueAt(d),
          ready: false,
          dailyOnly: true,
        });
      }
      continue;
    }
    list.push({
      key: `hold:${d.id}:pending`,
      label: `#${row.pr}: ${describeHold(row)}`,
      since: dueAt(d),
      ready: false,
    });
  }
  // Only release assignments to the recorded owner count. A done + ask
  // may leave this as the only live direction of the handoff. Check every PR
  // reference in the summary so an unrelated leading mention does not hide the owner's PR.
  const assignments = new Set<number>();
  for (const entry of world.live) {
    if (entry.kind !== "handoff" || entry.fromThreadId !== manager) continue;
    const prs = prsOfHandoff(entry.summary);
    if (prs.length === 0 || paused(entry.toThreadId)) continue;
    for (const pr of prs) {
      if (assignments.has(pr) || future(pr, entry.toThreadId)) continue;
      const row = queue.find(
        (r) =>
          r.projectId === entry.projectId && r.pr === pr && r.ownerThreadId === entry.toThreadId,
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
        row.state === "shipped" ||
        (row.state === "held" && (row.dependency !== undefined || row.userPause === true)) ||
        future(row.pr, row.ownerThreadId) ||
        assignments.has(row.pr)
      )
        continue;
      const since = Date.parse(row.updatedAt);
      if (row.state === "held") {
        list.push({
          key: `bare-hold:${row.pr}:${row.ownerThreadId}:${since}`,
          since,
          ready: true,
          label: `#${row.pr} held without blockedBy or userPause (${entry.fromTitle}): record blockedBy + nextAction, userPause: true, or advance`,
        });
        continue;
      }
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
  const config = Option.getOrElse(
    yield* Effect.serviceOption(T4Config.T4ServerConfig),
    () => T4Config.defaultT4ServerConfig,
  );
  const now = yield* Clock.currentTimeMillis;
  yield* T4ReleaseAlert.deliverHeldNotes({ store, delivery, threads, now }).pipe(
    Effect.ignoreCause({ log: true }),
  );
  const assigned = yield* store.releaseManagers();
  const titledWorld = yield* ledger.world({
    location: "active",
    titlePrefix: config.releaseManagerTitlePrefix,
    excludeSubagents: true,
  });
  const candidateById = new Map(titledWorld.byId);
  const missingRmIds = [...new Set(assigned.values())]
    .filter((id) => !candidateById.has(id))
    .map((id) => ThreadId.make(id));
  if (missingRmIds.length > 0) {
    const extraRms = yield* ledger.world({ location: "active", threadIds: missingRmIds });
    for (const thread of extraRms.threads) candidateById.set(thread.id, thread);
  }
  const managers = [...candidateById.values()].filter(
    (thread) =>
      ledger.isReleaseManager(titledWorld, thread) &&
      (assigned.get(thread.projectId) ?? thread.id) === thread.id &&
      !isRetired(thread) &&
      !rmHasNonSecretCard(thread) &&
      !isSnoozed(thread, now),
  );
  if (!managers.length) return;
  const queues = new Map<string, ReadonlyArray<Row>>();
  const extraThreadIds = new Set<ThreadId>();
  for (const rm of managers) {
    extraThreadIds.add(rm.id);
    const queue = yield* store.releaseQueue({ projectId: rm.projectId });
    queues.set(rm.id, queue);
    for (const row of queue) {
      if (row.ownerThreadId != null) extraThreadIds.add(ThreadId.make(row.ownerThreadId));
    }
  }
  const world = yield* ledger.worldForOpenHandoffs({
    includeArchived: true,
    extraThreadIds: [...extraThreadIds],
  });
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
    const queue = queues.get(rm.id) ?? [];
    const reconciled = yield* T4ReleaseAlert.reconcileReleaseManager({
      rm,
      queue,
      world,
      store,
      delivery,
      threads,
      now,
    });
    if (reconciled.suppressFollowUp || T4ReleaseAlert.shouldSuppressReleaseGuardFollowUp(rm, now)) {
      continue;
    }
    const blockers = yield* loadBlockers(rm.projectId, queue);
    const items = obligations(
      rm.id,
      queue,
      blockers,
      world,
      future,
      yield* releaseMerges(queue),
      now,
    );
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
      const isReadyMark = last === "ready" || last?.startsWith("ready:") === true;
      const readyAt = last?.startsWith("ready:") ? Number(last.slice(6)) : item.since;
      const reminderAge = isReadyMark ? now - Math.max(item.since, readyAt) : age;
      const phase =
        item.ready && !last
          ? "ready"
          : age >= DAY
            ? daily && (!isReadyMark || reminderAge >= 2 * HOUR)
              ? "daily"
              : undefined
            : !item.dailyOnly && reminderAge >= 2 * HOUR && (!last || isReadyMark)
              ? "reminder"
              : undefined;
      return phase ? [{ ...item, phase }] : [];
    });
    // Preserve fast recovery for a newly abandoned handoff with no wake at all.
    const early = items.filter(
      (item) =>
        !item.key.startsWith("hold:") &&
        !item.key.startsWith("bare-hold:") &&
        now - item.since < 2 * HOUR,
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
              `- ${item.phase === "daily" ? "Open over 24 hours" : item.phase === "ready" ? (item.key.startsWith("bare-hold:") ? "Untracked hold" : "Dependency changed") : "No progress for 2 hours"}: ${item.label}`,
          )
          .join("\n");
    const fresh = yield* threads.getThreadShell(ThreadId.make(rm.id));
    if (
      !fresh ||
      isRetired(fresh) ||
      rmHasNonSecretCard(fresh) ||
      isSnoozed(fresh, now) ||
      (isRunning(fresh) && abandoned)
    )
      continue;
    const stillCurrent = Effect.gen(function* () {
      const current = yield* store.releaseQueue({ projectId: rm.projectId });
      const currentBlockers = yield* loadBlockers(rm.projectId, current);
      const assignedTo = (yield* store.releaseManagers()).get(rm.projectId);
      const ownerIds = current.flatMap((row) =>
        row.ownerThreadId == null ? [] : [ThreadId.make(row.ownerThreadId)],
      );
      const latest = yield* ledger.worldForOpenHandoffs({
        includeArchived: true,
        ...(rm.projectId === undefined ? {} : { projectId: rm.projectId }),
        extraThreadIds: [fresh.id, ...ownerIds],
      });
      if (!ledger.isReleaseManager(latest, fresh) || (assignedTo && assignedTo !== rm.id))
        return false;
      const valid = obligations(
        rm.id,
        current,
        currentBlockers,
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
    for (const item of due)
      yield* store.setMeta(
        prefix + ":" + item.key,
        item.phase === "ready" ? `ready:${now}` : item.phase,
      );
  }
}).pipe(Effect.ignoreCause({ log: true }));
