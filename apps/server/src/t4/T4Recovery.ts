/** t4 fork: an unanswered assignment can be the only thing keeping two idle agents waiting. */
// @effect-diagnostics-next-line nodeBuiltinImport:off -- The selector needs a synchronous, opaque incident id.
import * as NodeCrypto from "node:crypto";

import {
  CommandId,
  MessageId,
  type OrchestrationV2ThreadShell,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { T4RecoveryCheck } from "../orchestration-v2/Orchestrator.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Receipts from "../persistence/OrchestrationCommandReceipts.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import {
  afterDeferral,
  type CompletionIntent,
  readCompletionIntents,
  scopeDeferred,
} from "./T4ThreadContext.ts";
import { lastActivityMs, stateOf } from "./T4Threads.ts";

const quietMs = 10 * 60_000;
const watchWarning = "recovery-invalid-watches";
const digest = Schema.String.check(Schema.isPattern(/^[0-9a-f]{64}$/));
const decodeArmed = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.NonEmptyArray(digest)));
const outcome = Schema.Struct({
  reason: Schema.Literals(["scope", "verification"]),
  revision: Schema.NonEmptyString,
  goal: Schema.optionalKey(
    Schema.Struct({
      digest,
      only: Schema.Boolean,
      active: Schema.Boolean,
    }),
  ),
});
const decodeOutcome = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ ...outcome.fields, version: Schema.Literal(1) })),
);

interface Member {
  readonly id: string;
  readonly blocked: boolean;
  readonly ciWatch?: boolean;
  readonly pm?: boolean;
  readonly outcome?: typeof outcome.Type;
}
type Edge = Pick<T4Store.T4Handoff, "id" | "fromThreadId" | "toThreadId">;
export interface RecoveryFacts {
  readonly threads: ReadonlyArray<Member>;
  readonly handoffs: ReadonlyArray<Edge>;
}
export interface Recovery {
  readonly threadId: string;
  readonly reason: "scope" | "verification" | "handoff" | "cycle";
  readonly incident: string;
  readonly members: ReadonlyArray<string>;
}

function pickOwner(
  members: ReadonlyArray<Member>,
  outgoing: Map<string, Edge[]>,
  incoming: Map<string, Edge[]>,
) {
  // Only direct, separate PM assignments establish that another leaf's CI
  // cannot answer this one. A chain, cycle or cross-link may really be waiting.
  if (members.some((member) => member.ciWatch)) {
    const pm = members.find((member) => member.pm && !incoming.has(member.id));
    if (
      !pm ||
      pm.ciWatch ||
      !members.every(
        (member) =>
          member === pm ||
          (!outgoing.has(member.id) &&
            incoming.get(member.id)?.length === 1 &&
            incoming.get(member.id)?.[0]?.fromThreadId === pm.id),
      )
    )
      return;
  }
  const leaf = members.find((member) => !member.ciWatch && !outgoing.has(member.id));
  if (leaf) return { owner: leaf, debt: incoming.get(leaf.id)?.[0] };
  if (members.some((member) => !outgoing.has(member.id))) return;
  // Every path now ends in a cycle. Only a member of the cycle can break it.
  const path = new Map<string, number>();
  let id = members[0]!.id;
  while (!path.has(id)) {
    path.set(id, path.size);
    id = outgoing.get(id)![0]!.toThreadId;
  }
  const start = path.get(id)!;
  const owner = members.find((member) => (path.get(member.id) ?? -1) >= start)!;
  const debt = incoming
    .get(owner.id)!
    .find(
      (edge) =>
        (path.get(edge.fromThreadId) ?? -1) >= start &&
        outgoing.get(edge.fromThreadId)![0] === edge,
    );
  return { owner, debt };
}

export function selectRecoveries(facts: RecoveryFacts): ReadonlyArray<Recovery> {
  const byId = new Map(facts.threads.map((member) => [member.id, member]));
  const outgoing = new Map<string, Edge[]>();
  const incoming = new Map<string, Edge[]>();
  for (const edge of facts.handoffs.toSorted((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0))) {
    const { fromThreadId: from, toThreadId: to } = edge;
    if (!outgoing.has(from)) outgoing.set(from, []);
    if (!incoming.has(to)) incoming.set(to, []);
    outgoing.get(from)!.push(edge);
    incoming.get(to)!.push(edge);
  }
  const seen = new Set<string>();
  const recoveries: Recovery[] = [];
  for (const thread of facts.threads) {
    if (seen.has(thread.id)) continue;
    const ids = new Set([thread.id]);
    const members: Member[] = [];
    let blocked = false;
    for (const id of ids) {
      seen.add(id);
      const member = byId.get(id);
      if (!member || member.blocked) blocked = true;
      if (member) members.push(member);
      for (const edge of outgoing.get(id) ?? []) ids.add(edge.toThreadId);
      for (const edge of incoming.get(id) ?? []) ids.add(edge.fromThreadId);
    }
    if (blocked || members.length > T4Store.recoveryFamilyLimit) continue;
    members.sort(
      (a, b) => Number(!!b.pm) - Number(!!a.pm) || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0),
    );
    const choice = pickOwner(members, outgoing, incoming);
    if (!choice) continue;
    const { owner, debt } = choice;
    if (!debt && !owner.outcome) continue;
    // A notice, a repeated ask, or work elsewhere in the family must not rearm this obligation.
    const incident = NodeCrypto.createHash("sha256")
      .update(JSON.stringify([owner.id, debt?.id, debt ? undefined : owner.outcome?.revision]))
      .digest("hex");
    recoveries.push({
      threadId: owner.id,
      reason: debt ? (outgoing.has(owner.id) ? "cycle" : "handoff") : owner.outcome!.reason,
      incident,
      members: members.map((member) => member.id),
    });
  }
  return recoveries.sort((a, b) =>
    a.threadId < b.threadId ? -1 : a.threadId > b.threadId ? 1 : 0,
  );
}

function activeGoalId(shell: OrchestrationV2ThreadShell) {
  if (shell.goal?.status !== "active") return;
  return NodeCrypto.createHash("sha256")
    .update(JSON.stringify([shell.id, shell.activeProviderThreadId, shell.goal.objective]))
    .digest("hex");
}

function blocked(shell: OrchestrationV2ThreadShell, now: number, sameGoal: boolean) {
  return (
    shell.deletedAt !== null ||
    stateOf(shell, now) !== "idle" ||
    (shell.status !== "idle" && shell.status !== "completed") ||
    shell.activityRunStatus != null ||
    shell.latestRunStopRequested ||
    shell.limitRecovery != null ||
    shell.lastErrorClass === "usage_limit" ||
    (shell.goal != null && shell.goal.status !== "complete" && !sameGoal) ||
    (shell.goal?.status === "active" &&
      shell.goal.tokenBudget != null &&
      (shell.goal.tokensUsed ?? 0) >= shell.goal.tokenBudget) ||
    shell.lineage.relationshipToParent === "subagent" ||
    shell.delegatedFrom !== undefined ||
    shell.blockedOnThreadWait ||
    shell.hasActionableProposedPlan ||
    (shell.pendingBackgroundTasks?.length ?? 0) > 0 ||
    (shell.runningSubagentCount ?? 0) > 0 ||
    now - lastActivityMs(shell) < quietMs
  );
}

// Held queues are omitted from the presented run. Read only the ids, never prompts or task bodies.
const busyThreads = Effect.fn("t4.recovery.busyThreads")(function* (ids: ReadonlyArray<string>) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ thread_id: string }>`
    SELECT thread_id FROM scheduled_tasks WHERE ${sql.in("thread_id", ids)} AND enabled = 1
      AND (next_run_at IS NOT NULL OR last_run_status = 'running' OR json_extract(schedule_json,'$.type') = 'webhook')
    UNION SELECT thread_id FROM orchestration_v2_projection_runs
      WHERE ${sql.in("thread_id", ids)} AND status IN ('queued','preparing','starting','running','waiting')
    UNION SELECT thread_id FROM orchestration_v2_effect_outbox
      WHERE ${sql.in("thread_id", ids)} AND status IN ('pending','running') AND effect_type = 'provider-runtime.continue'
    UNION SELECT thread_id FROM orchestration_v2_projection_subagents
      WHERE ${sql.in("thread_id", ids)} AND status IN ('pending','running','waiting')
    UNION SELECT thread_id FROM orchestration_v2_projection_turn_items
      WHERE ${sql.in("thread_id", ids)} AND type = 'user_message' AND status = 'pending'
  `.pipe(NodeSqliteClient.readOnly);
  return new Set(rows.map((row) => row.thread_id));
});

const candidates = Effect.fn("t4.recovery.candidates")(function* (ids: ReadonlyArray<string>) {
  const store = yield* T4Store.T4Store;
  const ledger = yield* T4Ledger.T4Ledger;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const snapshot = yield* threads.getShellSnapshot({
    location: "active",
    threadIds: ids.map((id) => ThreadId.make(id)),
  });
  const world = yield* ledger.world(snapshot.threads);
  const now = yield* Clock.currentTimeMillis;
  const markers = yield* store.metaValues([
    watchWarning,
    ...ids.map((id) => "completion-open:" + id),
  ]);
  const warned = markers.get(watchWarning);
  const { waiting, ciWatches, invalidWatchLists } = yield* store.recoveryWaits(ids);
  // A global watch without an owner could protect any family. Warn once across
  // retries and restarts, and rearm only after all lists are readable again.
  if (invalidWatchLists.length) {
    if (!warned && (yield* store.compareSetMeta(watchWarning, warned, "1"))) {
      yield* Effect.logWarning(
        "t4: owner recovery paused. Repair the listed watch arrays in t4_meta so every entry has a threadId. Recovery will resume automatically.",
        { lists: invalidWatchLists },
      );
    }
    return { world, choices: [] };
  }
  if (warned) yield* store.compareSetMeta(watchWarning, warned, "");
  const roles = yield* store.threadRoles(ids);
  const busy = yield* busyThreads(ids);
  const held = new Set<string>();
  // Only a positive retirement record explains an absent endpoint. A partial
  // snapshot must not turn the visible prefix of a chain into a stranded leaf.
  const missing = new Set<string>();
  for (const edge of world.open) {
    if (!world.byId.has(edge.fromThreadId)) missing.add(edge.fromThreadId);
    if (!world.byId.has(edge.toThreadId)) missing.add(edge.toThreadId);
  }
  if (missing.size) {
    const sql = yield* SqlClient.SqlClient;
    const retired = yield* sql<{
      thread_id: string;
    }>`SELECT thread_id FROM orchestration_v2_projection_threads
      WHERE ${sql.in("thread_id", [...missing])} AND (archived_at IS NOT NULL OR deleted_at IS NOT NULL)`.pipe(
      NodeSqliteClient.readOnly,
    );
    for (const row of retired) missing.delete(row.thread_id);
    for (const edge of world.open) {
      if (missing.has(edge.fromThreadId)) held.add(edge.toThreadId);
      if (missing.has(edge.toThreadId)) held.add(edge.fromThreadId);
    }
  }
  for (const edge of world.live) {
    const time = Date.parse(edge.updatedAt ?? edge.createdAt);
    if (!Number.isFinite(time) || now - time < quietMs) held.add(edge.toThreadId);
    // A peer's request cannot establish that a native goal needs to resume.
    if (
      world.byId.get(edge.fromThreadId)?.goal?.status === "active" ||
      world.byId.get(edge.toThreadId)?.goal?.status === "active"
    )
      held.add(edge.toThreadId);
  }
  const members = world.threads.map((shell) => {
    const id = shell.id;
    const marker = markers.get("completion-open:" + id);
    const pending = marker ? Option.getOrUndefined(decodeOutcome(marker)) : undefined;
    const goal = pending?.reason === "scope" ? pending.goal : undefined;
    const sameGoal = !!goal?.active && goal.digest === activeGoalId(shell);
    return {
      id,
      pm: roles.get(id) === "pm",
      ciWatch: ciWatches.has(id) || !!shell.pullRequests?.some((pr) => pr.watch !== undefined),
      blocked:
        blocked(shell, now, sameGoal) ||
        ledger.isReleaseManager(world, shell) ||
        T4Ledger.standingRoleOf(world, id) !== undefined ||
        held.has(id) ||
        waiting.has(id) ||
        busy.has(id) ||
        (!!marker && !pending),
      ...(pending && (!goal?.only || sameGoal) ? { outcome: pending } : {}),
    };
  });
  return { world, choices: selectRecoveries({ threads: members, handoffs: world.live }) };
});

const notice = {
  cycle:
    "The open handoffs form a cycle. Check t3_owed and answer the request that lets the other owner proceed, or identify the exact decision needed.",
  handoff:
    "An open request still needs your answer. Check t3_owed, then return the result or tell the requester exactly what blocks it.",
  scope:
    "A requested outcome remains open. Check the agreed scope, including any required release verification, and identify the next unfinished item.",
  verification:
    "Release verification remains open. Check the current release and report which requested outcome still needs verification.",
};

const claimSchema = Schema.fromJsonString(
  Schema.Struct({ attempt: Schema.Int, until: Schema.Number }),
);
const claimState = Schema.decodeUnknownOption(claimSchema);
const encodeClaim = Schema.encodeSync(claimSchema);
// When every linked issue was deferred, a later instruction is a separate
// obligation. Its identity must survive the next refusal rewriting the marker.
function keyOf(choice: Recovery, workAt?: string) {
  if (!workAt) return "recovery:" + choice.incident;
  return (
    "recovery:" +
    NodeCrypto.createHash("sha256")
      .update(JSON.stringify([choice.threadId, "after-deferral", workAt]))
      .digest("hex")
  );
}

function scopeClaimKey(
  choice: Recovery,
  intent: CompletionIntent | undefined,
  links: ReadonlyArray<T4Store.T4IssueLink>,
  prior: ReadonlyMap<string, string>,
) {
  if (
    !intent ||
    intent.intent === "pause" ||
    intent.intent === "stop" ||
    intent.intent === "accept"
  )
    return;
  // A later release can require verification during a wait, before the
  // owner's original issue-only refusal has been replaced.
  if (
    scopeDeferred(prior.get("completion-open:" + choice.threadId), intent, links) &&
    Option.isNone(decodeArmed(prior.get("completion-armed:" + choice.threadId)))
  )
    return;
  return keyOf(choice, afterDeferral(intent, links)?.at);
}

const releaseDeliveries = Effect.fn("t4.recovery.releaseDeliveries")(function* (
  ids: ReadonlyArray<string>,
) {
  const store = yield* T4Store.T4Store;
  const earliest = new Map<string, string>();
  const latest = new Map<string, string>();
  const rows = yield* store.releaseQueue({ shippedSince: "" });
  const wanted = new Set(ids);
  for (const row of rows) {
    if (!row.ownerThreadId || !wanted.has(row.ownerThreadId)) continue;
    let start: string | undefined;
    for (const candidate of [row.queuedAt, row.mergedAt, row.stagedAt, row.shippedAt]) {
      if (candidate && (!start || candidate < start)) start = candidate;
    }
    if (!start) continue;
    const priorEarliest = earliest.get(row.ownerThreadId);
    if (!priorEarliest || start < priorEarliest) earliest.set(row.ownerThreadId, start);
    const priorLatest = latest.get(row.ownerThreadId);
    if (!priorLatest || start > priorLatest) latest.set(row.ownerThreadId, start);
  }
  return { earliest, latest };
});

// A retired requester can leave many independent owners on a single page.
// Resolve only those owners' markers, without claiming each deferred issue.
const scopeClaimKeys = Effect.fn("t4.recovery.scopeClaimKeys")(function* (
  choices: ReadonlyArray<Recovery>,
) {
  const keys = new Map<string, string>();
  if (!choices.length) return keys;
  const store = yield* T4Store.T4Store;
  const ids = choices.map((choice) => choice.threadId);
  const links = (yield* store.issueLinks(ids)).filter((link) => link.provider === "linear");
  const byOwner = Map.groupBy(links, (link) => link.threadId);
  const prior = yield* store.metaValues(
    ids.flatMap((id) => [
      "completion-fork:" + id,
      "completion-open:" + id,
      "completion-armed:" + id,
    ]),
  );
  const delivered = yield* releaseDeliveries(ids);
  const read = (batch: ReadonlyArray<Recovery>) =>
    readCompletionIntents(
      batch.map((choice) => ThreadId.make(choice.threadId)),
      {
        store: { meta: (key) => Effect.succeed(prior.get(key)) },
        links: batch.flatMap((choice) => byOwner.get(choice.threadId) ?? []),
        earliestDeliveryAt: delivered.earliest,
        latestDeliveryAt: delivered.latest,
      },
    ).pipe(Effect.orElseSucceed(() => undefined));
  for (let start = 0; start < choices.length; start += 16) {
    const batch = choices.slice(start, start + 16);
    const intents = yield* read(batch);
    for (const choice of batch) {
      // One unreadable history cannot silence the rest of the batch.
      const intent = (intents ?? (yield* read([choice])))?.get(choice.threadId);
      const key = scopeClaimKey(choice, intent, byOwner.get(choice.threadId) ?? [], prior);
      if (key) keys.set(choice.threadId, key);
    }
  }
  return keys;
});

const recheck = Effect.fn("t4.recovery.recheck")(function* (
  choice: Recovery,
  key: string,
  claim: string,
  goalId: string | undefined,
) {
  const store = yield* T4Store.T4Store;
  const fs = yield* FileSystem.FileSystem;
  const keys = choice.members.map((id) => "completion-fork:" + id);
  const scopeKey = choice.reason === "scope" ? "completion-open:" + choice.threadId : undefined;
  const armedKey = "completion-armed:" + choice.threadId;
  if (scopeKey) keys.push(scopeKey, armedKey);
  const prior = yield* store.metaValues(keys);
  const links = scopeKey
    ? (yield* store.issueLinks(choice.threadId)).filter((link) => link.provider === "linear")
    : [];
  const delivered = yield* releaseDeliveries(choice.members);
  // Limit how many user directions can be decoded together. Read inherited
  // authority once per component instead of issuing a query for every owner.
  for (let start = 0; start < choice.members.length; start += 16) {
    const ids = choice.members.slice(start, start + 16).map((id) => ThreadId.make(id));
    const intents = yield* readCompletionIntents(ids, {
      store: { meta: (key) => Effect.succeed(prior.get(key)) },
      links,
      earliestDeliveryAt: delivered.earliest,
      latestDeliveryAt: delivered.latest,
    });
    for (const { intent } of intents.values()) {
      if (intent === "stop" || intent === "pause" || intent === "accept") return false;
    }
    if (
      scopeKey &&
      !goalId &&
      scopeClaimKey(choice, intents.get(choice.threadId), links, prior) !== key
    )
      return false;
  }
  const { world, choices } = yield* candidates(choice.members);
  if (
    !choices.some(
      (current) =>
        current.incident === choice.incident &&
        current.reason === choice.reason &&
        current.members.length === choice.members.length,
    )
  )
    return false;
  const target = world.byId.get(choice.threadId);
  if (
    !target ||
    activeGoalId(target) !== goalId ||
    (target.worktreePath !== null && !(yield* fs.exists(target.worktreePath)))
  )
    return false;
  // A fork can transfer a pause without any new turn on the target.
  const current = yield* store.metaValues([key, ...keys]);
  return current.get(key) === claim && keys.every((key) => current.get(key) === prior.get(key));
});

const attemptRecovery = Effect.fn("t4.recovery.attempt")(function* (
  choice: Recovery,
  selected: OrchestrationV2ThreadShell,
  key: string,
  previous: string | undefined,
) {
  const store = yield* T4Store.T4Store;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const receipts = yield* Receipts.OrchestrationCommandReceiptRepository;
  const now = yield* Clock.currentTimeMillis;
  const last = previous ? Option.getOrUndefined(claimState(previous)) : { attempt: 0, until: 0 };
  if (!last || last.until > now || last.attempt >= 3) return false;
  const commandId = CommandId.make("t4:" + key);
  const claim = encodeClaim({
    attempt: last.attempt + 1,
    until: now + 120_000 * 2 ** last.attempt,
  });
  // An interrupted caller may have lost the response after T3 committed. The command and
  // message ids also remain identical if two workers outlive the same lease.
  const receipt = yield* receipts.getByCommandId({ commandId });
  if (Option.isSome(receipt)) {
    yield* store.compareSetMeta(key, previous, receipt.value.status);
    return false;
  }
  if (!(yield* store.compareSetMeta(key, previous, claim))) return false;
  let stale = false;
  const goalId = activeGoalId(selected);
  const current = recheck(choice, key, claim, goalId).pipe(
    Effect.provideContext(yield* Effect.context<Effect.Services<ReturnType<typeof recheck>>>()),
    Effect.catch(() => Effect.logWarning("t4: recovery check unavailable").pipe(Effect.as(false))),
    Effect.tap((ok) =>
      Effect.sync(() => {
        stale = !ok;
      }),
    ),
  );
  if (!(yield* current)) {
    yield* store.compareSetMeta(key, claim, previous ?? "");
    return false;
  }
  const result = yield* threads
    .dispatch({
      type: "message.dispatch",
      commandId,
      messageId: MessageId.make("message:t4:" + key),
      threadId: ThreadId.make(choice.threadId),
      createdBy: "system",
      creationSource: "server",
      dispatchMode: { type: "start_immediately" },
      attachments: [],
      text:
        "(From t4, automated recovery) " +
        notice[choice.reason] +
        " Respect the latest user instructions and any holds. This notice grants no approval. If an event is already pending, leave it in place.",
    })
    .pipe(
      Effect.provideService(T4RecoveryCheck, {
        commandId,
        current,
        eligible: (shell) =>
          shell.id === selected.id &&
          shell.latestRunId === selected.latestRunId &&
          shell.worktreePath === selected.worktreePath &&
          !shell.pullRequests?.some((pr) => pr.watch !== undefined) &&
          activeGoalId(shell) === goalId &&
          !blocked(shell, now, goalId !== undefined),
      }),
      Effect.timeout("30 seconds"),
      Effect.result,
    );
  if (result._tag === "Success") {
    yield* store.compareSetMeta(key, claim, "accepted");
    yield* Effect.logInfo("t4: recovered stranded owner", {
      reason: choice.reason,
      attempt: last.attempt + 1,
    });
  } else if (stale) {
    yield* store.compareSetMeta(key, claim, previous ?? "");
  } else {
    yield* Effect.logWarning("t4: recovery not confirmed", {
      reason: choice.reason,
      attempt: last.attempt + 1,
    });
  }
  return true;
});

export const sweep = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const { ids, overflow, example } = yield* store.recoveryPage();
  if (overflow) {
    const key = "recovery-oversize-warning";
    const last = yield* store.meta(key);
    const now = yield* Clock.currentTimeMillis;
    if (
      (!last || now - Number(last) >= 3_600_000) &&
      (yield* store.compareSetMeta(key, last, String(now)))
    ) {
      yield* Effect.logWarning(
        "t4: owner recovery skipped a family larger than " +
          T4Store.recoveryFamilyLimit +
          " threads. Find the handoff with t3_owed(all=true) in the project and resolve obsolete dependencies to resume automatic recovery.",
        {
          handoffId:
            example && /^[0-9a-f]{10}$/i.test(example.handoff) ? example.handoff : undefined,
          projectId:
            example && /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(example.project)
              ? example.project
              : undefined,
        },
      );
    }
  }
  if (ids.length === 0) return;
  const { world, choices } = yield* candidates(ids);
  if (choices.length === 0) return;
  const scopes = choices.filter(
    (choice) =>
      choice.reason === "scope" && world.byId.get(choice.threadId)?.goal?.status !== "active",
  );
  const scopeKeys = yield* scopeClaimKeys(scopes);
  const pending = [];
  for (const choice of choices) {
    const selected = world.byId.get(choice.threadId);
    if (!selected) continue;
    const key =
      choice.reason === "scope" && !activeGoalId(selected)
        ? scopeKeys.get(choice.threadId)
        : keyOf(choice);
    if (key) pending.push({ choice, selected, key });
  }
  if (!pending.length) return;
  const states = yield* store.metaValues(pending.map(({ key }) => key));
  let attempts = 0;
  for (const { choice, selected, key } of pending) {
    if (yield* attemptRecovery(choice, selected, key, states.get(key))) attempts++;
    if (attempts >= 2) break;
  }
}).pipe(Effect.catchCause(() => Effect.logWarning("t4: owner recovery scan unavailable")));
