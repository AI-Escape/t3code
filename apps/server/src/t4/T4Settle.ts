// t4 fork: check agent closure at request and dispatch, then retire only a settled worktree.
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import { CommandId, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Hex from "effect/encoding/Hex";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import {
  T4CompletionCheck,
  CompletionBaseline,
  type IssueEvidence,
  type ScopeIssueDetail,
  decideCompletion,
  readIssues,
  recovery,
  ReleaseVerifier,
  scopeRefusal,
  unavailable,
  verified,
  type Completion,
  type CompletionFacts,
} from "./T4Completion.ts";
import {
  afterDeferral,
  decodeScope,
  issueDeferred,
  readCompletionIntents,
  scopeDeferred,
  type CompletionIntent,
} from "./T4ThreadContext.ts";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import { isRunning, isSettled } from "./T4Threads.ts";

type Shell = OrchestrationV2ThreadShell;

const SETTLE_CANCELLED_NOTE =
  "Note from the thread tools: your settle was cancelled because a message arrived after it. " +
  "Handle that message; if your work is still fully closed afterwards (nothing owed, nothing " +
  "awaiting the user), settle again as the last act of this turn.";

export class T4SettleRefusal extends Schema.TaggedError<T4SettleRefusal>()("T4SettleRefusal", {
  refused: Schema.String,
}) {}

const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeOpen = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      version: Schema.Literal(1),
      reason: Schema.Literals(["scope", "verification"]),
      revision: Schema.String,
      goal: Schema.optionalKey(
        Schema.Struct({
          digest: Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/)),
          only: Schema.Boolean,
          active: Schema.Boolean,
        }),
      ),
    }),
  ),
);
const decodeBaseline = Schema.decodeEffect(CompletionBaseline);
const anchor = (
  { identifier, total, revision, outcomes }: IssueEvidence,
  observedAt: string,
  scopeAt = "",
  confirmed = false,
  assigned?: string,
) => ({
  identifier,
  total,
  revision,
  observedAt,
  scopeAt,
  confirmed,
  required: outcomes,
  requiredAt: observedAt,
  ...(assigned && assigned !== revision ? { pendingList: assigned } : {}),
});

// A rejected edit can be observed for subsequent confirmation, but must not
// redefine what a retry has to deliver. Legacy records have only an aggregate.
function retainOutcomes(
  prior: (typeof CompletionBaseline.Type)["items"][number] | undefined,
  current: ReturnType<typeof anchor>,
  authorizedAt: string,
) {
  if (!prior) return { item: current, lost: false, missing: 0 };
  const required = prior.required ?? { revision: prior.revision, total: prior.total };
  const present = new Set(current.required);
  const retained =
    "revision" in required
      ? required.revision === current.revision && required.total === current.total
      : required.every((task) => present.has(task));
  const missing =
    "revision" in required
      ? retained
        ? 0
        : 1
      : required.filter((task) => !present.has(task)).length;
  const requiredAt = prior.requiredAt ?? prior.observedAt;
  // An exact assignment may precede linking a stale, unrelated checklist. It
  // cannot remove an extra task from a list that already contained the assignment.
  const fulfills =
    prior.pendingList === current.revision &&
    authorizedAt &&
    !("revision" in required) &&
    current.required.some((task) => !required.includes(task));
  const lost = !retained && !fulfills && authorizedAt <= requiredAt;
  const added = retained && !("revision" in required) && present.size > required.length;
  if (added || (!lost && !retained)) return { item: current, lost: false, missing: 0 };
  return {
    item: {
      ...current,
      required: lost ? required : current.required,
      requiredAt,
      ...(prior.pendingList ? { pendingList: prior.pendingList } : {}),
    },
    lost,
    missing: lost ? missing : 0,
  };
}
const decodeArmed = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Array(Schema.String)));
const decodeWatches = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(Schema.Struct({ threadId: Schema.String }))),
);

function unlinkedAssignments(
  intent: CompletionIntent | undefined,
  links: ReadonlyArray<T4Store.T4IssueLink>,
): ReadonlyArray<string> {
  if (!(links.length > 0 || !!intent?.transferred)) return [];
  return Object.entries(intent?.work ?? {})
    .filter(([id, item]) => {
      if (links.some((link) => link.identifier === id)) return false;
      const cutoff = intent?.transferred?.[id];
      const decision = intent?.dispositions?.[id];
      if (cutoff && decision?.action === "resume" && decision.at > cutoff) return true;
      if (cutoff ? item.at <= cutoff : !item.assigned) return false;
      return decision?.action !== "defer" || decision.at <= item.at;
    })
    .map(([id]) => id)
    .toSorted();
}

function unlinkedAssignment(
  intent: CompletionIntent | undefined,
  links: ReadonlyArray<T4Store.T4IssueLink>,
) {
  return unlinkedAssignments(intent, links).length > 0;
}

function releaseStartAt(row: T4Store.T4ReleaseRow): string | undefined {
  let earliest: string | undefined;
  for (const candidate of [row.queuedAt, row.mergedAt, row.stagedAt, row.shippedAt]) {
    if (candidate && (!earliest || candidate < earliest)) earliest = candidate;
  }
  return earliest;
}

function earliestDeliveryAt(releases: ReadonlyArray<T4Store.T4ReleaseRow>): string | undefined {
  let earliest: string | undefined;
  for (const row of releases) {
    const start = releaseStartAt(row);
    if (start && (!earliest || start < earliest)) earliest = start;
  }
  return earliest;
}

function latestDeliveryAt(releases: ReadonlyArray<T4Store.T4ReleaseRow>): string | undefined {
  let latest: string | undefined;
  for (const row of releases) {
    const start = releaseStartAt(row);
    if (start && (!latest || start > latest)) latest = start;
  }
  return latest;
}

/** AI-167: the user said to keep this thread open; only they close it. */
export const keepOpenRefusal = (kept: T4Store.T4KeepOpen) =>
  `the user asked to keep this thread open (${kept.by === "user" ? "from the dashboard" : "in chat"}, ${kept.at}) - don't settle or archive it; end your turn in one line. Only the user lifts it: the dashboard row menu, or \`t3_thread_organize\` \`allow_settle\` when they say so`;

export interface T4SettleShape {
  /** Why this thread may not settle, or undefined. */
  readonly authorize: (thread: Shell) => Effect.Effect<Effect.Effect<boolean>, T4SettleRefusal>;
  readonly refusal: (thread: Shell) => Effect.Effect<string | undefined>;
  readonly capture: (
    id: ThreadId,
    identifiers: ReadonlyArray<string>,
    linkedAt: string,
  ) => Effect.Effect<void>;
  readonly inspect: (thread: Shell) => Effect.Effect<Completion>;
  readonly request: (thread: Shell) => Effect.Effect<ReadonlyArray<string>, T4SettleRefusal>;
  /** `tick_settles()`: carry out or drop pending requests. */
  readonly sweep: Effect.Effect<void>;
}

export class T4Settle extends Context.Service<T4Settle, T4SettleShape>()("t3/t4/T4Settle") {}

export const captureLinked = Effect.fn("t4.captureLinked")(function* (
  links:
    | {
        readonly threadId: string;
        readonly identifiers: ReadonlyArray<string>;
        readonly linkedAt: string;
      }
    | undefined,
) {
  if (!links?.identifiers.length) return;
  const guard = yield* Effect.serviceOption(T4Settle);
  if (Option.isSome(guard))
    yield* guard.value.capture(ThreadId.make(links.threadId), links.identifiers, links.linkedAt);
});

const make = Effect.gen(function* () {
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const config = yield* T4Config.T4ServerConfig;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const processes = yield* ProcessRunner.ProcessRunner;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const crypto = yield* SecureRandom.SecureRandom;
  const hashes = yield* Digest.Digest;
  const digest = (value: unknown) =>
    hashes
      .digest(Digest.sha256, new TextEncoder().encode(encode(value)))
      .pipe(Effect.map(Hex.encode));

  const sql = Option.getOrUndefined(yield* Effect.serviceOption(SqlClient.SqlClient));
  const scheduled = Option.getOrUndefined(
    yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService),
  );
  const verifier = Option.getOrUndefined(yield* Effect.serviceOption(ReleaseVerifier));

  const readIntent = (
    id: ThreadId,
    links: ReadonlyArray<T4Store.T4IssueLink>,
    releases?: ReadonlyArray<T4Store.T4ReleaseRow>,
  ) => {
    const earliest = releases ? earliestDeliveryAt(releases) : undefined;
    const latest = releases ? latestDeliveryAt(releases) : undefined;
    return sql
      ? readCompletionIntents([id], {
          store,
          links,
          ...(earliest ? { earliestDeliveryAt: new Map([[id, earliest]]) } : {}),
          ...(latest ? { latestDeliveryAt: new Map([[id, latest]]) } : {}),
        }).pipe(
          Effect.provideService(Digest.Digest, hashes),
          Effect.provideService(SqlClient.SqlClient, sql),
          Effect.map((items) => items.get(id)),
        )
      : Effect.undefined;
  };

  const capture = Effect.fn("t4.T4Settle.capture")(function* (
    id: ThreadId,
    identifiers: ReadonlyArray<string>,
    linkedAt: string,
  ) {
    if (!identifiers.length || !sql) return;
    const key = `completion-baseline:${id}`;
    const expected = yield* store.meta(key);
    const baseline = expected ? yield* decodeBaseline(expected) : undefined;
    const newlyLinked = identifiers.filter(
      (id) => !baseline?.items.some((item) => item.identifier === id),
    );
    if (!newlyLinked.length) return;
    const links = (yield* store.issueLinks(id)).filter((link) => link.provider === "linear");
    const releases = yield* store.releaseQueue({ ownerThreadId: id, shippedSince: "" });
    const intent = yield* readIntent(id, links, releases);
    if (!intent || intent.at > linkedAt) return;
    const issues = yield* readIssues(processes, newlyLinked);
    if (
      !issues?.length ||
      encode((yield* readIntent(id, links, releases)) ?? null) !== encode(intent)
    )
      return;
    if (
      !newlyLinked.every((identifier) =>
        links.some((link) => link.identifier === identifier && link.linkedAt === linkedAt),
      )
    )
      return;
    const observedAt = DateTime.formatIso(yield* DateTime.now);
    const original = baseline?.original.length
      ? baseline.original
      : links.filter((link) => link.linkedAt === links[0]?.linkedAt).map((link) => link.identifier);
    const pending = afterDeferral(
      intent,
      links.filter((link) => original.includes(link.identifier)),
    );
    yield* store.writeCompletion({
      threadId: id,
      links,
      expected,
      baseline: encode({
        original,
        items: [
          ...(baseline?.items ?? []),
          ...issues.map((issue) =>
            anchor(
              issue,
              observedAt,
              pending?.at,
              false,
              intent.work?.[issue.identifier]?.outcomes,
            ),
          ),
        ],
      }),
    });
  }, Effect.ignore());

  const local = Effect.fn("t4.T4Settle.local")(function* (shell: Shell) {
    const now = yield* Clock.currentTimeMillis;
    const id = shell.id;
    const links = (yield* store.issueLinks(id))
      .filter((link) => link.provider === "linear")
      .toSorted(
        (a, b) => a.linkedAt.localeCompare(b.linkedAt) || a.identifier.localeCompare(b.identifier),
      );
    const releases = yield* store.releaseQueue({ ownerThreadId: id, shippedSince: "" });
    const intent = yield* readIntent(id, links, releases);
    const stored = yield* store.meta(`completion-open:${id}`);
    const marker = stored ? yield* decodeOpen(stored) : undefined;
    const watching = yield* Effect.forEach(
      ["workflow-run-watches", "workflow-commit-watches", "reply-watches"],
      (key) =>
        store
          .meta(key)
          .pipe(
            Effect.flatMap((raw) => (raw === undefined ? Effect.succeed([]) : decodeWatches(raw))),
          ),
    );
    const tasks = scheduled ? (yield* scheduled.list()).tasks : [];
    const waits =
      (yield* store.releaseWaiters({ threadId: id })).length > 0 ||
      !!shell.pendingRuntimeRequest ||
      shell.blockedOnThreadWait === true ||
      (shell.runningSubagentCount ?? 0) > 0 ||
      (shell.pendingBackgroundTasks?.length ?? 0) > 0 ||
      shell.pullRequests?.some((pr) => pr.watch !== undefined) === true ||
      watching.some((list) => list.some((watch) => watch.threadId === id)) ||
      (yield* store.wakes(id)).length > 0 ||
      tasks.some((task) => task.threadId === id && task.enabled && task.nextRunAt != null);
    const world = yield* ledger.world([shell]);
    const held = (yield* store.keepOpen()).get(id);
    const outgoing = world.live.filter((entry) => entry.fromThreadId === id);
    const paused =
      !!held ||
      shell.goal?.status === "paused" ||
      (shell.snoozedUntil != null && DateTime.toEpochMillis(shell.snoozedUntil) > now) ||
      intent?.intent === "pause";
    const facts: CompletionFacts = {
      role: ledger.isReleaseManager(world, shell) || !!T4Ledger.standingRoleOf(world, id),
      paused,
      incoming: world.live.some((entry) => entry.toThreadId === id),
      outgoing: outgoing.length > 0,
      wait: waits,
      release:
        releases.some((row) => row.state !== "shipped") ||
        outgoing.some((entry) => {
          const target = world.byId.get(entry.toThreadId);
          return target && ledger.isReleaseManager(world, target);
        }),
      scope: "clear",
      verification: "clear",
    };
    const missing = !intent && (links.length > 0 || shell.latestUserMessageAt != null);
    const stopped =
      intent?.intent === "stop" &&
      links.every((link) => Date.parse(intent.at) >= Date.parse(link.linkedAt));
    const goal = shell.goal != null && shell.goal.status !== "complete" && !stopped;
    const goalId = shell.goal
      ? yield* digest([id, shell.activeProviderThreadId, shell.goal.objective])
      : undefined;
    const signature = yield* digest([
      shell.projectId,
      shell.worktreePath,
      links.map((link) => [link.identifier, link.linkedAt]),
      intent,
      shell.goal?.status,
      goalId,
      releases.map((row) => [
        row.projectId,
        row.pr,
        row.state,
        row.releaseId,
        row.shippedAt,
        row.deployedSha,
      ]),
    ]);
    return {
      facts,
      signature,
      held,
      missing,
      stopped,
      goal,
      goalId,
      links,
      intent,
      releases,
      marker,
      stored,
      now,
    };
  });

  const inspect = Effect.fn("t4.T4Settle.inspect")(
    function* (shell: Shell) {
      const state = yield* local(shell);
      const completedGoal =
        state.marker?.reason === "scope" &&
        state.marker.goal?.only &&
        shell.goal?.status === "complete" &&
        state.marker.goal.digest === state.goalId;
      const reason =
        completedGoal || scopeDeferred(state.stored, state.intent, state.links)
          ? undefined
          : state.marker?.reason;
      const active =
        !state.stopped && state.links.some((link) => !issueDeferred(state.intent, link));
      const unassigned = !active && afterDeferral(state.intent, state.links);
      const armed = yield* store.meta(`completion-armed:${shell.id}`);
      return decideCompletion({
        ...state.facts,
        scope:
          state.goal ||
          (!state.stopped &&
            (reason === "scope" || unassigned || unlinkedAssignment(state.intent, state.links)))
            ? "open"
            : state.missing || (active && !reason)
              ? "unknown"
              : "clear",
        verification:
          reason === "verification"
            ? "open"
            : armed || state.releases.some((row) => verifier?.supports(row.projectId))
              ? "unknown"
              : "clear",
      });
    },
    Effect.orElseSucceed(() => unavailable),
  );

  const check = Effect.fn("t4.T4Settle.check")(
    function* (shell: Shell, requestedAt?: string) {
      const id = shell.id;
      const first = yield* local(shell);
      const { facts, links, intent, releases, marker, stopped } = first;
      const armedKey = `completion-armed:${id}`;
      const armed = yield* store.meta(armedKey);
      const required = armed ? yield* decodeArmed(armed) : [];
      const supported = releases.filter((row) => verifier?.supports(row.projectId));
      const assignments = yield* Effect.forEach(supported, (row) =>
        digest([row.projectId, row.pr]),
      );
      const missingVerifier =
        required.some((key) => !assignments.includes(key)) ||
        (marker?.reason === "verification" && !assignments.length);
      if (!missingVerifier && assignments.length > required.length)
        yield* store.setMeta(armedKey, encode(assignments));
      const pending = decideCompletion(facts);
      if (pending.reason !== "none")
        return first.held ? keepOpenRefusal(first.held) : recovery[pending.reason];
      if (first.missing || links.some((link) => !Number.isFinite(Date.parse(link.linkedAt))))
        return recovery.unavailable;
      const expected = yield* store.meta(`completion-baseline:${id}`);
      const baseline = expected ? yield* decodeBaseline(expected) : undefined;
      const active = links.filter((link) => !issueDeferred(intent, link));
      const issues = yield* readIssues(
        processes,
        stopped ? [] : active.map((link) => link.identifier),
      );
      if (!issues) return recovery.unavailable;
      const at = intent?.at ?? "";
      const revision = yield* digest([
        at,
        issues.map((issue) => [issue.identifier, issue.revision]),
      ]);
      const observedAt = DateTime.formatIso(yield* DateTime.now);
      // A digest establishes identity, not relevance. Only the user's own task set or
      // confirmation after observing these exact outcomes can reconcile a later request.
      const original = baseline?.original.length
        ? baseline.original
        : links
            .filter((link) => link.linkedAt === links[0]?.linkedAt)
            .map((link) => link.identifier);
      const observed = new Map(baseline?.items.map((item) => [item.identifier, item]));
      const previous = Option.getOrUndefined(decodeScope(first.stored));
      const priorIssues = new Set(previous?.attribution.issues);
      let sameObligations = previous?.attribution.workAt === at && !previous.goal;
      const pendingWork = afterDeferral(
        intent,
        links.filter((link) => original.includes(link.identifier)),
      );
      let unassigned = !!pendingWork && !stopped;
      const unlinkedAssigned = stopped ? [] : unlinkedAssignments(intent, links);
      const unlinkedObserved = stopped
        ? []
        : [...observed.keys()]
            .filter((id) => !links.some((link) => link.identifier === id))
            .toSorted();
      const unlinkedMarker =
        !stopped &&
        !links.length &&
        marker?.reason === "scope" &&
        shell.goal?.status !== "complete" &&
        !(first.goal && marker.goal?.only);
      const independent =
        unlinkedAssigned.length > 0 || unlinkedObserved.length > 0 || unlinkedMarker;
      const blocking: string[] = [];
      const blockingDetails: ScopeIssueDetail[] = [];
      for (const [index, issue] of issues.entries()) {
        const { identifier } = issue;
        const prior = observed.get(identifier);
        const targeted = intent?.work?.[identifier];
        const replacement =
          pendingWork &&
          (active[index]!.linkedAt > pendingWork.at || (targeted?.at ?? "") > pendingWork.at);
        const general =
          original.includes(identifier) || replacement ? intent?.work?.["*"] : undefined;
        const instruction = general && general.at > (targeted?.at ?? "") ? general : targeted;
        const changed =
          instruction &&
          (replacement || instruction.assigned || instruction.at > active[index]!.linkedAt);
        const priorScopeActive =
          !!prior?.scopeAt &&
          (intent?.work?.[identifier]?.at === prior.scopeAt ||
            intent?.work?.["*"]?.at === prior.scopeAt);
        const presentOutcomes = new Set(issue.outcomes);
        let unverifiedCardAt = "";
        for (const rec of intent?.cardReconciled ?? []) {
          if (rec.at <= active[index]!.linkedAt && !original.includes(identifier)) continue;
          const snap = rec.issues[identifier];
          const matches =
            snap !== undefined &&
            issue.total > 0 &&
            (snap.outcomes !== undefined
              ? snap.outcomes.length > 0 && snap.outcomes.every((task) => presentOutcomes.has(task))
              : snap.revision === issue.revision);
          if (!matches && rec.at > unverifiedCardAt) unverifiedCardAt = rec.at;
        }
        const baseScopeAt = changed
          ? instruction.narrowed
            ? ""
            : instruction.at
          : priorScopeActive
            ? prior.scopeAt
            : "";
        const scopeAt = unverifiedCardAt > baseScopeAt ? unverifiedCardAt : baseScopeAt;
        const same = prior?.revision === issue.revision && prior.scopeAt === scopeAt;
        const tasks = instruction?.outcomes;
        const exact = tasks && scopeAt === instruction?.at && tasks === issue.revision;
        const decision = intent?.dispositions?.[identifier];
        const confirmation =
          same &&
          decision?.action === "confirm" &&
          decision.at > prior.observedAt &&
          decision.at > scopeAt
            ? decision.at
            : "";
        const generalCloseAt = intent?.closeReconciled?.["*"] ?? "";
        const issueCloseAt =
          intent?.closeReconciled?.[identifier] ??
          intent?.closeReconciled?.[identifier.toUpperCase()] ??
          "";
        const closeAtForIssue = issueCloseAt > generalCloseAt ? issueCloseAt : generalCloseAt;
        const closeReconciled =
          !tasks &&
          !unverifiedCardAt &&
          !!scopeAt &&
          !!closeAtForIssue &&
          closeAtForIssue > scopeAt;
        const confirmed = !!exact || (same && prior.confirmed) || !!confirmation || closeReconciled;
        if (replacement && confirmed) unassigned = false;
        const { item, lost, missing } = retainOutcomes(
          prior,
          anchor(
            issue,
            same ? prior.observedAt : observedAt,
            scopeAt,
            confirmed,
            !prior && instruction && instruction.at <= active[index]!.linkedAt ? tasks : undefined,
          ),
          confirmation ||
            (instruction && (exact || (changed && instruction.narrowed)) ? instruction.at : ""),
        );
        observed.set(identifier, item);
        if (
          lost ||
          (scopeAt && !confirmed) ||
          !issue.completed ||
          issue.openChildren ||
          !issue.total ||
          issue.checked !== issue.total
        ) {
          blocking.push(identifier);
          blockingDetails.push({
            identifier,
            incomplete: !issue.completed,
            openChildren: issue.openChildren,
            total: issue.total,
            checked: issue.checked,
            missingOutcomes: missing,
            ...(scopeAt && !confirmed ? { unresolvedScopeAt: scopeAt } : {}),
          });
          sameObligations &&=
            same &&
            priorIssues.has(identifier) &&
            previous?.attribution.links[identifier]?.linkedAt === active[index]!.linkedAt;
        }
      }
      const scope = first.goal || independent || unassigned || blocking.length > 0;
      let verification = missingVerifier;
      if (!scope) {
        for (const row of supported) {
          if (!(yield* verified(verifier, row, revision, at, first.now))) {
            verification = true;
            break;
          }
        }
      }
      const result = decideCompletion({
        ...facts,
        scope: scope ? "open" : "clear",
        verification: verification ? "open" : "clear",
      });
      const open = result.reason === "scope" || result.reason === "verification";
      const token = yield* digest([first.signature, revision, result.reason]);
      const next = stopped
        ? ""
        : observed.size
          ? encode({ original, items: [...observed.values()] })
          : expected;
      // A fork changes the command fence, but a reminder for the same outstanding
      // outcomes must survive a different worktree, owner and representation.
      const attributable = !unassigned && !independent && !missingVerifier && !assignments.length;
      const nextMarker = open
        ? encode({
            version: 1,
            reason: result.reason,
            ...(first.goal && first.goalId
              ? {
                  goal: {
                    digest: first.goalId,
                    active: shell.goal?.status === "active",
                    only: attributable && !blocking.length,
                  },
                }
              : {}),
            ...(blocking.length && attributable
              ? {
                  attribution: {
                    workAt: at,
                    issues: blocking,
                    links: Object.fromEntries(
                      links.map((link) => [
                        link.identifier,
                        { linkedAt: link.linkedAt, deferred: issueDeferred(intent, link) },
                      ]),
                    ),
                  },
                }
              : {}),
            revision:
              attributable && !first.goal && blocking.length && sameObligations && previous
                ? previous.revision
                : yield* digest([
                    result.reason,
                    revision,
                    issues.map(({ identifier }) => observed.get(identifier)?.scopeAt),
                    first.goal && shell.goal?.objective,
                    verification && !scope
                      ? releases.map(({ projectId, pr, releaseId, shippedAt, deployedSha }) => [
                          projectId,
                          pr,
                          releaseId,
                          shippedAt,
                          deployedSha,
                        ])
                      : null,
                  ]),
          })
        : "";
      // Re-read after any helper or verifier I/O. A new instruction, link, release, hold or debt
      // must win even when it arrived silently, without advancing latestUserMessageAt.
      const recheck = Effect.fnUntraced(
        function* (beforeClear: boolean) {
          const current = yield* threads.getThreadShell(id);
          if (
            !current ||
            current.deletedAt != null ||
            current.archivedAt != null ||
            current.id !== id ||
            current.projectId !== shell.projectId ||
            current.worktreePath !== shell.worktreePath
          )
            return recovery.unavailable;
          if (
            current.latestRunId !== shell.latestRunId ||
            current.activeRunId !== shell.activeRunId ||
            current.latestUserMessageAt?.epochMilliseconds !==
              shell.latestUserMessageAt?.epochMilliseconds
          )
            return SETTLE_CANCELLED_NOTE;
          if (requestedAt !== undefined) {
            if (
              isRunning(current) ||
              isSettled(current) ||
              (yield* store.settleRequests()).get(id) !== requestedAt
            )
              return recovery.wait;
            if (
              current.latestUserMessageAt &&
              current.latestUserMessageAt.epochMilliseconds > Date.parse(requestedAt)
            ) {
              if (!sql) return SETTLE_CANCELLED_NOTE;
              const later = yield* sql<{ readonly message_id: string }>`
                SELECT message_id FROM orchestration_v2_projection_messages
                WHERE thread_id = ${id} AND role = 'user' AND updated_at > ${requestedAt} LIMIT 33
              `.pipe(NodeSqliteClient.readOnly);
              const notices = yield* store.noticeIds(later.map((m) => m.message_id));
              if (
                !later.length ||
                later.length > 32 ||
                later.some((m) => !notices.has(m.message_id))
              )
                return SETTLE_CANCELLED_NOTE;
            }
          }
          const final = yield* local(current);
          if (
            final.signature !== first.signature ||
            (beforeClear ? final.stored !== first.stored : !!final.marker) ||
            (yield* store.meta(`completion-baseline:${id}`)) !== (beforeClear ? expected : next)
          )
            return recovery.unavailable;
          return recovery[decideCompletion(final.facts).reason];
        },
        Effect.orElseSucceed(() => recovery.unavailable),
      );
      if (next !== expected || nextMarker !== (first.stored ?? "")) {
        if (!open && first.stored) {
          const refused = yield* recheck(true);
          if (refused) return refused;
        } else if (
          encode((yield* readIntent(id, links, releases)) ?? null) !== encode(intent ?? null)
        )
          return recovery.unavailable;
        const written = yield* store.writeCompletion({
          threadId: id,
          links,
          expected,
          ...(next === undefined ? {} : { baseline: next }),
          expectedMarker: first.stored,
          marker: nextMarker,
        });
        if (!written) return recovery.unavailable;
      }
      if (open) {
        return result.reason === "scope"
          ? scopeRefusal({
              goal: first.goal,
              unlinkedAssigned,
              unlinkedObserved,
              unlinkedMarker,
              unassignedAfterDeferral: unassigned,
              issues: blockingDetails,
            })
          : recovery[result.reason];
      }

      const fresh = recheck(false);
      const refusal = yield* fresh;
      if (refusal) return refusal;
      return {
        current: fresh.pipe(Effect.map((reason) => reason === undefined)),
        token: yield* digest([token, shell.latestRunId]),
      };
    },
    Effect.orElseSucceed(() => recovery.unavailable),
  );

  const refusal = (shell: Shell) =>
    check(shell).pipe(Effect.map((result) => (typeof result === "string" ? result : undefined)));
  const authorize = Effect.fn("t4.T4Settle.authorize")(function* (thread: Shell) {
    const result = yield* check(thread);
    if (typeof result === "string") return yield* new T4SettleRefusal({ refused: result });
    return result.current;
  });

  const exists = (p: string) => fileSystem.exists(p).pipe(Effect.orElseSucceed(() => false));

  /** `dev_footprint()`: why the worktree has a dev environment to retire, or undefined. */
  const devFootprint = Effect.fn("t4.T4Settle.devFootprint")(function* (top: string) {
    if (yield* exists(path.join(top, ".env"))) return "port allocation";
    if (yield* exists(path.join(top, "backend", ".dev-neon-branch.json"))) return "database fork";
    const out = yield* processes
      .run({
        command: "docker",
        args: ["ps", "-a", "--format", '{{.Label "com.docker.compose.project.working_dir"}}'],
        timeout: "30 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.orElseSucceed(() => undefined));
    if (!out || out.timedOut || out.code !== 0) return undefined;
    return out.stdout.split(/\s+/).some((dir) => dir === top) ? "compose stack" : undefined;
  });

  /** The repo's retire script (e.g. `scripts/*dev-retire`), if it has one. */
  const retireScript = Effect.fn("t4.T4Settle.retireScript")(function* (top: string) {
    const glob = config.devRetireGlob;
    if (glob === null) return undefined;
    const dir = path.join(top, path.dirname(glob));
    const pattern = path.basename(glob);
    const suffix = pattern.startsWith("*") ? pattern.slice(1) : pattern;
    const entries = yield* fileSystem.readDirectory(dir).pipe(Effect.orElseSucceed(() => []));
    const match = entries.toSorted().find((entry) => entry.endsWith(suffix));
    return match === undefined ? undefined : path.join(dir, match);
  });

  const retire = Effect.fn("t4.T4Settle.retire")(function* (thread: Shell) {
    const top = thread.worktreePath;
    if (!top) return;
    const script = yield* retireScript(top);
    if (!script || !(yield* devFootprint(top))) return;
    const peers = yield* threads.getShellSnapshot({ location: "active", worktreePath: top });
    if (
      !peers.threads.some((peer) => peer.id === thread.id) ||
      peers.threads.some((peer) => !isSettled(peer) || isRunning(peer))
    )
      return;
    const current = yield* threads.getThreadShell(thread.id);
    if (
      !current ||
      current.id !== thread.id ||
      current.deletedAt != null ||
      current.archivedAt != null ||
      !isSettled(current) ||
      current.worktreePath !== top ||
      isRunning(current) ||
      current.latestRunId !== thread.latestRunId
    )
      return;
    yield* processes
      .run({
        command: script,
        args: [],
        cwd: top,
        timeout: "300 seconds",
        timeoutBehavior: "timedOutResult",
      })
      .pipe(Effect.ignore);
  });

  const request = Effect.fn("t4.T4Settle.request")(function* (thread: Shell) {
    const at = DateTime.formatIso(yield* DateTime.now);
    const result = yield* check(thread);
    if (typeof result === "string") return yield* new T4SettleRefusal({ refused: result });
    yield* store.setMeta(`completion-request:${thread.id}`, result.token).pipe(
      Effect.andThen(store.setSettleRequest(thread.id, at)),
      Effect.mapError(() => new T4SettleRefusal({ refused: recovery.unavailable })),
    );
    return [`settling "${thread.title}" when this turn ends and completion is still confirmed`];
  });

  const sweepOne = Effect.fn("t4.T4Settle.sweepOne")(function* (
    threadId: string,
    requestedAt: string,
  ) {
    const thread = yield* threads.getThreadShell(ThreadId.make(threadId));
    if (
      thread === null ||
      thread.deletedAt != null ||
      thread.archivedAt != null ||
      isSettled(thread)
    ) {
      yield* store.clearSettleRequest(threadId);
      return;
    }
    if (isRunning(thread)) return;
    const commandId = CommandId.make(`t4:settle:${yield* crypto.uuidV4()}`);
    const result = Number.isFinite(Date.parse(requestedAt))
      ? yield* check(thread, requestedAt)
      : recovery.unavailable;
    if (
      typeof result === "string" ||
      result.token !== (yield* store.meta(`completion-request:${threadId}`))
    ) {
      const refused = typeof result === "string" ? result : recovery.unavailable;
      if ((yield* store.settleRequests()).get(threadId) !== requestedAt) return;
      yield* store.clearSettleRequest(threadId);
      if (refused === SETTLE_CANCELLED_NOTE || refused === recovery.unavailable) {
        yield* delivery.deliver({
          target: thread,
          text: refused,
          force: true,
          createdBy: "system",
          creationSource: "server",
        });
      }
      return;
    }
    yield* threads
      .dispatch({
        type: "thread.settle",
        commandId,
        threadId: thread.id,
        ...(thread.latestRunId ? { expectedLatestRunId: thread.latestRunId } : {}),
      })
      .pipe(Effect.provideService(T4CompletionCheck, { commandId, current: result.current }));
    yield* store.clearSettleRequest(threadId);
    yield* Effect.logInfo("t4 settled", { threadId });
    if (thread.worktreePath) yield* retire(thread);
  });

  const lock = Semaphore.makeUnsafe(1);
  const sweep = Effect.gen(function* () {
    for (const [id, at] of yield* store.settleRequests()) {
      yield* sweepOne(id, at).pipe(Effect.ignoreCause({ log: true }));
    }
  }).pipe(Effect.ignoreCause({ log: true }), lock.withPermit);

  return T4Settle.of({ authorize, refusal, request, sweep, inspect, capture });
});

export const layer = Layer.effect(T4Settle, make);
