// t4 fork: closure decisions shared by the MCP guard, the settle worker and wake-sources.
import type { CommandId } from "@t3tools/contracts";
import * as Arr from "effect/Array";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type * as ProcessRunner from "../processRunner.ts";
import type * as T4Store from "./T4Store.ts";

export const T4CompletionCheck = Context.Reference<
  { readonly commandId: CommandId; readonly current: Effect.Effect<boolean> } | undefined
>("t3/t4/CompletionCheck", { defaultValue: () => undefined });

export interface Completion {
  readonly version: 1;
  readonly state: "clear" | "blocked" | "held" | "unknown";
  readonly reason:
    | "none"
    | "scope"
    | "verification"
    | "incoming"
    | "outgoing"
    | "release"
    | "wait"
    | "pause"
    | "role"
    | "unavailable";
}

export interface CompletionFacts {
  readonly role: boolean;
  readonly paused: boolean;
  readonly incoming: boolean;
  readonly outgoing: boolean;
  readonly release: boolean;
  readonly wait: boolean;
  readonly scope: "clear" | "open" | "unknown";
  readonly verification: "clear" | "open" | "unknown";
}

export const unavailable: Completion = { version: 1, state: "unknown", reason: "unavailable" };

export function decideCompletion(facts: CompletionFacts): Completion {
  const blocked = (reason: Completion["reason"]): Completion => ({
    version: 1,
    state: "blocked",
    reason,
  });
  if (facts.role) return blocked("role");
  if (facts.paused) return { version: 1, state: "held", reason: "pause" };
  if (facts.incoming) return blocked("incoming");
  if (facts.release) return blocked("release");
  if (facts.outgoing) return blocked("outgoing");
  if (facts.wait) return blocked("wait");
  if (facts.scope === "unknown" || facts.verification === "unknown") return unavailable;
  if (facts.scope === "open") return blocked("scope");
  if (facts.verification === "open") return blocked("verification");
  return { version: 1, state: "clear", reason: "none" };
}

export interface ScopeIssueDetail {
  readonly identifier: string;
  readonly incomplete: boolean;
  readonly openChildren: number;
  readonly total: number;
  readonly checked: number;
  readonly missingOutcomes: number;
  readonly unresolvedScopeAt?: string;
}

export interface ScopeRefusalDetail {
  readonly goal: boolean;
  readonly unlinkedAssigned: ReadonlyArray<string>;
  readonly unlinkedObserved: ReadonlyArray<string>;
  readonly unlinkedMarker: boolean;
  readonly unassignedAfterDeferral: boolean;
  readonly issues: ReadonlyArray<ScopeIssueDetail>;
}

export const recovery = {
  none: undefined,
  role: "A release manager or standing role stays open. End the turn and leave the role available.",
  pause: "The user paused this work. Leave it open until they resume it.",
  incoming: "You owe a result. Check t3_owed and answer each requester with t3_handoff done.",
  outgoing:
    "A child or another owner still owes you a result. Collect it or arrange an accepted transfer before closing.",
  release: "A release is still pending. Wait for the release manager, then verify what shipped.",
  wait: "Work, a question or a watch is pending. Finish it or resolve the wait before closing.",
  scope:
    "Cannot close yet: requested work remains open on the linked issues. Finish open work and children, restore any missing outcomes on the original issue, check off verified criteria and retry. Do not post a question card asking whether the issue covers everything; card answers cannot authorize scope changes.",
  verification:
    "The current release needs independent verification for this owner and scope. Check the deployed revision and verification result with the release owner, then retry.",
  unavailable:
    "Completion could not be checked. Check issue links, thread history and the evidence service, then retry. If the history cannot be checked, report the unresolved items to the project owner for manual review in the dashboard.",
} satisfies Record<Completion["reason"], string | undefined>;

export function scopeRefusal(detail: ScopeRefusalDetail): string {
  const blockers: string[] = [];
  if (detail.goal) blockers.push("Active thread goal is not complete.");
  if (detail.unlinkedAssigned.length) {
    blockers.push(
      `Assigned issue(s) not linked to this thread: ${detail.unlinkedAssigned.join(", ")}.`,
    );
  }
  if (detail.unlinkedObserved.length) {
    blockers.push(
      `Previously linked issue(s) unlinked before completion: ${detail.unlinkedObserved.join(", ")}.`,
    );
  }
  if (detail.unlinkedMarker) {
    blockers.push("Unresolved work from an earlier completion check has no linked issue.");
  }
  if (detail.unassignedAfterDeferral) {
    blockers.push(
      "A later user request arrived after all original issues were deferred and is not covered by a confirmed replacement issue.",
    );
  }
  let hasOpenWork = false;
  let hasMissingOutcomes = false;
  let hasUnresolvedScope = detail.unassignedAfterDeferral;
  for (const issue of detail.issues) {
    const parts: string[] = [];
    if (issue.incomplete) {
      parts.push("not in a completed state");
      hasOpenWork = true;
    }
    if (issue.openChildren > 0) {
      parts.push(`${issue.openChildren} open ${issue.openChildren === 1 ? "child" : "children"}`);
      hasOpenWork = true;
    }
    if (issue.total === 0) {
      parts.push("no checklist criteria");
      hasOpenWork = true;
    } else if (issue.checked < issue.total) {
      parts.push(`${issue.total - issue.checked} of ${issue.total} criteria unchecked`);
      hasOpenWork = true;
    }
    if (issue.missingOutcomes > 0) {
      parts.push(
        `${issue.missingOutcomes} previously recorded ${issue.missingOutcomes === 1 ? "outcome" : "outcomes"} missing from the checklist`,
      );
      hasMissingOutcomes = true;
    }
    if (issue.unresolvedScopeAt) {
      parts.push(
        `later user request (${issue.unresolvedScopeAt}) not reconciled against the checklist`,
      );
      hasUnresolvedScope = true;
    }
    if (parts.length) blockers.push(`${issue.identifier}: ${parts.join("; ")}.`);
  }
  if (!blockers.length) return recovery.scope;

  const actions: string[] = [];
  if (hasMissingOutcomes) {
    actions.push(
      "Restore missing requirement wording on the original issue (keep verification notes at the end of the line or in prose) and retry.",
    );
  }
  if (hasOpenWork) {
    actions.push(
      "Finish and verify the remaining work and check off all criteria in Linear, then retry.",
    );
  }
  if (detail.unlinkedAssigned.length || detail.unlinkedObserved.length || detail.unlinkedMarker) {
    actions.push(
      "Link the missing issue(s), keep deferred issues linked, and verify all criteria before closing.",
    );
  }
  if (hasUnresolvedScope) {
    actions.push(
      "Re-read the later user message and complete any unaddressed outcomes. Do not post a question card asking whether the issue covers everything; card answers cannot authorize scope changes. Only a direct user chat message (a full Markdown task list under the issue ID, or a direct deferral, stop, or scope confirmation in chat after this check) can reconcile changed scope.",
    );
  }
  if (detail.goal && !actions.length) {
    actions.push("Complete the remaining goal outcomes before closing.");
  }
  return `Cannot close yet: ${blockers.join(" ")} ${actions.join(" ")}`.trim();
}

export function isScopeRefusal(message: string | undefined): boolean {
  return typeof message === "string" && message.startsWith("Cannot close yet:");
}

const encodeRequest = Schema.encodeSync(
  Schema.fromJsonString(
    Schema.Struct({ version: Schema.Literal(1), issues: Schema.Array(Schema.String) }),
  ),
);

const count = Schema.Int.check(Schema.isGreaterThanOrEqualTo(0));
const maxEvidenceBytes = 64 * 1024;
// The final base64url character of a 16-byte value has only two significant bits.
const OutcomeIds = Schema.Array(
  Schema.String.check(Schema.isPattern(/^[A-Za-z0-9_-]{21}[AQgw]$/)),
).check(
  Schema.isMaxLength(128),
  Schema.makeFilter((ids) => ids.every((id, i) => i === 0 || id > ids[i - 1]!)),
);

const Aggregate = Schema.Struct({
  total: count,
  revision: Schema.String.check(Schema.isPattern(/^[0-9a-f]{64}$/)),
});
const Issue = Schema.Struct({
  identifier: Schema.String,
  ...Aggregate.fields,
  completed: Schema.Boolean,
  checked: count,
  openChildren: count,
  outcomes: OutcomeIds,
});
export type IssueEvidence = typeof Issue.Type;
const Observed = Schema.Struct({
  identifier: Schema.String,
  ...Aggregate.fields,
  observedAt: Schema.String,
  scopeAt: Schema.String,
  confirmed: Schema.Boolean,
  required: Schema.optionalKey(Schema.Union([OutcomeIds, Aggregate])),
  requiredAt: Schema.optionalKey(Schema.String),
  pendingList: Schema.optionalKey(Aggregate.fields.revision),
});
export const CompletionBaseline = Schema.fromJsonString(
  Schema.Struct({
    original: Schema.Array(Schema.String),
    items: Schema.Array(Observed).check(
      Schema.makeFilter(
        (items) => new Set(items.map((item) => item.identifier)).size === items.length,
      ),
    ),
  }),
);

const decodeEvidence = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      version: Schema.Literal(1),
      status: Schema.Literal("ok"),
      issues: Schema.Array(Issue),
    }),
  ),
);

const readBatch = Effect.fn("t4.completion.readBatch")(function* (
  processes: ProcessRunner.ProcessRunner["Service"],
  issues: ReadonlyArray<string>,
) {
  if (!issues.length) return [];
  if (issues.length > 16 || issues.some((id) => !/^[A-Z][A-Z0-9]{0,19}-[1-9][0-9]{0,9}$/.test(id)))
    return null;
  const result = yield* processes.run({
    command: "/defaults/bin/t4-completion-evidence",
    args: [],
    cwd: "/",
    env: { PATH: "/usr/local/bin:/usr/bin:/bin" },
    stdin: encodeRequest({ version: 1, issues }),
    timeout: "6 seconds",
    maxOutputBytes: maxEvidenceBytes,
  });
  if (
    result.timedOut ||
    result.code !== 0 ||
    result.stdoutTruncated ||
    result.stdoutInvalidUtf8 ||
    new TextEncoder().encode(result.stdout).byteLength > maxEvidenceBytes
  )
    return null;
  const data = Option.getOrUndefined(decodeEvidence(result.stdout));
  if (
    !data ||
    data.issues.length !== issues.length ||
    data.issues.some(
      (row, i) =>
        row.identifier !== issues[i] ||
        row.checked > row.total ||
        row.outcomes.length !== row.total,
    )
  )
    return null;
  return data.issues;
});

export const readIssues = Effect.fn("t4.completion.readIssues")(function* (
  processes: ProcessRunner.ProcessRunner["Service"],
  identifiers: ReadonlyArray<string>,
) {
  if (new Set(identifiers).size !== identifiers.length) return null;
  const batches = yield* Effect.forEach(
    Arr.chunksOf(identifiers, 16),
    (batch) => readBatch(processes, batch),
    { concurrency: 2 },
  ).pipe(Effect.timeout("6 seconds"));
  if (batches.some((batch) => batch === null)) return null;
  return batches.flatMap((batch) => batch ?? []);
});

export interface VerificationTarget {
  readonly projectId: string;
  readonly pr: number;
  readonly releaseId: string;
  readonly deployedSha: string;
  readonly shippedAt: string;
  readonly ownerThreadId: string;
  readonly scopeRevision: string;
}
export interface VerificationEvidence extends VerificationTarget {
  readonly verifiedAt: string;
  readonly success: boolean;
}

/** Only a trusted project verifier may report production checks. Other projects retain manual verification. */
export class ReleaseVerifier extends Context.Service<
  ReleaseVerifier,
  {
    readonly supports: (projectId: string) => boolean;
    readonly resolve: (
      target: VerificationTarget,
    ) => Effect.Effect<VerificationEvidence | null, Error>;
  }
>()("t3/t4/T4Completion/ReleaseVerifier") {}

export const verified = Effect.fn("t4.completion.verified")(function* (
  resolver: ReleaseVerifier["Service"] | undefined,
  row: T4Store.T4ReleaseRow,
  scopeRevision: string,
  scopeAt: string,
  now: number,
) {
  const { projectId, pr, releaseId, ownerThreadId, deployedSha, shippedAt } = row;
  if (
    !resolver?.supports(projectId) ||
    !releaseId ||
    !ownerThreadId ||
    !shippedAt ||
    !deployedSha ||
    !/^[0-9a-f]{40}$/.test(deployedSha)
  )
    return false;
  const target = { projectId, pr, releaseId, ownerThreadId, deployedSha, shippedAt, scopeRevision };
  const result = yield* resolver.resolve(target).pipe(
    Effect.timeout("6 seconds"),
    Effect.orElseSucceed(() => null),
  );
  return (
    result?.success === true &&
    Object.entries(target).every(
      ([key, value]) => result[key as keyof VerificationTarget] === value,
    ) &&
    Date.parse(result.verifiedAt) >
      Math.max(Date.parse(shippedAt), scopeAt ? Date.parse(scopeAt) : 0) &&
    Date.parse(result.verifiedAt) <= now
  );
});
