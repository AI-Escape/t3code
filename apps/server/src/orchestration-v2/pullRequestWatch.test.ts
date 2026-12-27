import {
  MessageId,
  type PullRequestCheck,
  PullRequestComment,
  ThreadId,
  ThreadPullRequestWatch,
} from "@t3tools/contracts";
import { assert, describe, it } from "@effect/vitest";
import { offerablePromptSuggestion } from "@t3tools/provider-core/server/promptSuggestion";

import {
  PULL_REQUEST_WATCH_WAKE_LIMIT,
  evaluatePullRequestWatch as evaluate,
  pullRequestWatchMessage,
} from "./pullRequestWatch.ts";

// These cases read the head once or at one moment, so the no-checks notice never comes due.
const evaluatePullRequestWatch = (
  ...args: Parameters<typeof evaluate> extends [...infer Head, number] ? Head : never
) => evaluate(...args, 0);

const STARTED = "2026-10-02T12:00:00.000Z";

const watch = (overrides: Partial<ThreadPullRequestWatch> = {}): ThreadPullRequestWatch => ({
  startedAt: STARTED,
  headSha: null,
  failedChecks: [],
  passed: false,
  passedChecks: [],
  remarksThrough: STARTED,
  remarkIds: [],
  conflicting: false,
  wakes: 0,
  ...overrides,
});

const run = (id: number) => `https://github.com/o/r/actions/runs/${id}`;

const check = (name: string, status: PullRequestCheck["status"]): PullRequestCheck => ({
  name,
  status,
  description: null,
  url: `https://ci.example/${name}`,
});

type Detail = Parameters<typeof evaluatePullRequestWatch>[1];

const capabilities = (checksAlwaysReport: boolean): Detail["capabilities"] => ({
  diff: true,
  comment: true,
  actions: [],
  mergeMethods: [],
  search: false,
  review: { inlineComment: false, reply: false, resolve: false, verdicts: [] },
  reviewers: { request: false, listCandidates: false },
  checksAlwaysReport,
});

const detail = (overrides: Partial<Detail> = {}): Detail => ({
  capabilities: capabilities(true),
  headSha: "aaaaaaaaaa",
  checks: [check("lint", "success"), check("test", "pending")],
  mergeability: "mergeable",
  viewer: "agent-user",
  author: { login: "agent-user", name: null, avatarUrl: null },
  ...overrides,
});

const remark = (
  login: string,
  createdAt: string,
  body = "Please rename this.",
): PullRequestComment => ({
  id: `${login}-${createdAt}`,
  kind: "review-comment",
  author: { login, name: null, avatarUrl: null },
  body,
  createdAt,
  url: `https://github.com/o/r/pull/1#${login}`,
  path: "src/index.ts",
  reviewState: null,
});

const noRemarks: ReadonlyArray<PullRequestComment> = [];

const codeRabbitReply = (status: string, action = "Action performed") =>
  `<!-- coderabbit-ai-generated:v1 -->

<!-- This is an auto-generated reply by CodeRabbit -->
<!-- CodeRabbit review command invocation: test -->
<details>
<summary>${action}</summary>
<dl>
<dd>
<br>

${status}

> Note: CodeRabbit is an incremental review system and does not re-review already reviewed commits.

</dd>
</dl>
</details>`;

describe("evaluatePullRequestWatch", () => {
  it.each(["pending"] as const)("reports a required rebase once with %s CI", (status) => {
    const blocked = detail({
      mergeability: "unknown",
      rebaseRequired: true,
      checks: [check("test", status)],
    });
    const first = evaluatePullRequestWatch(watch(), blocked, noRemarks);
    assert.include(
      first.changes.map((change) => change.kind),
      "needs-rebase",
    );
    assert.deepEqual(evaluatePullRequestWatch(first.next, blocked, noRemarks).changes, []);
    const unknown = evaluatePullRequestWatch(
      first.next,
      { ...blocked, rebaseRequired: undefined },
      noRemarks,
    );
    assert.deepEqual(evaluatePullRequestWatch(unknown.next, blocked, noRemarks).changes, []);
    const clean = evaluatePullRequestWatch(
      first.next,
      { ...blocked, rebaseRequired: false },
      noRemarks,
    );
    assert.deepEqual(evaluatePullRequestWatch(clean.next, blocked, noRemarks).changes, [
      { kind: "needs-rebase" },
    ]);
    assert.include(
      evaluatePullRequestWatch(
        first.next,
        { ...blocked, headSha: "bbbbbbbbbb" },
        noRemarks,
      ).changes.map((change) => change.kind),
      "needs-rebase",
    );
    const pushedChecking = evaluatePullRequestWatch(
      first.next,
      { ...blocked, headSha: "bbbbbbbbbb", rebaseRequired: undefined },
      noRemarks,
    );
    assert.deepEqual(pushedChecking.changes, []);
    assert.isUndefined(pushedChecking.next.rebaseRequired);
    assert.include(
      evaluatePullRequestWatch(
        pushedChecking.next,
        { ...blocked, headSha: "bbbbbbbbbb", rebaseRequired: true },
        noRemarks,
      ).changes.map((change) => change.kind),
      "needs-rebase",
    );
  });

  it.each([false])("baselines already-passed checks (required: %s)", (required) => {
    const green = detail({ checks: [{ ...check("test", "success"), required }] });
    const baseline = evaluatePullRequestWatch(watch({ awaitingBaseline: "all" }), green, noRemarks);
    assert.deepEqual(baseline.changes, []);
    assert.equal(baseline.next.headSha, green.headSha);
    assert.isTrue(baseline.next.passed);
    assert.deepEqual(baseline.next.passedChecks, ["test"]);
    assert.isFalse(baseline.exhausted);
    assert.deepEqual(evaluatePullRequestWatch(baseline.next, green, noRemarks).changes, []);

    const pending = evaluatePullRequestWatch(
      baseline.next,
      detail({ checks: [{ ...check("test", "pending"), required }] }),
      noRemarks,
    );
    assert.deepEqual(pending.changes, []);
    const failed = evaluatePullRequestWatch(
      pending.next,
      detail({ checks: [{ ...check("test", "failure"), required }] }),
      noRemarks,
    );
    assert.equal(failed.changes[0]?.kind, "checks-failed");
    const passed = evaluatePullRequestWatch(failed.next, green, noRemarks);
    assert.deepEqual(passed.changes, [{ kind: "checks-passed", count: 1, required }]);
    assert.deepEqual(
      evaluatePullRequestWatch(passed.next, { ...green, headSha: "bbbbbbbbbb" }, noRemarks).changes,
      [{ kind: "checks-passed", count: 1, required }],
    );
  });

  it.each([false])("reports CI that passes during registration once (required: %s)", (required) => {
    const green = detail({ checks: [{ ...check("test", "success"), required }] });
    for (const awaitingBaseline of ["all", "checks"] as const) {
      const first = evaluatePullRequestWatch(
        watch({ awaitingBaseline, checksPending: true }),
        green,
        noRemarks,
      );
      assert.deepEqual(first.changes, [{ kind: "checks-passed", count: 1, required }]);
      assert.isFalse(first.next.checksPending);
      assert.deepEqual(evaluatePullRequestWatch(first.next, green, noRemarks).changes, []);
    }
  });

  it("reports the first trustworthy settled result once after a failed checks-only start", () => {
    const start = watch({ awaitingBaseline: "all", notifyBaselineChecks: true });
    const green = detail({ checks: [check("alpha", "success"), check("beta", "success")] });
    const passed = evaluatePullRequestWatch(start, green, noRemarks);
    assert.deepEqual(passed.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    assert.isTrue(passed.baselineChecksWake);
    assert.isUndefined(passed.next.awaitingBaseline);
    assert.isUndefined(passed.next.notifyBaselineChecks);
    assert.isFalse(passed.next.checksPending);
    assert.deepEqual(evaluatePullRequestWatch(passed.next, green, noRemarks).changes, []);

    const rerun = evaluatePullRequestWatch(
      passed.next,
      detail({ checks: [check("alpha", "success"), check("beta", "pending")] }),
      noRemarks,
    );
    assert.deepEqual(rerun.changes, []);
    assert.deepEqual(evaluatePullRequestWatch(rerun.next, green, noRemarks).changes, []);
    assert.deepEqual(
      evaluatePullRequestWatch(passed.next, { ...green, headSha: "bbbbbbbbbb" }, noRemarks).changes,
      [{ kind: "checks-passed", count: 2, required: false }],
    );

    const settledFailures: ReadonlyArray<
      readonly [ReadonlyArray<PullRequestCheck>, ReadonlyArray<string>]
    > = [
      [
        [check("alpha", "success"), check("beta", "failure")],
        ["checks-failed", "checks-finished"],
      ],
      [[check("alpha", "failure"), check("beta", "failure")], ["checks-failed"]],
      [
        [{ ...check("req", "success"), required: true }, check("opt", "failure")],
        ["checks-failed"],
      ],
    ];
    for (const [checks, expectedKinds] of settledFailures) {
      const first = evaluatePullRequestWatch(start, detail({ checks }), noRemarks);
      assert.deepEqual(
        first.changes.map((change) => change.kind),
        expectedKinds,
      );
      assert.isTrue(first.baselineChecksWake);
      assert.isUndefined(first.next.notifyBaselineChecks);
      assert.isFalse(first.next.checksPending);
      assert.deepEqual(
        evaluatePullRequestWatch(first.next, detail({ checks }), noRemarks).changes,
        [],
      );
    }
  });

  it("defers failed-start checks notifications for merge waits, active waits, and untrustworthy reads", () => {
    const green = detail({ checks: [check("alpha", "success"), check("beta", "success")] });
    const mergedWait = evaluatePullRequestWatch(
      watch({ awaitingBaseline: "all", notifyBaselineChecks: true, until: "merged" }),
      green,
      noRemarks,
    );
    assert.deepEqual(mergedWait.changes, []);
    assert.isUndefined(mergedWait.baselineChecksWake);
    assert.isUndefined(mergedWait.next.notifyBaselineChecks);

    const start = watch({ awaitingBaseline: "all", notifyBaselineChecks: true });
    // Partial failure with a pending check waits until the pending check settles.
    const failPending = evaluatePullRequestWatch(
      start,
      detail({ checks: [check("alpha", "failure"), check("beta", "pending")] }),
      noRemarks,
    );
    assert.deepEqual(failPending.changes, []);
    assert.isTrue(failPending.next.checksPending);
    assert.isTrue(failPending.next.notifyBaselineChecks);
    const failPendingSettled = evaluatePullRequestWatch(
      failPending.next,
      detail({ checks: [check("alpha", "failure"), check("beta", "success")] }),
      noRemarks,
    );
    assert.deepEqual(failPendingSettled.changes, [
      { kind: "checks-finished", passed: 1, failing: [check("alpha", "failure")] },
    ]);
    assert.isUndefined(failPendingSettled.next.notifyBaselineChecks);
    assert.deepEqual(
      evaluatePullRequestWatch(
        failPendingSettled.next,
        detail({ checks: [check("alpha", "failure"), check("beta", "success")] }),
        noRemarks,
      ).changes,
      [],
    );

    // Awaiting approval holds without waking until the gated run finishes.
    const approval = { ...check("CI", "action-required"), url: run(1) };
    const gated = evaluatePullRequestWatch(
      start,
      detail({ checks: [check("alpha", "success"), approval] }),
      noRemarks,
    );
    assert.deepEqual(gated.changes, []);
    assert.deepEqual(gated.next.awaitingApproval, [run(1)]);
    assert.isTrue(gated.next.notifyBaselineChecks);
    const gatedSettled = evaluatePullRequestWatch(
      gated.next,
      detail({
        checks: [check("alpha", "success"), { ...check("job", "success"), url: `${run(1)}/job/1` }],
      }),
      noRemarks,
    );
    assert.deepEqual(gatedSettled.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    assert.isUndefined(gatedSettled.next.notifyBaselineChecks);

    // Untrustworthy reads (placeholder or missing head) keep baseline & flag open until complete.
    const placeholder = { ...check("Workflow approval status", "pending"), placeholder: true };
    const { headSha: _missingHead, ...headLess } = green;
    for (const unreadable of [
      detail({ checks: [check("alpha", "success"), placeholder] }),
      headLess,
    ]) {
      const held = evaluatePullRequestWatch(start, unreadable, noRemarks);
      assert.deepEqual(held.changes, []);
      assert.equal(held.next.awaitingBaseline, "checks");
      assert.isNull(held.next.headSha);
      assert.isTrue(held.next.notifyBaselineChecks);
      assert.isUndefined(held.next.checksPending);
      const settled = evaluatePullRequestWatch(held.next, green, noRemarks);
      assert.deepEqual(settled.changes, [{ kind: "checks-passed", count: 2, required: false }]);
      assert.isTrue(settled.baselineChecksWake);
      assert.isUndefined(settled.next.notifyBaselineChecks);
    }
  });

  it("carries failed-start obligation through mixed statuses, headless/partial reads, and changed heads", () => {
    const start = watch({ awaitingBaseline: "all", notifyBaselineChecks: true });
    const req = { ...check("req", "success"), required: true };
    const placeholder = { ...check("Workflow approval status", "pending"), placeholder: true };
    const green = detail({ checks: [check("alpha", "success"), check("beta", "success")] });
    const { headSha: _missingHead, ...headLessGreen } = green;

    // Required green + optional failure + pending optional stays quiet until settlement (surviving comments).
    const mixedStart = evaluatePullRequestWatch(
      start,
      detail({ checks: [req, check("opt", "failure"), check("other", "pending")] }),
      noRemarks,
    );
    assert.deepEqual(mixedStart.changes, []);
    assert.isTrue(mixedStart.next.passed);
    assert.isTrue(mixedStart.next.notifyBaselineChecks);
    const comment = remark("reviewer", "2026-10-02T12:06:00Z");
    const withComment = evaluatePullRequestWatch(
      mixedStart.next,
      detail({ checks: [req, check("opt", "failure"), check("other", "pending")] }),
      [comment],
    );
    assert.deepEqual(withComment.changes, [{ kind: "remarks", remarks: [comment] }]);
    assert.isUndefined(withComment.baselineChecksWake);
    assert.isTrue(withComment.next.notifyBaselineChecks);
    const mixedSettled = evaluatePullRequestWatch(
      withComment.next,
      detail({ checks: [req, check("opt", "failure"), check("other", "success")] }),
      [comment],
    );
    assert.deepEqual(mixedSettled.changes, [
      { kind: "checks-finished", passed: 2, failing: [check("opt", "failure")] },
    ]);
    assert.isTrue(mixedSettled.baselineChecksWake);
    assert.isUndefined(mixedSettled.next.notifyBaselineChecks);
    assert.deepEqual(
      evaluatePullRequestWatch(
        mixedSettled.next,
        detail({ checks: [req, check("opt", "failure"), check("other", "success")] }),
        [comment],
      ).changes,
      [],
    );

    // After empty, pending, or approval on A, a headless detail must not consume early before trusted A.
    const approval = { ...check("alpha", "action-required"), url: null };
    for (const firstChecks of [
      [],
      [check("alpha", "success"), check("beta", "pending")],
      [approval, check("beta", "success")],
    ]) {
      const step1 = evaluatePullRequestWatch(start, detail({ checks: firstChecks }), noRemarks);
      assert.deepEqual(step1.changes, []);
      assert.isTrue(step1.next.notifyBaselineChecks);
      const step2 = evaluatePullRequestWatch(step1.next, headLessGreen, noRemarks);
      assert.deepEqual(step2.changes, []);
      assert.isTrue(step2.next.notifyBaselineChecks);
      const step3 = evaluatePullRequestWatch(step2.next, green, noRemarks);
      assert.deepEqual(step3.changes, [{ kind: "checks-passed", count: 2, required: false }]);
      assert.isUndefined(step3.next.notifyBaselineChecks);
      assert.deepEqual(evaluatePullRequestWatch(step3.next, green, noRemarks).changes, []);
    }
    // Paired control: ordinary watch (without notifyBaselineChecks) keeps prior headSha on headless green.
    const ordinaryPending = evaluatePullRequestWatch(
      watch({ awaitingBaseline: "all" }),
      detail({ checks: [check("alpha", "success"), check("beta", "pending")] }),
      noRemarks,
    );
    assert.deepEqual(
      evaluatePullRequestWatch(ordinaryPending.next, headLessGreen, noRemarks).changes,
      [{ kind: "checks-passed", count: 2, required: false }],
    );

    // Placeholder on A then partial failure on B stays quiet until a complete read on B.
    const partA = evaluatePullRequestWatch(
      start,
      detail({ headSha: "aaaaaaaaaa", checks: [check("alpha", "success"), placeholder] }),
      noRemarks,
    );
    assert.deepEqual(partA.changes, []);
    assert.isNull(partA.next.headSha);
    assert.isTrue(partA.next.notifyBaselineChecks);
    const partB = evaluatePullRequestWatch(
      partA.next,
      detail({ headSha: "bbbbbbbbbb", checks: [check("alpha", "failure"), placeholder] }),
      noRemarks,
    );
    assert.deepEqual(partB.changes, []);
    assert.isNull(partB.next.headSha);
    assert.isTrue(partB.next.notifyBaselineChecks);
    const completeB = evaluatePullRequestWatch(
      partB.next,
      detail({
        headSha: "bbbbbbbbbb",
        checks: [check("alpha", "success"), check("beta", "failure")],
      }),
      noRemarks,
    );
    assert.deepEqual(
      completeB.changes.map((change) => change.kind),
      ["checks-failed", "checks-finished"],
    );
    assert.equal(completeB.next.headSha, "bbbbbbbbbb");
    assert.isTrue(completeB.baselineChecksWake);
    assert.isUndefined(completeB.next.notifyBaselineChecks);
    assert.deepEqual(
      evaluatePullRequestWatch(
        completeB.next,
        detail({
          headSha: "bbbbbbbbbb",
          checks: [check("alpha", "success"), check("beta", "failure")],
        }),
        noRemarks,
      ).changes,
      [],
    );

    // First placeholder with pending checks does not pollute checksPending for the next read.
    const pendingPlaceholder = evaluatePullRequestWatch(
      start,
      detail({ checks: [check("alpha", "success"), check("beta", "pending"), placeholder] }),
      noRemarks,
    );
    assert.isUndefined(pendingPlaceholder.next.checksPending);
    const stillWaiting = evaluatePullRequestWatch(
      pendingPlaceholder.next,
      detail({ checks: [check("alpha", "failure"), check("beta", "pending")] }),
      noRemarks,
    );
    assert.deepEqual(stillWaiting.changes, []);
    assert.isTrue(stillWaiting.next.notifyBaselineChecks);
    const nowSettled = evaluatePullRequestWatch(
      stillWaiting.next,
      detail({ checks: [check("alpha", "failure"), check("beta", "success")] }),
      noRemarks,
    );
    assert.deepEqual(nowSettled.changes, [
      { kind: "checks-finished", passed: 1, failing: [check("alpha", "failure")] },
    ]);
    assert.isUndefined(nowSettled.next.notifyBaselineChecks);

    // Late placeholder after optional pending defers failure until complete.
    const optPending = evaluatePullRequestWatch(
      start,
      detail({ checks: [req, check("opt", "pending")] }),
      noRemarks,
    );
    const latePlaceholder = evaluatePullRequestWatch(
      optPending.next,
      detail({ checks: [req, check("opt", "failure"), placeholder] }),
      noRemarks,
    );
    assert.deepEqual(latePlaceholder.changes, []);
    assert.isTrue(latePlaceholder.next.notifyBaselineChecks);
    const optFailed = evaluatePullRequestWatch(
      latePlaceholder.next,
      detail({ checks: [req, check("opt", "failure")] }),
      noRemarks,
    );
    assert.deepEqual(optFailed.changes, [
      { kind: "checks-failed", failed: [check("opt", "failure")] },
    ]);
    assert.isUndefined(optFailed.next.notifyBaselineChecks);

    // Headless empty reads never fire no-checks; the clock starts on the first trusted empty head.
    const { headSha: _noHead, ...headLessEmpty } = detail({ checks: [] });
    const t0 = Date.parse(STARTED);
    const emptyNoHead1 = evaluate(start, headLessEmpty, noRemarks, t0);
    const emptyNoHead2 = evaluate(emptyNoHead1.next, headLessEmpty, noRemarks, t0 + 20 * 60_000);
    assert.deepEqual(emptyNoHead2.changes, []);
    assert.isNull(emptyNoHead2.next.checksAwaitedSince);
    assert.isTrue(emptyNoHead2.next.notifyBaselineChecks);
    const emptyTrusted = evaluate(
      emptyNoHead2.next,
      detail({ checks: [] }),
      noRemarks,
      t0 + 21 * 60_000,
    );
    assert.deepEqual(emptyTrusted.changes, []);
    assert.isNotNull(emptyTrusted.next.checksAwaitedSince);
    const noChecks = evaluate(
      emptyTrusted.next,
      detail({ checks: [] }),
      noRemarks,
      t0 + 37 * 60_000,
    );
    assert.deepEqual(noChecks.changes, [{ kind: "no-checks", minutes: 16 }]);
    assert.isUndefined(noChecks.next.notifyBaselineChecks);

    // Paired linked-pending controls: trustworthy failures preserve immediate wakes; partial reads defer.
    const pendingSeed = watch({
      awaitingBaseline: "all",
      checksPending: true,
      notifyBaselineChecks: true,
    });
    const pendingMixed = evaluatePullRequestWatch(
      pendingSeed,
      detail({ checks: [req, check("opt", "failure"), check("other", "pending")] }),
      noRemarks,
    );
    assert.deepEqual(pendingMixed.changes, [
      { kind: "checks-failed", failed: [check("opt", "failure")] },
    ]);
    assert.isUndefined(pendingMixed.baselineChecksWake);
    assert.isUndefined(pendingMixed.next.notifyBaselineChecks);
    const pendingPartial = evaluatePullRequestWatch(
      pendingSeed,
      detail({ checks: [check("alpha", "failure"), placeholder] }),
      noRemarks,
    );
    assert.deepEqual(pendingPartial.changes, []);
    assert.isTrue(pendingPartial.next.checksPending);
    assert.isTrue(pendingPartial.next.notifyBaselineChecks);
    const ordinaryPendingPartial = evaluatePullRequestWatch(
      watch({ awaitingBaseline: "all", checksPending: true }),
      detail({ checks: [check("alpha", "failure"), placeholder] }),
      noRemarks,
    );
    assert.deepEqual(ordinaryPendingPartial.changes, [
      { kind: "checks-failed", failed: [check("alpha", "failure")] },
    ]);
  });

  it("baselines existing failures and conflicts, then reports new ones", () => {
    const broken = detail({
      checks: [check("lint", "failure"), check("test", "pending")],
      mergeability: "conflicting",
      rebaseRequired: true,
    });
    const baseline = evaluatePullRequestWatch(
      watch({ awaitingBaseline: "all" }),
      broken,
      noRemarks,
    );
    assert.deepEqual(baseline.changes, []);
    assert.deepEqual(baseline.next.failedChecks, ["lint"]);
    assert.isFalse(baseline.next.passed);
    assert.isTrue(baseline.next.conflicting);
    assert.isTrue(baseline.next.rebaseRequired);
    assert.deepEqual(evaluatePullRequestWatch(baseline.next, broken, noRemarks).changes, []);

    const failed = evaluatePullRequestWatch(
      baseline.next,
      { ...broken, checks: [check("lint", "failure"), check("test", "failure")] },
      noRemarks,
    );
    assert.deepEqual(failed.changes, [
      { kind: "checks-failed", failed: [check("test", "failure")] },
      {
        kind: "checks-finished",
        passed: 0,
        failing: [check("lint", "failure"), check("test", "failure")],
      },
    ]);
    const clean = evaluatePullRequestWatch(
      failed.next,
      detail({ rebaseRequired: false }),
      noRemarks,
    );
    assert.deepEqual(clean.changes, []);
    assert.deepEqual(evaluatePullRequestWatch(clean.next, broken, noRemarks).changes, [
      { kind: "checks-failed", failed: [check("lint", "failure")] },
      { kind: "conflicting" },
      { kind: "needs-rebase" },
    ]);
  });

  it("reports failures on the first read only when CI was pending at the start", () => {
    const red = detail({ checks: [check("lint", "failure"), check("test", "pending")] });
    const pending = evaluatePullRequestWatch(
      watch({ awaitingBaseline: "all", checksPending: true }),
      red,
      noRemarks,
    );
    assert.deepEqual(pending.changes, [
      { kind: "checks-failed", failed: [check("lint", "failure")] },
    ]);
    assert.deepEqual(
      evaluatePullRequestWatch(
        pending.next,
        detail({ checks: [check("lint", "failure"), check("test", "success")] }),
        noRemarks,
      ).changes,
      [{ kind: "checks-finished", passed: 1, failing: [check("lint", "failure")] }],
    );
    assert.deepEqual(
      evaluatePullRequestWatch(
        watch({ awaitingBaseline: "all", checksPending: false }),
        red,
        noRemarks,
      ).changes,
      [],
    );

    // A read the host could not finish keeps the baseline and must keep the seed with it.
    const placeholder = { ...check("Workflow approval status", "pending"), placeholder: true };
    const incomplete = evaluatePullRequestWatch(
      watch({ awaitingBaseline: "all", checksPending: true }),
      detail({ checks: [check("lint", "success"), placeholder] }),
      noRemarks,
    );
    assert.deepEqual(incomplete.changes, []);
    assert.deepEqual(
      evaluatePullRequestWatch(
        incomplete.next,
        detail({ checks: [check("lint", "success"), check("gated", "failure")] }),
        noRemarks,
      ).changes,
      [
        { kind: "checks-failed", failed: [check("gated", "failure")] },
        { kind: "checks-finished", passed: 1, failing: [check("gated", "failure")] },
      ],
    );
  });

  it("reports remarks after the watch started while baselining checks and conflicts", () => {
    const green = detail({
      checks: [check("test", "success")],
      mergeability: "conflicting",
    });
    const comments = [
      remark("reviewer", "2026-10-02T11:00:00Z"),
      remark("reviewer", "2026-10-02T12:06:00Z"),
    ];
    const baseline = evaluatePullRequestWatch(watch({ awaitingBaseline: "all" }), green, comments);
    assert.deepEqual(baseline.changes, [{ kind: "remarks", remarks: [comments[1]!] }]);
    assert.isTrue(baseline.next.passed);
    assert.isTrue(baseline.next.conflicting);
    assert.equal(baseline.next.wakes, 1);
    assert.deepEqual(evaluatePullRequestWatch(baseline.next, green, comments).changes, []);
  });

  it.each(["success"] as const)(
    "reports %s on checks that appear after a first read without any",
    (status) => {
      const empty = evaluatePullRequestWatch(
        watch({ awaitingBaseline: "all" }),
        detail({ checks: [] }),
        noRemarks,
      );
      assert.deepEqual(empty.changes, []);
      assert.isUndefined(empty.next.awaitingBaseline);
      assert.isTrue(empty.next.checksPending);
      assert.deepEqual(
        evaluatePullRequestWatch(empty.next, detail({ checks: [check("test", status)] }), noRemarks)
          .changes,
        status === "success"
          ? [{ kind: "checks-passed", count: 1, required: false }]
          : [{ kind: "checks-failed", failed: [check("test", "failure")] }],
      );
    },
  );

  it("reports pending advisory checks finishing after a required-check baseline", () => {
    const initial = detail({
      checks: [{ ...check("test", "success"), required: true }, check("bot", "pending")],
    });
    const baseline = evaluatePullRequestWatch(
      watch({ awaitingBaseline: "all" }),
      initial,
      noRemarks,
    );
    assert.deepEqual(baseline.changes, []);
    const settled = evaluatePullRequestWatch(
      baseline.next,
      {
        ...initial,
        checks: [initial.checks[0]!, check("bot", "success")],
      },
      noRemarks,
    );
    assert.deepEqual(settled.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    assert.deepEqual(
      evaluatePullRequestWatch(
        settled.next,
        {
          ...initial,
          checks: [initial.checks[0]!, check("bot", "success")],
        },
        noRemarks,
      ).changes,
      [],
    );
  });

  it("waits for workflow approval once, through reads that miss it, until the run finishes", () => {
    const bot = check("bot", "success");
    const approval = { ...check("CI", "action-required"), url: run(1) };
    const gated = detail({ checks: [bot, approval] });
    const first = evaluatePullRequestWatch(watch(), gated, noRemarks);
    assert.deepEqual(first.changes, [{ kind: "checks-awaiting-approval", checks: [approval] }]);

    // GitHub's approval read can answer empty while the rest of the checks read fine.
    const missing = evaluatePullRequestWatch(first.next, detail({ checks: [bot] }), noRemarks);
    assert.deepEqual(missing.changes, []);
    assert.isFalse(missing.next.passed);
    assert.deepEqual(evaluatePullRequestWatch(missing.next, gated, noRemarks).changes, []);
    const later = { ...check("Preview", "action-required"), url: run(2) };
    assert.deepEqual(
      evaluatePullRequestWatch(missing.next, detail({ checks: [bot, approval, later] }), noRemarks)
        .changes,
      [],
    );
    const unnamed = { ...check("Docs", "action-required"), url: null };
    const named = detail({ checks: [bot, unnamed] });
    const alone = evaluatePullRequestWatch(watch(), named, noRemarks);
    assert.deepEqual(alone.changes, [{ kind: "checks-awaiting-approval", checks: [unnamed] }]);
    const placeholder = { ...unnamed, name: "Workflow approval status", placeholder: true };
    const unlisted = evaluatePullRequestWatch(
      alone.next,
      detail({ checks: [bot, placeholder] }),
      noRemarks,
    );
    assert.deepEqual(unlisted.changes, []);
    assert.isFalse(unlisted.next.passed);
    assert.deepEqual(evaluatePullRequestWatch(unlisted.next, named, noRemarks).changes, []);
    const dropped = evaluatePullRequestWatch(alone.next, detail({ checks: [bot] }), noRemarks);
    assert.deepEqual(dropped.changes, []);
    assert.isFalse(dropped.next.passed);
    assert.deepEqual(dropped.next.awaitingApproval, [unnamed.name]);
    assert.deepEqual(evaluatePullRequestWatch(dropped.next, named, noRemarks).changes, []);
    const namedPending = evaluatePullRequestWatch(
      dropped.next,
      detail({
        checks: [
          { ...bot, required: true },
          { ...unnamed, status: "pending" },
        ],
      }),
      noRemarks,
    );
    assert.deepEqual(namedPending.changes, []);
    assert.isFalse(namedPending.next.passed);
    const namedDone = detail({ checks: [bot, { ...unnamed, status: "success" }] });
    const namedFinished = evaluatePullRequestWatch(namedPending.next, namedDone, noRemarks);
    assert.deepEqual(namedFinished.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    assert.deepEqual(namedFinished.next.awaitingApproval, []);
    assert.deepEqual(
      evaluatePullRequestWatch(namedFinished.next, namedDone, noRemarks).changes,
      [],
    );
    const pushed = detail({ headSha: "bbbbbbbbbb", checks: [bot] });
    assert.deepEqual(evaluatePullRequestWatch(missing.next, pushed, noRemarks).changes, [
      { kind: "checks-passed", count: 1, required: false },
    ]);

    // Approved, the run's jobs carry their own names under the run's URL.
    const job = { ...check("lint", "success"), url: `${run(1)}/job/7` };
    const pending = { ...check("test", "pending"), url: `${run(1)}/job/8` };
    const required = { ...bot, required: true };
    const running = evaluatePullRequestWatch(
      missing.next,
      detail({ checks: [required, job, pending] }),
      noRemarks,
    );
    assert.deepEqual(running.changes, []);
    assert.isFalse(running.next.passed);
    assert.deepEqual(running.next.awaitingApproval, [run(1)]);
    const overlap = evaluatePullRequestWatch(
      running.next,
      detail({ checks: [required, job, { ...pending, url: `${run(2)}/job/9` }] }),
      noRemarks,
    );
    assert.deepEqual(overlap.changes, []);
    assert.isFalse(overlap.next.passed);
    assert.deepEqual(overlap.next.awaitingApproval, [run(1)]);
    const unlinked = evaluatePullRequestWatch(
      overlap.next,
      detail({ checks: [required, job, { ...pending, url: null }] }),
      noRemarks,
    );
    assert.deepEqual(unlinked.changes, []);
    assert.isFalse(unlinked.next.passed);
    assert.deepEqual(unlinked.next.awaitingApproval, [run(1)]);
    const advisory = evaluatePullRequestWatch(
      unlinked.next,
      detail({ checks: [required, job, { ...pending, url: "https://ci.example/test" }] }),
      noRemarks,
    );
    assert.deepEqual(advisory.changes, [{ kind: "checks-passed", count: 1, required: true }]);
    assert.deepEqual(advisory.next.awaitingApproval, []);
    const completed = detail({ checks: [required, job, { ...pending, status: "success" }] });
    const finished = evaluatePullRequestWatch(unlinked.next, completed, noRemarks);
    assert.deepEqual(finished.changes, [{ kind: "checks-passed", count: 1, required: true }]);
    assert.deepEqual(finished.next.awaitingApproval, []);
    assert.deepEqual(evaluatePullRequestWatch(finished.next, completed, noRemarks).changes, []);

    const done = evaluatePullRequestWatch(missing.next, detail({ checks: [bot, job] }), noRemarks);
    assert.deepEqual(done.changes, [{ kind: "checks-passed", count: 2, required: false }]);
  });

  it("reports each failure at once, even while another check never finishes", () => {
    const bot = check("CodeRabbit", "pending");
    const first = detail({ checks: [check("lint", "failure"), check("test", "pending"), bot] });
    const lint = evaluatePullRequestWatch(watch(), first, noRemarks);
    assert.deepEqual(lint.changes, [{ kind: "checks-failed", failed: [check("lint", "failure")] }]);
    assert.deepEqual(evaluatePullRequestWatch(lint.next, first, noRemarks).changes, []);

    const second = detail({ checks: [check("lint", "failure"), check("test", "failure"), bot] });
    const test = evaluatePullRequestWatch(lint.next, second, noRemarks);
    assert.deepEqual(test.changes, [{ kind: "checks-failed", failed: [check("test", "failure")] }]);

    const rerun = evaluatePullRequestWatch(test.next, first, noRemarks);
    assert.equal(evaluatePullRequestWatch(rerun.next, second, noRemarks).changes.length, 1);

    const pushed = detail({ ...second, headSha: "bbbbbbbbbb" });
    assert.equal(evaluatePullRequestWatch(test.next, pushed, noRemarks).changes.length, 1);

    const approval = { ...check("CI", "action-required"), url: run(1) };
    const gated = detail({ checks: [approval, check("lint", "failure")] });
    assert.deepEqual(evaluatePullRequestWatch(watch(), gated, noRemarks).changes, [
      { kind: "checks-failed", failed: [check("lint", "failure")] },
      { kind: "checks-awaiting-approval", checks: [approval] },
    ]);
  });

  it("reports passed once the required checks pass, whatever the others do", () => {
    const required = (name: string, status: PullRequestCheck["status"]) => ({
      ...check(name, status),
      required: true,
    });
    const green = detail({
      checks: [required("test", "success"), required("lint", "success"), check("bot", "pending")],
    });
    const passed = evaluatePullRequestWatch(watch(), green, noRemarks);
    assert.deepEqual(passed.changes, [{ kind: "checks-passed", count: 2, required: true }]);
    assert.deepEqual(evaluatePullRequestWatch(passed.next, green, noRemarks).changes, []);

    const plain = detail({ checks: [check("test", "success"), check("bot", "pending")] });
    assert.deepEqual(evaluatePullRequestWatch(watch(), plain, noRemarks).changes, []);
  });

  // regression: #32276 a pending read on the same head forgot the pass already told
  it.each([false, true])(
    "checks passing again after a pending read is not news (required: %s)",
    (required) => {
      const at = (status: PullRequestCheck["status"]) =>
        detail({ checks: [{ ...check("test", status), required }] });
      const passed = evaluatePullRequestWatch(watch(), at("success"), noRemarks);
      assert.deepEqual(passed.changes, [{ kind: "checks-passed", count: 1, required }]);
      const rerun = evaluatePullRequestWatch(passed.next, at("pending"), noRemarks);
      assert.deepEqual(rerun.changes, []);
      assert.deepEqual(evaluatePullRequestWatch(rerun.next, at("success"), noRemarks).changes, []);
    },
  );

  // regression: #23712 required checks woke the agent early and the rest finishing never did
  it("wakes again when the other checks finish after the required ones passed", () => {
    const required = (name: string, status: PullRequestCheck["status"]) => ({
      ...check(name, status),
      required: true,
    });
    const early = detail({
      checks: [required("test", "success"), check("e2e", "pending")],
    });
    const first = evaluatePullRequestWatch(watch(), early, noRemarks);
    assert.deepEqual(first.changes, [{ kind: "checks-passed", count: 1, required: true }]);

    const done = detail({
      checks: [required("test", "success"), check("e2e", "success")],
    });
    const final = evaluatePullRequestWatch(first.next, done, noRemarks);
    assert.deepEqual(
      final.changes.map((change) => change.kind),
      ["checks-passed"],
    );
    assert.deepEqual(evaluatePullRequestWatch(final.next, done, noRemarks).changes, []);
    // A later advisory job running and passing is not more news.
    const botPending = detail({ checks: [...done.checks, check("bot", "pending")] });
    const churn = evaluatePullRequestWatch(final.next, botPending, noRemarks);
    assert.deepEqual(churn.changes, []);
    const botDone = detail({ checks: [...done.checks, check("bot", "success")] });
    assert.deepEqual(evaluatePullRequestWatch(churn.next, botDone, noRemarks).changes, []);

    // A pending check that turns required on the next read still finishes with one wake.
    const promoted = detail({
      checks: [required("test", "success"), required("e2e", "success")],
    });
    const gated = evaluatePullRequestWatch(first.next, promoted, noRemarks);
    assert.deepEqual(gated.changes, [{ kind: "checks-passed", count: 2, required: true }]);
    assert.deepEqual(evaluatePullRequestWatch(gated.next, promoted, noRemarks).changes, []);

    // Nothing else was pending when the required ones passed, so nothing more is owed.
    const green = evaluatePullRequestWatch(watch(), done, noRemarks);
    assert.deepEqual(green.changes, [{ kind: "checks-passed", count: 1, required: true }]);
    assert.deepEqual(evaluatePullRequestWatch(green.next, botDone, noRemarks).changes, []);
  });

  // regression: #30530 a failure told while other checks ran left the agent waiting for them forever
  it.each([true])(
    "wakes once when the other checks finish after one failed (required: %s)",
    (required) => {
      const gated = (name: string, status: PullRequestCheck["status"]) => ({
        ...check(name, status),
        required,
      });
      const labels = gated("labels", "failure");
      const running = detail({
        checks: [labels, gated("test", "pending"), gated("docs", "pending")],
      });
      const failure = evaluatePullRequestWatch(watch(), running, noRemarks);
      assert.deepEqual(failure.changes, [{ kind: "checks-failed", failed: [labels] }]);
      assert.deepEqual(evaluatePullRequestWatch(failure.next, running, noRemarks).changes, []);

      const done = detail({ checks: [labels, gated("test", "success"), gated("docs", "skipped")] });
      const finished = evaluatePullRequestWatch(failure.next, done, noRemarks);
      assert.deepEqual(finished.changes, [
        { kind: "checks-finished", passed: 1, failing: [labels] },
      ]);
      assert.equal(
        pullRequestWatchMessage({
          number: 1,
          url: "https://github.com/o/r/pull/1",
          baseBranch: "main",
          headSha: finished.next.headSha,
          report: finished,
        }).notification.outcome,
        "failed",
      );
      assert.deepEqual(evaluatePullRequestWatch(finished.next, done, noRemarks).changes, []);

      // A later job running and passing is not more news.
      const botPending = detail({ checks: [...done.checks, check("bot", "pending")] });
      const churn = evaluatePullRequestWatch(finished.next, botPending, noRemarks);
      assert.deepEqual(churn.changes, []);
      const botDone = detail({ checks: [...done.checks, check("bot", "success")] });
      assert.deepEqual(evaluatePullRequestWatch(churn.next, botDone, noRemarks).changes, []);

      // A watch started after the failure is still owed the news that the rest finished.
      const late = evaluatePullRequestWatch(watch({ awaitingBaseline: "all" }), running, noRemarks);
      assert.deepEqual(late.changes, []);
      assert.deepEqual(
        evaluatePullRequestWatch(late.next, done, noRemarks).changes,
        finished.changes,
      );
    },
  );

  it("wakes when a rerun finishes while another failure still blocks the checks", () => {
    const labels = check("labels", "failure");
    const test = check("test", "failure");
    const both = detail({ checks: [labels, test] });
    // Nothing else ran when these failed, so their own wake is the last word.
    const failed = evaluatePullRequestWatch(watch(), both, noRemarks);
    assert.deepEqual(failed.changes, [{ kind: "checks-failed", failed: [labels, test] }]);
    assert.deepEqual(evaluatePullRequestWatch(failed.next, both, noRemarks).changes, []);

    const rerun = evaluatePullRequestWatch(
      failed.next,
      detail({ checks: [labels, check("test", "pending")] }),
      noRemarks,
    );
    assert.deepEqual(rerun.changes, []);
    const recovered = detail({ checks: [labels, check("test", "success")] });
    assert.deepEqual(evaluatePullRequestWatch(rerun.next, recovered, noRemarks).changes, [
      { kind: "checks-finished", passed: 1, failing: [labels] },
    ]);

    // A rerun that starts and ends between two reads is the same news.
    assert.deepEqual(evaluatePullRequestWatch(failed.next, recovered, noRemarks).changes, [
      { kind: "checks-finished", passed: 1, failing: [labels] },
    ]);

    const pushed = detail({ ...recovered, headSha: "bbbbbbbbbb" });
    assert.deepEqual(evaluatePullRequestWatch(rerun.next, pushed, noRemarks).changes, [
      { kind: "checks-failed", failed: [labels] },
      { kind: "checks-finished", passed: 1, failing: [labels] },
    ]);
  });

  // A check that started and finished between reads left the agent waiting on a watch that never woke.
  it("reports passed once more for a check that shows up already passed where none is required", () => {
    const first = evaluatePullRequestWatch(
      watch(),
      detail({ checks: [check("test", "success")] }),
      noRemarks,
    );
    assert.deepEqual(first.changes, [{ kind: "checks-passed", count: 1, required: false }]);
    const both = detail({ checks: [check("test", "success"), check("e2e", "success")] });
    const second = evaluatePullRequestWatch(first.next, both, noRemarks);
    assert.deepEqual(second.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    // regression: #16208 a check list that varies between reads must not wake again and again
    const flipped = evaluatePullRequestWatch(
      second.next,
      detail({ checks: [check("test", "success")] }),
      noRemarks,
    );
    assert.deepEqual(flipped.changes, []);
    assert.deepEqual(evaluatePullRequestWatch(flipped.next, both, noRemarks).changes, []);

    // Advisory names told earlier do not hide a check that later turns required.
    const required = (name: string) => ({ ...check(name, "success"), required: true });
    const promoted = evaluatePullRequestWatch(
      second.next,
      detail({ checks: [required("test"), check("e2e", "success")] }),
      noRemarks,
    );
    assert.deepEqual(promoted.changes, []);
    const gated = detail({
      checks: [required("test"), required("e2e"), check("deploy", "pending")],
    });
    assert.deepEqual(evaluatePullRequestWatch(promoted.next, gated, noRemarks).changes, [
      { kind: "checks-passed", count: 2, required: true },
    ]);
  });

  it("reports edits after the watermark once and counts them toward the wake limit", () => {
    const old = remark("greptile[bot]", "2026-10-02T11:00:00Z");
    const watching = watch({
      headSha: "aaaaaaaaaa",
      remarkIds: [old.id],
      wakes: PULL_REQUEST_WATCH_WAKE_LIMIT - 1,
    });
    assert.deepEqual(evaluatePullRequestWatch(watching, detail(), [old]).changes, []);
    const edited = { ...old, editedAt: "2026-10-02T12:06:00Z" };
    const report = evaluatePullRequestWatch(watching, detail(), [edited]);
    assert.deepEqual(report.changes, [{ kind: "remarks", remarks: [edited] }]);
    assert.equal(report.next.remarksThrough, edited.editedAt);
    assert.deepEqual(report.next.remarkIds, [old.id]);
    assert.isTrue(report.exhausted);
    assert.deepEqual(evaluatePullRequestWatch(report.next, detail(), [edited]).changes, []);
    const late = { ...edited, id: "late" };
    assert.deepEqual(evaluatePullRequestWatch(report.next, detail(), [edited, late]).changes, [
      { kind: "remarks", remarks: [late] },
    ]);
  });

  it("does not treat a failed check read as a rerun", () => {
    const failed = detail({ checks: [check("lint", "failure")] });
    const reported = evaluatePullRequestWatch(watch(), failed, noRemarks);
    assert.equal(reported.changes.length, 1);
    const unreadable = evaluatePullRequestWatch(reported.next, detail({ checks: [] }), noRemarks);
    assert.deepEqual(evaluatePullRequestWatch(unreadable.next, failed, noRemarks).changes, []);
  });

  it("reports remarks from others once and never the agent's own, bot chatter or outdated ones", () => {
    const comments = [
      remark("agent-user", "2026-10-02T12:05:00Z", "Fixed in the latest push."),
      remark("macroscope-app[bot]", "2026-10-02T12:06:00Z"),
      remark("reviewer", "2026-10-02T11:00:00Z", "Older than the watch."),
      { ...remark("Linear-Code[bot]", "2026-10-02T12:07:00Z"), kind: "issue-comment" as const },
      {
        ...remark("blacksmith-sh", "2026-10-02T12:07:00Z"),
        kind: "issue-comment" as const,
        author: { login: "blacksmith-sh", name: null, avatarUrl: null, isBot: true },
      },
      { ...remark("reviewer", "2026-10-02T12:08:00Z"), outdated: true },
    ];
    const report = evaluatePullRequestWatch(watch(), detail(), comments);
    assert.deepEqual(report.changes, [{ kind: "remarks", remarks: [comments[1]!] }]);
    assert.equal(report.next.remarksThrough, "2026-10-02T12:08:00Z");
    assert.deepEqual(report.next.remarkIds, [comments[5]!.id]);
    assert.deepEqual(evaluatePullRequestWatch(report.next, detail(), comments).changes, []);
    const quiet = evaluatePullRequestWatch(watch(), detail(), comments.slice(3));
    assert.deepEqual(quiet.changes, []);
    assert.equal(quiet.next.remarksThrough, "2026-10-02T12:08:00Z");
    assert.equal(quiet.next.wakes, 0);
  });

  it("keeps other replies and outcomes actionable beside CodeRabbit review progress", () => {
    const bodies = [
      codeRabbitReply("Full review triggered.", "Actions performed"),
      codeRabbitReply("Unable to review.", "Action not completed"),
      codeRabbitReply("Here is the answer to your question."),
      "Review triggered.",
      codeRabbitReply("Review triggered.").replace(
        "<!-- This is an auto-generated reply by CodeRabbit -->",
        "",
      ),
    ];
    const comments = [
      ...bodies.map((body, index) => ({
        ...remark("coderabbitai[bot]", "2026-10-02T12:06:00Z", body),
        id: `coderabbit-${index}`,
      })),
      remark("other-bot[bot]", "2026-10-02T12:06:00Z", bodies[0]),
      remark("reviewer", "2026-10-02T12:06:00Z", bodies[0]),
    ];
    const report = evaluatePullRequestWatch(watch(), detail(), comments);
    assert.deepEqual(report.changes, [{ kind: "remarks", remarks: comments.slice(1) }]);
    assert.deepEqual(evaluatePullRequestWatch(report.next, detail(), comments).changes, []);
  });

  it.each([
    [
      "a bot's leading badge",
      '<a href="https://app.coderabbit.ai/change-stack/o/r/pull/1?cs_source=review_comment"><picture><source media="(prefers-color-scheme: dark)" srcset="https://coderabbit.ai/badge-dark.svg"><img alt="Severity > `Minor`" src="https://coderabbit.ai/badge.svg"></picture></a>\r\n\r\n_⚠️ Potential issue_ | _🟠 Major_\r\n\r\n**Guard the empty list.**',
      "_⚠️ Potential issue_ | _🟠 Major_ **Guard the empty list.**",
    ],
  ])("quotes a remark's text without its HTML tags: %s", (_name, body, quoted) => {
    const report = evaluatePullRequestWatch(watch(), detail(), [
      remark("reviewer", "2026-10-02T12:06:00Z", body),
    ]);
    const { text } = pullRequestWatchMessage({
      number: 1,
      url: "https://github.com/o/r/pull/1",
      baseBranch: "main",
      headSha: null,
      report,
    });
    assert.include(text, `: "${quoted}" `);
  });

  it("reports a conflict once, until the branch is clean again", () => {
    const conflicting = detail({ mergeability: "conflicting" });
    const first = evaluatePullRequestWatch(watch(), conflicting, noRemarks);
    assert.deepEqual(first.changes, [{ kind: "conflicting" }]);
    const { headSha: _unreadHead, ...headUnread } = conflicting;
    const unread = evaluatePullRequestWatch(first.next, headUnread, noRemarks);
    assert.deepEqual(unread.changes, []);
    assert.deepEqual(evaluatePullRequestWatch(unread.next, conflicting, noRemarks).changes, []);
    const recomputing = evaluatePullRequestWatch(
      first.next,
      detail({ mergeability: "unknown" }),
      noRemarks,
    );
    assert.deepEqual(
      evaluatePullRequestWatch(recomputing.next, conflicting, noRemarks).changes,
      [],
    );
    const clean = evaluatePullRequestWatch(first.next, detail(), noRemarks);
    assert.deepEqual(evaluatePullRequestWatch(clean.next, conflicting, noRemarks).changes, [
      { kind: "conflicting" },
    ]);
    const pushed = { headSha: "bbbbbbbbbb" };
    const recomputed = evaluatePullRequestWatch(
      first.next,
      detail({ ...pushed, mergeability: "unknown" }),
      noRemarks,
    );
    assert.deepEqual(
      evaluatePullRequestWatch(
        recomputed.next,
        detail({ ...pushed, mergeability: "conflicting" }),
        noRemarks,
      ).changes,
      [{ kind: "conflicting" }],
    );
  });

  it("reports each merge queue removal once while the head checks stay green", () => {
    const green = detail({ checks: [check("test", "success")] });
    const watching = evaluatePullRequestWatch(watch(), green, noRemarks).next;
    const removed = (id: string, removedAt: string) =>
      detail({ ...green, mergeQueueRemoval: { id, removedAt, reason: "Merge conflict" } });

    const dropped = removed("first", "2026-10-02T12:10:00Z");
    const first = evaluatePullRequestWatch(watching, dropped, noRemarks);
    assert.deepEqual(first.changes, [{ kind: "merge-queue-removed", reason: "Merge conflict" }]);
    const wake = pullRequestWatchMessage({
      number: 1,
      url: "https://github.com/o/r/pull/1",
      baseBranch: "main",
      headSha: first.next.headSha,
      report: first,
    });
    assert.deepEqual(wake.notification, {
      source: { kind: "monitor" },
      outcome: "failed",
      summary: "#1: removed from merge queue",
    });
    assert.deepEqual(evaluatePullRequestWatch(first.next, dropped, noRemarks).changes, []);
    // A read without queue news keeps the removal already told.
    const quiet = evaluatePullRequestWatch(first.next, green, noRemarks);
    assert.deepEqual(evaluatePullRequestWatch(quiet.next, dropped, noRemarks).changes, []);

    const again = removed("second", "2026-10-02T12:20:00Z");
    assert.equal(evaluatePullRequestWatch(first.next, again, noRemarks).changes.length, 1);
    const before = removed("before", "2026-10-02T11:00:00Z");
    const baseline = evaluatePullRequestWatch(
      watch({ headSha: watching.headSha, passed: true, passedChecks: watching.passedChecks }),
      before,
      noRemarks,
    );
    assert.deepEqual(baseline.changes, []);
    for (const prior of [watching, baseline.next]) {
      const skewed = evaluatePullRequestWatch(
        prior,
        removed("new", "2026-10-02T11:59:58Z"),
        noRemarks,
      );
      assert.deepEqual(skewed.changes, [{ kind: "merge-queue-removed", reason: "Merge conflict" }]);
      assert.deepEqual(
        evaluatePullRequestWatch(skewed.next, removed("new", "2026-10-02T11:59:58Z"), noRemarks)
          .changes,
        [],
      );
    }
  });

  it("stays quiet when the queue lets go of a pull request by merging it", () => {
    const watching = evaluatePullRequestWatch(watch(), detail(), noRemarks).next;
    const merging = detail({
      mergeQueueRemoval: { id: "landed", removedAt: "2026-10-02T12:10:00Z", reason: "merged" },
    });
    const read = evaluatePullRequestWatch(watching, merging, noRemarks);
    assert.deepEqual(read.changes, []);
    assert.equal(read.next.mergeQueueRemovalId, "landed");
  });

  it("stops after the wake limit unless the head moves", () => {
    const comments = [remark("reviewer", "2026-10-02T12:10:00Z")];
    const tired = watch({ headSha: "aaaaaaaaaa", wakes: PULL_REQUEST_WATCH_WAKE_LIMIT - 1 });
    assert.isTrue(evaluatePullRequestWatch(tired, detail(), comments).exhausted);
    const pushed = evaluatePullRequestWatch(tired, detail({ headSha: "cccccccccc" }), comments);
    assert.isFalse(pushed.exhausted);
    assert.equal(pushed.next.wakes, 1);
  });

  const anHourLater = (
    first: ThreadPullRequestWatch,
    read: Detail,
  ): ReadonlyArray<ReadonlyArray<string>> => {
    const kinds: Array<ReadonlyArray<string>> = [];
    let current = first;
    for (let minute = 0; minute <= 60; minute += 10) {
      const { changes, next } = evaluate(current, read, noRemarks, minute * 60_000);
      kinds.push(changes.map((change) => change.kind));
      current = next;
    }
    return kinds;
  };

  it("starts the no-checks clock while a fresh watch awaits its baseline", () => {
    assert.deepEqual(
      anHourLater(watch({ awaitingBaseline: "all" }), detail({ checks: [] })).flat(),
      ["no-checks"],
    );
  });

  it("reports a fast ci_rerun repeat failure on the same head when the job URL changes (AI-500)", () => {
    const attempt1 = {
      ...check("Verify core", "failure"),
      url: "https://github.com/AI-Escape/t4/actions/runs/49897390705/job/153774452656",
    };
    const attempt2 = {
      ...check("Verify core", "failure"),
      url: "https://github.com/AI-Escape/t4/actions/runs/49897390705/job/153803115895",
    };
    const webOk = {
      ...check("Verify web", "success"),
      url: "https://github.com/AI-Escape/t4/actions/runs/49897390705/job/153803120575",
    };

    const first = evaluatePullRequestWatch(
      watch({ headSha: "035a4ff153513cb4b33e3d0b8f28fed3e0b7d42b" }),
      detail({
        headSha: "035a4ff153513cb4b33e3d0b8f28fed3e0b7d42b",
        checks: [attempt1, webOk],
      }),
      noRemarks,
    );
    assert.deepEqual(
      first.changes.map((c) => c.kind),
      ["checks-failed", "checks-finished"],
    );
    assert.deepEqual(first.next.failedCheckKeys, [attempt1.url]);

    // Early poll right after ci_rerun still seeing attempt 1 does not double-fire.
    const stalePoll = evaluatePullRequestWatch(
      first.next,
      detail({
        headSha: "035a4ff153513cb4b33e3d0b8f28fed3e0b7d42b",
        checks: [attempt1, webOk],
      }),
      noRemarks,
    );
    assert.deepEqual(stalePoll.changes, []);

    // Fast 22s rerun finishes as failure with a new job URL before any pending poll -> wakes!
    const fastRerunFail = evaluatePullRequestWatch(
      stalePoll.next,
      detail({
        headSha: "035a4ff153513cb4b33e3d0b8f28fed3e0b7d42b",
        checks: [attempt2, webOk],
      }),
      noRemarks,
    );
    assert.deepEqual(
      fastRerunFail.changes.map((c) => c.kind),
      ["checks-failed", "checks-finished"],
    );
    assert.deepEqual(fastRerunFail.next.failedCheckKeys, [attempt2.url]);

    // Subsequent poll of attempt 2 stays quiet.
    assert.deepEqual(
      evaluatePullRequestWatch(
        fastRerunFail.next,
        detail({
          headSha: "035a4ff153513cb4b33e3d0b8f28fed3e0b7d42b",
          checks: [attempt2, webOk],
        }),
        noRemarks,
      ).changes,
      [],
    );
  });

  it("ignores Overall check status degradation and silently upgrades to real checks on unchanged head (AI-572)", () => {
    const sha = "475b632abcdef1234567890abcdef1234567890a";
    const job1 = {
      ...check("Backend tests", "failure"),
      url: "https://github.com/acme/app/actions/runs/100/job/200",
    };
    const job2 = {
      ...check("Backend tests", "failure"),
      url: "https://github.com/acme/app/actions/runs/101/job/300",
    };
    const lintOk = {
      ...check("Lint", "success"),
      url: "https://github.com/acme/app/actions/runs/100/job/201",
    };
    const overallFail = {
      ...check("Overall check status", "failure"),
      url: "https://github.com/acme/app/pull/65/checks",
    };
    const overallPass = {
      ...check("Overall check status", "success"),
      url: "https://github.com/acme/app/pull/65/checks",
    };

    // Real failure -> degraded Overall check status on unchanged head emits nothing and keeps real keys.
    const reported = evaluatePullRequestWatch(
      watch({ headSha: sha }),
      detail({ headSha: sha, checks: [job1, lintOk] }),
      noRemarks,
    );
    assert.deepEqual(
      reported.changes.map((c) => c.kind),
      ["checks-failed", "checks-finished"],
    );
    const degraded = evaluatePullRequestWatch(
      reported.next,
      detail({ headSha: sha, checks: [overallFail] }),
      noRemarks,
    );
    assert.deepEqual(degraded.changes, []);
    assert.deepEqual(degraded.next.failedChecks, ["Backend tests"]);
    assert.deepEqual(degraded.next.failedCheckKeys, [job1.url]);
    // Recovering back to the exact same job URL stays quiet.
    assert.deepEqual(
      evaluatePullRequestWatch(
        degraded.next,
        detail({ headSha: sha, checks: [job1, lintOk] }),
        noRemarks,
      ).changes,
      [],
    );
    // A subsequent real rerun with a new job URL still wakes.
    const rerunAfterDegrade = evaluatePullRequestWatch(
      degraded.next,
      detail({ headSha: sha, checks: [job2, lintOk] }),
      noRemarks,
    );
    assert.deepEqual(
      rerunAfterDegrade.changes.map((c) => c.kind),
      ["checks-failed", "checks-finished"],
    );

    // Recovery: existing watch storing Overall check status silently upgrades without duplicate wake.
    for (const storedKeys of [[overallFail.url], undefined] as const) {
      const stored = watch({
        headSha: sha,
        failedChecks: ["Overall check status"],
        ...(storedKeys === undefined ? {} : { failedCheckKeys: storedKeys }),
        checksPending: false,
      });
      const recovered = evaluatePullRequestWatch(
        stored,
        detail({ headSha: sha, checks: [job1, lintOk] }),
        noRemarks,
      );
      assert.deepEqual(recovered.changes, []);
      assert.deepEqual(recovered.next.failedChecks, ["Backend tests"]);
      assert.deepEqual(recovered.next.failedCheckKeys, [job1.url]);
      assert.isFalse(recovered.next.checksPending);

      // Polling the upgraded checks again stays quiet.
      assert.deepEqual(
        evaluatePullRequestWatch(
          recovered.next,
          detail({ headSha: sha, checks: [job1, lintOk] }),
          noRemarks,
        ).changes,
        [],
      );

      // A subsequent real rerun with a new job URL on the same head wakes normally.
      const rerun = evaluatePullRequestWatch(
        recovered.next,
        detail({ headSha: sha, checks: [job2, lintOk] }),
        noRemarks,
      );
      assert.deepEqual(
        rerun.changes.map((c) => c.kind),
        ["checks-failed", "checks-finished"],
      );
      assert.deepEqual(rerun.next.failedCheckKeys, [job2.url]);

      // Pushing a new commit wakes normally even from Overall check status.
      const pushed = evaluatePullRequestWatch(
        stored,
        detail({ headSha: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", checks: [job1, lintOk] }),
        noRemarks,
      );
      assert.deepEqual(
        pushed.changes.map((c) => c.kind),
        ["checks-failed", "checks-finished"],
      );
    }

    // Passing transitions: recovering from synthetic Overall check status wakes once with real
    // checks and replaces it; degrading from real checks to Overall check status stays quiet.
    const passedOverall = watch({
      headSha: sha,
      passed: true,
      passedChecks: ["Overall check status"],
      checksPending: false,
    });
    const recoveredPass = evaluatePullRequestWatch(
      passedOverall,
      detail({ headSha: sha, checks: [check("Backend tests", "success"), lintOk] }),
      noRemarks,
    );
    assert.deepEqual(recoveredPass.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    assert.deepEqual(recoveredPass.next.passedChecks, ["Backend tests", "Lint"]);
    // Polling the real passing checks again stays quiet.
    assert.deepEqual(
      evaluatePullRequestWatch(
        recoveredPass.next,
        detail({ headSha: sha, checks: [check("Backend tests", "success"), lintOk] }),
        noRemarks,
      ).changes,
      [],
    );
    // Degrading back to Overall check status passing stays quiet and keeps real passedChecks.
    const degradedPass = evaluatePullRequestWatch(
      recoveredPass.next,
      detail({ headSha: sha, checks: [overallPass] }),
      noRemarks,
    );
    assert.deepEqual(degradedPass.changes, []);
    assert.deepEqual(degradedPass.next.passedChecks, ["Backend tests", "Lint"]);
    // Recovering from degraded Overall check status back to the same real checks stays quiet.
    assert.deepEqual(
      evaluatePullRequestWatch(
        degradedPass.next,
        detail({ headSha: sha, checks: [check("Backend tests", "success"), lintOk] }),
        noRemarks,
      ).changes,
      [],
    );
    // A genuinely new real check finishing after upgrade still wakes.
    assert.deepEqual(
      evaluatePullRequestWatch(
        recoveredPass.next,
        detail({
          headSha: sha,
          checks: [check("Backend tests", "success"), lintOk, check("E2E", "success")],
        }),
        noRemarks,
      ).changes,
      [{ kind: "checks-passed", count: 3, required: false }],
    );
  });

  it("replays USA-5822 without wedging on Overall check status (skipped or early success) (AI-734)", () => {
    const sha = "5822abcdef1234567890abcdef1234567890abcd";
    const t0 = Date.parse(STARTED);
    const overallSkipped = {
      ...check("Overall check status", "skipped"),
      url: "https://github.com/acme/app/pull/7790/checks",
    };
    const overallSuccess = {
      ...check("Overall check status", "success"),
      url: "https://github.com/acme/app/pull/7790/checks",
    };
    const passed14 = Array.from({ length: 14 }, (_, i) => check(`job-pass-${i + 1}`, "success"));
    const skipped6 = Array.from({ length: 6 }, (_, i) => check(`job-skip-${i + 1}`, "skipped"));
    const pendingJobs = [check("Backend Quality Checks", "pending"), check("Frontend", "pending")];

    // 1. Exact USA-5822 replay: Overall (skipped) -> no wake, stays pending -> real pending -> 14 pass + 6 skipped.
    const start = watch({ awaitingBaseline: "all", checksPending: true });
    const step1 = evaluate(
      start,
      detail({ headSha: sha, checks: [overallSkipped] }),
      noRemarks,
      t0,
    );
    assert.deepEqual(step1.changes, []);
    assert.isTrue(step1.next.checksPending);
    assert.isNotNull(step1.next.checksAwaitedSince);
    assert.deepEqual(step1.next.passedChecks, []);

    const step2 = evaluate(
      step1.next,
      detail({ headSha: sha, checks: pendingJobs }),
      noRemarks,
      t0 + 60_000,
    );
    assert.deepEqual(step2.changes, []);
    assert.isTrue(step2.next.checksPending);
    assert.isNull(step2.next.checksAwaitedSince);

    const step3 = evaluate(
      step2.next,
      detail({ headSha: sha, checks: [...passed14, ...skipped6] }),
      noRemarks,
      t0 + 5 * 60_000,
    );
    assert.deepEqual(step3.changes, [
      { kind: "checks-passed", count: 14, skipped: 6, required: false },
    ]);
    assert.isFalse(step3.next.checksPending);
    assert.equal(step3.next.passedChecks.length, 14);
    assert.notInclude(step3.next.passedChecks, "Overall check status");
    const msg = pullRequestWatchMessage({
      number: 7790,
      url: "https://github.com/acme/app/pull/7790",
      baseBranch: "main",
      headSha: sha,
      report: step3,
    });
    assert.include(msg.text, "- 14 checks passed, 6 skipped on 5822abc.");
    // Re-polling the settled checks stays quiet.
    assert.deepEqual(
      evaluate(
        step3.next,
        detail({ headSha: sha, checks: [...passed14, ...skipped6] }),
        noRemarks,
        t0 + 6 * 60_000,
      ).changes,
      [],
    );

    // 2. Real early Overall (success) -> real jobs pending clears Overall -> real pass wakes.
    const earlyOverall = evaluatePullRequestWatch(
      watch({ headSha: sha }),
      detail({ headSha: sha, checks: [overallSuccess] }),
      noRemarks,
    );
    assert.deepEqual(earlyOverall.changes, [{ kind: "checks-passed", count: 1, required: false }]);
    assert.deepEqual(earlyOverall.next.passedChecks, ["Overall check status"]);
    const realPending = evaluatePullRequestWatch(
      earlyOverall.next,
      detail({ headSha: sha, checks: pendingJobs }),
      noRemarks,
    );
    assert.deepEqual(realPending.changes, []);
    assert.isTrue(realPending.next.checksPending);
    assert.deepEqual(realPending.next.passedChecks, []);
    const realPassed = evaluatePullRequestWatch(
      realPending.next,
      detail({
        headSha: sha,
        checks: [check("Backend Quality Checks", "success"), check("Frontend", "success")],
      }),
      noRemarks,
    );
    assert.deepEqual(realPassed.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    assert.deepEqual(realPassed.next.passedChecks, ["Backend Quality Checks", "Frontend"]);

    // 3. Fast CI finishing between sweeps: Overall (success) -> real pass directly wakes once.
    const directPass = evaluatePullRequestWatch(
      earlyOverall.next,
      detail({
        headSha: sha,
        checks: [check("Backend Quality Checks", "success"), check("Frontend", "success")],
      }),
      noRemarks,
    );
    assert.deepEqual(directPass.changes, [{ kind: "checks-passed", count: 2, required: false }]);
    assert.deepEqual(directPass.next.passedChecks, ["Backend Quality Checks", "Frontend"]);
  });

  it("never reports all-skipped or all-neutral checks as passed and wakes on real runs (AI-711)", () => {
    const sha = "7110abcdef1234567890abcdef1234567890abcd";
    const t0 = Date.parse(STARTED);
    const skipped11 = Array.from({ length: 11 }, (_, i) => check(`draft-job-${i + 1}`, "skipped"));
    const start = watch({ awaitingBaseline: "all", checksPending: true });

    // All-skipped draft PR stays pending without waking as passed, then emits no-checks at 15 min.
    const first = evaluate(start, detail({ headSha: sha, checks: skipped11 }), noRemarks, t0);
    assert.deepEqual(first.changes, []);
    assert.isTrue(first.next.checksPending);
    assert.isFalse(first.next.passed);
    assert.deepEqual(first.next.passedChecks, []);
    assert.isNotNull(first.next.checksAwaitedSince);

    const waiting = evaluate(
      first.next,
      detail({ headSha: sha, checks: skipped11 }),
      noRemarks,
      t0 + 10 * 60_000,
    );
    assert.deepEqual(waiting.changes, []);
    assert.isTrue(waiting.next.checksPending);

    // Draft -> ready on same SHA BEFORE 15 min: real fail and real pass both wake.
    const earlyFail = evaluate(
      waiting.next,
      detail({ headSha: sha, checks: [check("test", "failure"), ...skipped11.slice(1)] }),
      noRemarks,
      t0 + 11 * 60_000,
    );
    assert.deepEqual(
      earlyFail.changes.map((c) => c.kind),
      ["checks-failed", "checks-finished"],
    );
    const earlyPass = evaluate(
      waiting.next,
      detail({ headSha: sha, checks: [check("test", "success"), ...skipped11.slice(1)] }),
      noRemarks,
      t0 + 11 * 60_000,
    );
    assert.deepEqual(earlyPass.changes, [
      { kind: "checks-passed", count: 1, skipped: 10, required: false },
    ]);

    // After 15 min still all-skipped -> emits truthful no-checks, clears pending, keeps passedChecks empty.
    const timedOut = evaluate(
      waiting.next,
      detail({ headSha: sha, checks: skipped11 }),
      noRemarks,
      t0 + 15 * 60_000,
    );
    assert.deepEqual(timedOut.changes, [{ kind: "no-checks", minutes: 15, skipped: 11 }]);
    assert.isFalse(timedOut.next.checksPending);
    assert.isNull(timedOut.next.checksAwaitedSince);
    assert.deepEqual(timedOut.next.passedChecks, []);
    assert.include(
      pullRequestWatchMessage({
        number: 11,
        url: "https://github.com/acme/app/pull/11",
        baseBranch: "main",
        headSha: sha,
        report: timedOut,
      }).text,
      "- No checks ran on 7110abc after 15 minutes (11 skipped). None may be configured to run on this change.",
    );
    // Subsequent all-skipped poll stays quiet and does not restart the clock.
    const stillSkipped = evaluate(
      timedOut.next,
      detail({ headSha: sha, checks: skipped11 }),
      noRemarks,
      t0 + 35 * 60_000,
    );
    assert.deepEqual(stillSkipped.changes, []);
    assert.isFalse(stillSkipped.next.checksPending);
    assert.isNull(stillSkipped.next.checksAwaitedSince);

    // Draft -> ready on same SHA AFTER 15 min no-checks: real fail and real pass still wake.
    const lateFail = evaluate(
      timedOut.next,
      detail({ headSha: sha, checks: [check("test", "failure"), ...skipped11.slice(1)] }),
      noRemarks,
      t0 + 30 * 60_000,
    );
    assert.deepEqual(
      lateFail.changes.map((c) => c.kind),
      ["checks-failed", "checks-finished"],
    );
    const latePass = evaluate(
      timedOut.next,
      detail({ headSha: sha, checks: [check("test", "success"), ...skipped11.slice(1)] }),
      noRemarks,
      t0 + 30 * 60_000,
    );
    assert.deepEqual(latePass.changes, [
      { kind: "checks-passed", count: 1, skipped: 10, required: false },
    ]);

    // All-neutral checks wait 15 min and emit neutral no-checks, never passed.
    const neutralChecks = [check("info-1", "neutral"), check("info-2", "neutral")];
    const neutralStart = evaluate(
      start,
      detail({ headSha: sha, checks: neutralChecks }),
      noRemarks,
      t0,
    );
    assert.deepEqual(neutralStart.changes, []);
    assert.isTrue(neutralStart.next.checksPending);
    const neutralTimeout = evaluate(
      neutralStart.next,
      detail({ headSha: sha, checks: neutralChecks }),
      noRemarks,
      t0 + 15 * 60_000,
    );
    assert.deepEqual(neutralTimeout.changes, [{ kind: "no-checks", minutes: 15, neutral: 2 }]);
    assert.include(
      pullRequestWatchMessage({
        number: 12,
        url: "https://github.com/acme/app/pull/12",
        baseBranch: "main",
        headSha: sha,
        report: neutralTimeout,
      }).text,
      "- No checks ran on 7110abc after 15 minutes (2 neutral). None may be configured to run on this change.",
    );

    // Synthetic Overall check status (skipped) after 15 min avoids misleading "1 skipped" wording.
    const overallStart = evaluate(
      start,
      detail({ headSha: sha, checks: [check("Overall check status", "skipped")] }),
      noRemarks,
      t0,
    );
    const overallTimeout = evaluate(
      overallStart.next,
      detail({ headSha: sha, checks: [check("Overall check status", "skipped")] }),
      noRemarks,
      t0 + 15 * 60_000,
    );
    assert.deepEqual(overallTimeout.changes, [
      { kind: "no-checks", minutes: 15, summaryOnly: "skipped" },
    ]);
    assert.include(
      pullRequestWatchMessage({
        number: 13,
        url: "https://github.com/acme/app/pull/13",
        baseBranch: "main",
        headSha: sha,
        report: overallTimeout,
      }).text,
      "- No checks ran on 7110abc after 15 minutes (only skipped checks reported). None may be configured to run on this change.",
    );

    // Non-GitHub hosts (checksAlwaysReport: false, e.g. GitLab skipped pipeline) still report
    // skipped-only checks after 15 min, while truly empty lists stay quiet.
    const gitlabSkipped = detail({
      capabilities: capabilities(false),
      headSha: sha,
      checks: [check("Pipeline", "skipped")],
    });
    const gitlabStart = evaluate(start, gitlabSkipped, noRemarks, t0);
    assert.deepEqual(gitlabStart.changes, []);
    assert.isTrue(gitlabStart.next.checksPending);
    const gitlabTimeout = evaluate(gitlabStart.next, gitlabSkipped, noRemarks, t0 + 15 * 60_000);
    assert.deepEqual(gitlabTimeout.changes, [{ kind: "no-checks", minutes: 15, skipped: 1 }]);
    assert.isFalse(gitlabTimeout.next.checksPending);
    const gitlabEmptyStart = evaluate(
      start,
      detail({ capabilities: capabilities(false), headSha: sha, checks: [] }),
      noRemarks,
      t0,
    );
    const gitlabEmptyTimeout = evaluate(
      gitlabEmptyStart.next,
      detail({ capabilities: capabilities(false), headSha: sha, checks: [] }),
      noRemarks,
      t0 + 15 * 60_000,
    );
    assert.deepEqual(gitlabEmptyTimeout.changes, []);
    assert.isFalse(gitlabEmptyTimeout.next.checksPending);

    // Legacy saved watch with skipped job names in passedChecks clears them so a later real pass wakes.
    const legacySaved = watch({
      headSha: sha,
      passed: true,
      passedChecks: ["draft-job-1", "draft-job-2"],
      checksPending: false,
    });
    const healed = evaluate(
      legacySaved,
      detail({
        headSha: sha,
        checks: [check("draft-job-1", "skipped"), check("draft-job-2", "skipped")],
      }),
      noRemarks,
      t0,
    );
    assert.deepEqual(healed.changes, []);
    assert.deepEqual(healed.next.passedChecks, []);
    const readyPass = evaluate(
      healed.next,
      detail({
        headSha: sha,
        checks: [check("draft-job-1", "success"), check("draft-job-2", "success")],
      }),
      noRemarks,
      t0 + 60_000,
    );
    assert.deepEqual(readyPass.changes, [{ kind: "checks-passed", count: 2, required: false }]);

    // Awaiting approval finishing as all-skipped starts the no-checks clock instead of going silent.
    const approval = { ...check("CI", "action-required"), url: run(1) };
    const gated = evaluate(
      watch({ headSha: sha }),
      detail({ headSha: sha, checks: [approval] }),
      noRemarks,
      t0,
    );
    assert.deepEqual(gated.next.awaitingApproval, [run(1)]);
    const approvedSkipped = evaluate(
      gated.next,
      detail({ headSha: sha, checks: [{ ...check("job", "skipped"), url: `${run(1)}/job/1` }] }),
      noRemarks,
      t0 + 60_000,
    );
    assert.deepEqual(approvedSkipped.changes, []);
    assert.isTrue(approvedSkipped.next.checksPending);
    assert.isNotNull(approvedSkipped.next.checksAwaitedSince);
    const approvedTimeout = evaluate(
      approvedSkipped.next,
      detail({ headSha: sha, checks: [{ ...check("job", "skipped"), url: `${run(1)}/job/1` }] }),
      noRemarks,
      t0 + 16 * 60_000,
    );
    assert.deepEqual(approvedTimeout.changes, [{ kind: "no-checks", minutes: 15, skipped: 1 }]);
  });

  it("reports real passed and skipped counts across all checks-passed paths and required-all-skipped fallback", () => {
    const req = (name: string, status: PullRequestCheck["status"]) => ({
      ...check(name, status),
      required: true,
    });
    const t0 = Date.parse(STARTED);

    // 1. Normal gate pass with mixed required passed + skipped, then owed optional settles skipped.
    const gatePass = evaluatePullRequestWatch(
      watch(),
      detail({
        checks: [req("backend", "success"), req("docs", "skipped"), check("e2e", "pending")],
      }),
      noRemarks,
    );
    assert.deepEqual(gatePass.changes, [
      { kind: "checks-passed", count: 1, skipped: 1, required: true },
    ]);
    assert.include(
      pullRequestWatchMessage({
        number: 20,
        url: "https://github.com/acme/app/pull/20",
        baseBranch: "main",
        headSha: "aaaaaaaaaa",
        report: gatePass,
      }).text,
      "- 1 required check passed, 1 skipped on aaaaaaa.",
    );

    // 2. Settled optional owed check finishes skipped -> reports real passed + skipped counts.
    const owedSettled = evaluatePullRequestWatch(
      gatePass.next,
      detail({
        checks: [req("backend", "success"), req("docs", "skipped"), check("e2e", "skipped")],
      }),
      noRemarks,
    );
    assert.deepEqual(owedSettled.changes, [
      { kind: "checks-passed", count: 1, skipped: 2, required: false },
    ]);
    assert.include(
      pullRequestWatchMessage({
        number: 20,
        url: "https://github.com/acme/app/pull/20",
        baseBranch: "main",
        headSha: "aaaaaaaaaa",
        report: owedSettled,
      }).text,
      "- 1 check passed, 2 skipped on aaaaaaa.",
    );

    // 3. reportBaselineChecks: all-skipped waits (no premature checks-passed), mixed passes with skipped count.
    const baselineStart = watch({ awaitingBaseline: "all", notifyBaselineChecks: true });
    const baselineSkipped = evaluate(
      baselineStart,
      detail({ checks: [check("a", "skipped"), check("b", "skipped")] }),
      noRemarks,
      t0,
    );
    assert.deepEqual(baselineSkipped.changes, []);
    assert.isTrue(baselineSkipped.next.checksPending);
    assert.isTrue(baselineSkipped.next.notifyBaselineChecks);
    const baselineNoChecks = evaluate(
      baselineSkipped.next,
      detail({ checks: [check("a", "skipped"), check("b", "skipped")] }),
      noRemarks,
      t0 + 15 * 60_000,
    );
    assert.deepEqual(baselineNoChecks.changes, [{ kind: "no-checks", minutes: 15, skipped: 2 }]);
    assert.isUndefined(baselineNoChecks.next.notifyBaselineChecks);

    // reportBaselineChecks Site 3 fallback path (required passed while optional pending, optional disappears).
    const baselinePending = evaluatePullRequestWatch(
      baselineStart,
      detail({
        checks: [req("backend", "success"), check("docs", "skipped"), check("opt", "pending")],
      }),
      noRemarks,
    );
    assert.deepEqual(baselinePending.changes, []);
    assert.isTrue(baselinePending.next.notifyBaselineChecks);
    const baselineSettled = evaluatePullRequestWatch(
      baselinePending.next,
      detail({ checks: [req("backend", "success"), check("docs", "skipped")] }),
      noRemarks,
    );
    assert.deepEqual(baselineSettled.changes, [
      { kind: "checks-passed", count: 1, skipped: 1, required: false },
    ]);
    assert.isTrue(baselineSettled.baselineChecksWake);
    assert.isUndefined(baselineSettled.next.notifyBaselineChecks);

    // 4. Required-all-skipped falls back to all checks so optional running/passing checks work.
    const reqSkippedOptPending = evaluate(
      watch({ awaitingBaseline: "all", checksPending: true }),
      detail({ checks: [req("backend", "skipped"), check("frontend", "pending")] }),
      noRemarks,
      t0,
    );
    assert.deepEqual(reqSkippedOptPending.changes, []);
    assert.isTrue(reqSkippedOptPending.next.checksPending);
    assert.isNull(reqSkippedOptPending.next.checksAwaitedSince);
    const reqSkippedOptPassed = evaluate(
      reqSkippedOptPending.next,
      detail({ checks: [req("backend", "skipped"), check("frontend", "success")] }),
      noRemarks,
      t0 + 20 * 60_000,
    );
    assert.deepEqual(reqSkippedOptPassed.changes, [
      { kind: "checks-passed", count: 1, skipped: 1, required: false },
    ]);
    assert.isFalse(reqSkippedOptPassed.next.checksPending);
  });
});

describe("pullRequestWatchMessage", () => {
  it("is never offered back as a Tab suggestion", () => {
    const { text } = pullRequestWatchMessage({
      number: 42,
      url: "https://github.com/acme/app/pull/42",
      baseBranch: "main",
      headSha: "0123456789abcdef",
      report: {
        changes: [{ kind: "checks-passed", count: 8, required: true }],
        next: watch(),
        exhausted: false,
      },
    });
    const turn = {
      message: {
        messageId: MessageId.make("message:watch"),
        text: "watch this pr",
        attachments: [],
        createdBy: "user",
        creationSource: "server",
      },
      inlineContextLength: 0,
      appThread: {
        lineage: {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: ThreadId.make("t"),
        },
      },
    } as const;
    assert.isNull(offerablePromptSuggestion(turn, text));
    assert.equal(
      offerablePromptSuggestion(turn, "Update the PR description too"),
      "Update the PR description too",
    );
  });
});
