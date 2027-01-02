/**
 * t4 fork: session-tooling MCP tools - handoffs with an explicit ledger
 * effect, what a thread owes, the user's decisions, and linked issues.
 * Behaviour contract: t4's `t3agents.py` (`cmd_handoff`, `cmd_owed`,
 * `cmd_decisions`); docs/t4/DESIGN.md.
 */
import { OrchestratorMcpFailure, ProjectId, ThreadId } from "@t3tools/contracts";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as ThreadLaunch from "../../../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../../../project/ProjectService.ts";
import * as T4Config from "../../../t4/T4Config.ts";
import * as T4Delivery from "../../../t4/T4Delivery.ts";
import * as T4Ledger from "../../../t4/T4Ledger.ts";
import * as T4ReplyWatch from "../../../t4/T4ReplyWatch.ts";
import * as T4RunWatch from "../../../t4/T4RunWatch.ts";
import * as T4Store from "../../../t4/T4Store.ts";

const ThreadRef = Schema.String.annotate({
  description:
    "A thread: its id, the first characters of its id (as `t3_thread_list` shows), or its exact or unique partial title.",
});

const common = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ThreadLaunch.ThreadLaunchService,
    Project.ProjectService,
    T4Config.T4ServerConfig,
    T4Delivery.T4Delivery,
    T4Ledger.T4Ledger,
    T4Store.T4Store,
    SecureRandom.SecureRandom,
    // T3's database, for `t3_decisions` (t4/T4Decisions.ts).
    SqlClient.SqlClient,
  ],
};

const ThreadSummary = Schema.Struct({
  threadId: ThreadId,
  shortId: Schema.String,
  title: Schema.String,
  state: Schema.String,
});

export const HandoffTool = Tool.make("t3_handoff", {
  ...common,
  description: [
    "Hand work to another thread with an explicit effect on the handoff ledger (who owes whom an answer). The ledger moves only on these flags, never on wording.",
    "Without `to`: hand finished work to the release manager of the PR's project (queues the PR, stops your watch on it, asks it to release; combine with `done` when answering a spawn/handback). Creates and pins a release manager if none exists; the release manager itself must pass `to`.",
    "With `to` (even to a release manager): send a direct thread-to-thread handoff honoring `done` (settles what you owe them), `ask` (they owe you a reply), or `fyi` (neither) without queuing any PR. `done` combines with `ask` or `fyi`.",
    "A running recipient gets `ask` steered into its turn at once; `done` and `fyi` wait until that turn ends so its command is never cut; `interrupt` restarts the turn with your message.",
    "`check` returns that release manager without sending anything.",
  ].join(" "),
  parameters: Schema.Struct({
    message: Schema.optional(
      Schema.String.annotate({ description: "What you hand over. Required unless `check`." }),
    ),
    clientRequestId: Schema.optional(
      Schema.String.annotate({
        description:
          "Retry key: a handoff repeated with it (or with the same message within an hour) is sent once; the repeat returns the first result.",
      }),
    ),
    to: Schema.optional(ThreadRef),
    done: Schema.optional(Schema.Boolean),
    ask: Schema.optional(Schema.Boolean),
    fyi: Schema.optional(Schema.Boolean),
    interrupt: Schema.optional(Schema.Boolean),
    check: Schema.optional(Schema.Boolean),
    includeRetired: Schema.optional(
      Schema.Boolean.annotate({
        description:
          "With `check` or no `to`: also consider a settled or archived release manager.",
      }),
    ),
  }),
  success: Schema.Struct({
    to: Schema.NullOr(ThreadSummary),
    isReleaseManager: Schema.Boolean,
    createdReleaseManager: Schema.Boolean,
    delivery: Schema.NullOr(Schema.String),
    settled: Schema.Number,
    nowOwesYou: Schema.Boolean,
    youStillOweThem: Schema.Boolean,
    notes: Schema.Array(Schema.String),
  }),
})
  .annotate(Tool.Destructive, false)
  // t4 fork: acts as the calling thread, so outside clients never see it.
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const OwedEntry = Schema.Struct({
  id: Schema.String,
  kind: Schema.String,
  from: ThreadSummary,
  to: ThreadSummary,
  summary: Schema.String,
  createdAt: Schema.String,
  age: Schema.String,
});

const OwedTool = Tool.make("t3_owed", {
  ...common,
  description:
    "What you still owe: open handoffs to your thread, oldest first. Answer with `t3_handoff` (omit `to` with `done` to hand a PR to the release manager; otherwise `to` that thread, `done`, plus `fyi` if asking nothing back). `all` lists every open entry in your project. Debts to settled, archived, or deleted threads are void and omitted.",
  parameters: Schema.Struct({
    all: Schema.optional(Schema.Boolean),
    projectId: Schema.optional(ProjectId),
  }),
  success: Schema.Struct({ entries: Schema.Array(OwedEntry) }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const DecisionEntry = Schema.Struct({
  answeredAt: Schema.String,
  threadId: ThreadId,
  threadTitle: Schema.String,
  question: Schema.String,
  answer: Schema.String,
  isNote: Schema.Boolean.annotate({
    description:
      "True when the answer contains more than option picks. A note may include a choice. Its wording determines scope and duration.",
  }),
});

const DecisionsTool = Tool.make("t3_decisions", {
  ...common,
  description:
    "Card notes for this project (14 days). `isNote` alone sets no rule. `all` covers all projects. `picks` adds choices. `search` matches question, answer or title (case-insensitive OR), most hits then newest.",
  parameters: Schema.Struct({
    days: Schema.optional(Schema.Number),
    all: Schema.optional(Schema.Boolean),
    picks: Schema.optional(Schema.Boolean),
    search: Schema.optional(Schema.String),
    limit: Schema.optional(Schema.Int.check(Schema.isGreaterThan(0))),
    full: Schema.optional(
      Schema.Boolean.annotate({
        description: "Full questions, not 160-char previews; large output saved to file.",
      }),
    ),
  }),
  success: Schema.Struct({
    decisions: Schema.Array(DecisionEntry),
    omittedPicks: Schema.Number.annotate({
      description: "Option picks left out (pass `picks` to see them).",
    }),
    truncated: Schema.Boolean.annotate({
      description:
        "Text or entries were shortened; pass `full: true`, remove `limit` or narrow `search` and `days` to recover them.",
    }),
  }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const IssueTarget = {
  identifier: Schema.optional(
    Schema.String.annotate({ description: "The issue identifier, e.g. USA-1234." }),
  ),
  url: Schema.optional(Schema.String.annotate({ description: "The issue URL." })),
  thread: Schema.optional(ThreadRef.annotate({ description: "Omit for your own thread." })),
};

const IssueLinkEntry = Schema.Struct({
  provider: Schema.String,
  identifier: Schema.String,
  url: Schema.NullOr(Schema.String),
  title: Schema.NullOr(Schema.String),
  linkedAt: Schema.String,
});

const LinkIssueTool = Tool.make("link_issue", {
  ...common,
  description:
    "Link an issue (Linear) to a thread, making that thread its owner: link every issue you take ownership of. Linking an issue another open thread owns is refused, naming that thread, unless `force`. Settling or archiving a thread releases its issues.",
  parameters: Schema.Struct({
    ...IssueTarget,
    title: Schema.optional(Schema.String),
    force: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Struct({
    linked: Schema.Boolean,
    alreadyLinked: Schema.Boolean,
    issue: IssueLinkEntry,
    previousOwner: Schema.NullOr(ThreadSummary),
  }),
}).annotate(Tool.Destructive, false);

const UnlinkIssueTool = Tool.make("unlink_issue", {
  ...common,
  description:
    "Unlink an issue from a thread, e.g. one you hand back. Unlinking an issue that isn't linked succeeds with wasLinked=false.",
  parameters: Schema.Struct(IssueTarget),
  success: Schema.Struct({ wasLinked: Schema.Boolean, identifier: Schema.String }),
}).annotate(Tool.Destructive, false);

const ListThreadIssuesTool = Tool.make("list_thread_issues", {
  ...common,
  description:
    "The issues linked to a thread (omit `thread` for yours), and whether the thread currently owns them (it does while it is open).",
  parameters: Schema.Struct({ thread: IssueTarget.thread }),
  success: Schema.Struct({ owner: Schema.Boolean, issues: Schema.Array(IssueLinkEntry) }),
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const SetThreadRoleTool = Tool.make("set_thread_role", {
  ...common,
  description:
    "Give a thread its role: `pm` for a thread that coordinates threads it launched (the dashboard groups them under it, and it gets no reminder cards), `owner` for one that does its own work. Omit `thread` for yours. A release manager is one by being the project's release manager.",
  parameters: Schema.Struct({
    role: Schema.Literals(["pm", "owner"]),
    thread: Schema.optional(ThreadRef),
  }),
  success: Schema.Struct({ threadId: Schema.String, role: Schema.String }),
}).annotate(Tool.Destructive, false);

const WatchWorkflowRunTool = Tool.make("watch_workflow_run", {
  ...common,
  dependencies: [...common.dependencies, T4RunWatch.T4RunWatch],
  description:
    "Be woken when GitHub Actions runs finish, instead of blocking on `gh run watch` / `ci watch` or polling, then END YOUR TURN. `commit` (a merge commit's SHA) follows EVERY run for that commit, including runs that start later - a staging train and the production deploy it triggers - and wakes you when a run fails or when nothing for the commit is still running (a stage's end; checked once a minute); use it for a release. `runId` follows one run. While you wait, handoffs and messages start your turn at once. A run that already finished is reported right away.",
  parameters: Schema.Struct({
    commit: Schema.optional(
      Schema.String.annotate({
        description: "A commit SHA: follow every run for it, later ones included.",
      }),
    ),
    runId: Schema.optional(
      Schema.Union([Schema.String, Schema.Number]).annotate({
        description: "One workflow run's id (the number in its URL).",
      }),
    ),
    repository: Schema.optional(
      Schema.String.annotate({
        description: "owner/repo. Default: the repository of your checkout.",
      }),
    ),
    note: Schema.optional(
      Schema.String.annotate({
        description: "A short line to have repeated in the wake message (what to do next).",
      }),
    ),
  }),
  success: Schema.Struct({
    watching: Schema.Boolean,
    runId: Schema.String,
    name: Schema.String,
    status: Schema.String,
    conclusion: Schema.String,
    url: Schema.String,
    failedJobs: Schema.Array(Schema.String),
    runs: Schema.optional(
      Schema.Array(
        Schema.Struct({ runId: Schema.String, name: Schema.String, status: Schema.String }),
      ),
    ),
    next: Schema.String,
  }),
})
  .annotate(Tool.Destructive, false)
  // t4 fork: acts as the calling thread, so outside clients never see it.
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

// t4 fork (AI-143): a thread waiting on someone outside t4 - a customer, supplier or staff member.
const WaitForReplyTool = Tool.make("wait_for_reply", {
  ...common,
  dependencies: [...common.dependencies, T4ReplyWatch.T4ReplyWatch],
  description:
    "After you ask a customer, supplier or staff member something (where each answers: the client's AGENTS.md), be woken when they reply, then END YOUR TURN. t4 runs `check` in your checkout every minute or so at no AI cost; its first output reaches you as one message. The wait stays open until they reply: past `deadline` it goes on the user's daily waiting-on-people card (you are not woken; never card the user about it), and the user's decision reaches you as a message. `follow: true`: every new message in the conversation (an email thread, an issue chat) wakes you until `deadline` or `cancel`. `email` builds the check from the user's mailbox. Same `who` replaces that watch; `cancel: true` ends it.",
  parameters: Schema.Struct({
    who: Schema.String.annotate({
      description: 'Who you wait on, as the user knows them: "Dolma", "Korin at Vollrath".',
    }),
    about: Schema.optional(
      Schema.String.annotate({
        description: 'A few words: what you asked ("USA-3097 early-pay terms").',
      }),
    ),
    check: Schema.optional(
      Schema.String.annotate({
        description:
          'Prints the reply once it exists, nothing before; exit 0; returns at once. `$T4_WATCH_SINCE` is when you called (with `follow`, the last find): `usars chat replies USA-3097 --since "$T4_WATCH_SINCE" --from Dolma`.',
      }),
    ),
    email: Schema.optional(
      Schema.Struct({
        from: Schema.optional(
          Schema.String.annotate({ description: "Their address(es), comma-separated." }),
        ),
        thread: Schema.optional(
          Schema.String.annotate({
            description: "A message id in the conversation (from `email`).",
          }),
        ),
      }).annotate({
        description: "Wait for mail from them and/or in that conversation, instead of `check`.",
      }),
    ),
    deadline: Schema.optional(
      Schema.String.annotate({
        description:
          "When the wait counts as overdue on the user's daily card: 1h, 1d, 3d (up to 14d). Default 1d for `check`, 2d for `email`. Put a real date in `about`.",
      }),
    ),
    every: Schema.optional(
      Schema.String.annotate({
        description: "How often to check (1m-60m). Default 1m for waits of 3h or less, else 5m.",
      }),
    ),
    follow: Schema.optional(
      Schema.Boolean.annotate({
        description: "Keep watching after each message. Default deadline 7d.",
      }),
    ),
    cancel: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Struct({
    waiting: Schema.Boolean,
    who: Schema.String,
    check: Schema.String,
    deadline: Schema.String,
    next: Schema.String,
  }),
})
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

// t4 fork (AI-177, AI-695): the comms role's daily waiting-on-people card.
const WaitRow = Schema.Struct({
  n: Schema.Number,
  id: Schema.String,
  who: Schema.String,
  about: Schema.NullOr(Schema.String),
  via: Schema.NullOr(Schema.String),
  thread: ThreadSummary,
  asked: Schema.String.annotate({
    description: "When they were asked (Pacific) and how long ago.",
  }),
  due: Schema.String,
  overdue: Schema.Boolean,
  bumps: Schema.Number,
  lastBump: Schema.NullOr(Schema.String),
  bundled: Schema.Boolean,
  bundledAt: Schema.NullOr(Schema.String),
  failing: Schema.NullOr(Schema.String),
});

const WaitsTool = Tool.make("waits", {
  ...common,
  dependencies: [...common.dependencies, T4ReplyWatch.T4ReplyWatch],
  description:
    "Open person waits across threads, overdue first. Comms daily card: `digest: true` opens a digest if any wait is overdue or one person has >=`minGroupSize` (default 5) unbundled waits.",
  parameters: Schema.Struct({
    digest: Schema.optional(Schema.Boolean),
    all: Schema.optional(Schema.Boolean.annotate({ description: "Include `follow` watches." })),
    minGroupSize: Schema.optional(Schema.Number),
  }),
  success: Schema.Struct({
    waits: Schema.Array(WaitRow),
    digest: Schema.NullOr(Schema.String),
    next: Schema.String,
  }),
})
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const ResolveWaitTool = Tool.make("resolve_wait", {
  ...common,
  dependencies: [...common.dependencies, T4ReplyWatch.T4ReplyWatch],
  description:
    'Comms only: resolve waits. bump: wake thread to nudge; bundled: advance deadline quietly; go_ahead: proceed; info: send `note` (`source: "reply"` for routed replies); drop: cancel. `ignoreClosed: true` skips closed waits; `done: true` closes digest.',
  parameters: Schema.Struct({
    decisions: Schema.optional(
      Schema.Array(
        Schema.Struct({
          wait: Schema.String.annotate({
            description: "Wait id or digest number.",
          }),
          action: Schema.Literals(["bump", "bundled", "go_ahead", "info", "drop"]),
          note: Schema.optional(Schema.String.annotate({ description: "Details for the thread." })),
          source: Schema.optional(Schema.Literals(["user", "reply"])),
        }),
      ),
    ),
    ignoreClosed: Schema.optional(Schema.Boolean),
    done: Schema.optional(Schema.Boolean),
  }),
  success: Schema.Struct({
    results: Schema.Array(Schema.String),
    digestClosed: Schema.Boolean,
  }),
})
  .annotate(Tool.Destructive, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

const ReleaseState = Schema.Literals(T4Store.RELEASE_STATES);

const PrRef = Schema.Struct({
  pr: Schema.Number,
  project: Schema.optional(
    Schema.String.annotate({ description: "Its project's title or id. Default: yours." }),
  ),
});

const ReleaseBlocker = Schema.Struct({
  pr: Schema.optional(Schema.Number),
  project: Schema.optional(Schema.String),
  event: Schema.optional(Schema.String),
  notBefore: Schema.optional(Schema.String),
});
const ReleaseDependency = {
  blockedBy: Schema.optional(ReleaseBlocker),
  nextAction: Schema.optional(Schema.String),
  managerThreadId: Schema.optional(Schema.String),
  outcome: Schema.optional(Schema.String),
  userPause: Schema.optional(Schema.Boolean),
};

/** Only on rows of another project's queue. */
const OtherProject = { project: Schema.optional(Schema.String) };

const ReleaseEntry = Schema.Struct({
  ...ReleaseDependency,
  ...OtherProject,
  pr: Schema.Number,
  state: ReleaseState,
  title: Schema.NullOr(Schema.String),
  issue: Schema.NullOr(Schema.String),
  owner: Schema.NullOr(ThreadSummary),
  commit: Schema.NullOr(Schema.String),
  note: Schema.NullOr(Schema.String),
  queuedAt: Schema.String,
  mergedAt: Schema.NullOr(Schema.String),
  stagedAt: Schema.NullOr(Schema.String),
  shippedAt: Schema.NullOr(Schema.String),
});

const CompactReleaseEntry = Schema.Struct({
  ...ReleaseDependency,
  ...OtherProject,
  pr: Schema.Number,
  state: ReleaseState,
  since: Schema.String.annotate({ description: "How long it has been in this state." }),
  title: Schema.NullOr(Schema.String),
  issue: Schema.NullOr(Schema.String),
  owner: Schema.NullOr(Schema.String),
  note: Schema.NullOr(Schema.String),
  commit: Schema.NullOr(Schema.String),
  changed: Schema.Boolean.annotate({ description: "Changed since your last read." }),
});

const ReleaseQueueTool = Tool.make("release_queue", {
  ...common,
  description: [
    "Read open PRs oldest first. Managers see the project, others see their own and waits. An owner handoff naming a PR queues it.",
    "waitFor a PR in any project. Continue if already live, else end your turn. stopWaiting cancels. Owners and waiters hear shipped or dropped once.",
    "Only the manager writes prs. Held needs blockedBy {pr, project?} or {event, notBefore?} + nextAction, or userPause: true for human pauses (note-only keeps an existing hold). Clear events with clearedEvent. Recheck on wake; no merge approval.",
    "Shipped = live in prod. Dropped removes a PR. Staging/failed are silent; ask owners via t3_handoff. Feature merges notify owner, branch thread and waiters. notify: false records only.",
  ].join(" "),
  parameters: Schema.Struct({
    prs: Schema.optional(
      Schema.Array(
        Schema.Struct({
          pr: Schema.Number,
          state: ReleaseState,
          blockedBy: Schema.optional(ReleaseBlocker),
          nextAction: Schema.optional(Schema.String),
          userPause: Schema.optional(Schema.Boolean),
          owner: Schema.optional(
            ThreadRef.annotate({ description: "Owning thread, if t4 doesn't know it." }),
          ),
          title: Schema.optional(Schema.String),
          issue: Schema.optional(Schema.String),
          commit: Schema.optional(
            Schema.String.annotate({ description: "Merge commit (or the train's head)." }),
          ),
          note: Schema.optional(
            Schema.String.annotate({
              description: "One line: why it is held or dropped, or why it failed.",
            }),
          ),
        }),
      ),
    ),
    notify: Schema.optional(Schema.Boolean),
    all: Schema.optional(
      Schema.Boolean.annotate({
        description: "Whole project's queue plus PRs shipped in 7 days.",
      }),
    ),
    detail: Schema.optional(
      Schema.Boolean.annotate({ description: "Full rows (owner ids, every timestamp)." }),
    ),
    clearedEvent: Schema.optional(Schema.String),
    waitFor: Schema.optional(PrRef),
    stopWaiting: Schema.optional(PrRef),
  }),
  success: Schema.Struct({
    entries: Schema.Array(Schema.Union([CompactReleaseEntry, ReleaseEntry])),
    notified: Schema.Array(Schema.String),
    notes: Schema.Array(Schema.String),
  }),
})
  .annotate(Tool.Destructive, false)
  // t4 fork: acts as the calling thread, so outside clients never see it.
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const T4Toolkit = Toolkit.make(
  HandoffTool,
  OwedTool,
  DecisionsTool,
  LinkIssueTool,
  UnlinkIssueTool,
  ListThreadIssuesTool,
  SetThreadRoleTool,
  WatchWorkflowRunTool,
  WaitForReplyTool,
  WaitsTool,
  ResolveWaitTool,
  ReleaseQueueTool,
);
