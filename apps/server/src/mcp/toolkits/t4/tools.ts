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
    "Without `to`: hand your finished work to this project's release manager. That always asks it to release (it then owes you an answer); a release manager is created and pinned if the project has none. The release manager itself must name `to`.",
    "With `to`: say what the handoff does - `done` answers what you owe that thread (settles its handoff to you), `ask` makes it owe you a reply, `fyi` does neither. `done` combines with `ask` (finished, and asking something new) or `fyi` (finished, nothing more). A handoff to a release manager from any other thread is always a request.",
    "A running recipient gets an `ask` steered into its turn at once; `done` and `fyi` wait until that turn ends, so the command it runs is never cut. `interrupt` stops its running turn and restarts it with your message.",
    "`check` returns the project's release manager without sending anything.",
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
    "What you still owe: open handoffs to your thread, oldest first. Answer each with `t3_handoff` (`to` that thread, `done`; add `fyi` when you ask nothing back). `all` lists every open entry in your project. A debt to a thread that has since settled, archived or been deleted is void and not listed.",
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
    "Be woken when GitHub Actions runs finish, instead of blocking on `gh run watch` / `ci watch` or polling, then END YOUR TURN. `commit` (a merge commit's SHA) follows EVERY run for that commit, including runs that start later - a staging train and the production deploy it triggers - and wakes you when a run fails or when nothing for the commit is still running (each stage's end; checked every 30 s); use it for a release. `runId` follows one run. While you wait, handoffs and messages start your turn at once. A run that already finished is reported right away.",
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

// t4 fork (AI-177): the comms role's daily waiting-on-people card.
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
  failing: Schema.NullOr(Schema.String),
});

const WaitsTool = Tool.make("waits", {
  ...common,
  dependencies: [...common.dependencies, T4ReplyWatch.T4ReplyWatch],
  description:
    "Every open wait on a person across this client's threads (wait_for_reply), overdue first, numbered. For the comms role's daily card: `digest: true` records that you are posting it, so the user's answer is owed until `resolve_wait` with `done: true`.",
  parameters: Schema.Struct({
    digest: Schema.optional(Schema.Boolean),
    all: Schema.optional(
      Schema.Boolean.annotate({ description: "Include conversations followed (`follow`)." }),
    ),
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
    "Comms role only: deliver the user's decision on waits to their threads. bump: the thread asks again, the wait stays open; go_ahead: carry on without the answer; info: the user's news (in `note`); drop: stop waiting. Each reaches its thread before the wait changes. `done: true` closes your open digest once every decision in the user's answer is sent.",
  parameters: Schema.Struct({
    decisions: Schema.optional(
      Schema.Array(
        Schema.Struct({
          wait: Schema.String.annotate({
            description: "The wait's id, or its number on your latest `waits` digest.",
          }),
          action: Schema.Literals(["bump", "go_ahead", "info", "drop"]),
          note: Schema.optional(
            Schema.String.annotate({ description: "The user's words for this wait." }),
          ),
        }),
      ),
    ),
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

const ReleaseEntry = Schema.Struct({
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

const PrRef = Schema.Struct({
  pr: Schema.Number,
  project: Schema.optional(
    Schema.String.annotate({ description: "Its project's title or id. Default: yours." }),
  ),
});

const ReleaseQueueTool = Tool.make("release_queue", {
  ...common,
  description: [
    "The release manager's queue, kept by t4 (the dashboard shows it as what is on staging). Without `prs`: the PRs not yet shipped, oldest first, as compact rows (`changed` marks rows changed since your last read; `detail` for full rows). A release manager sees its whole queue; any other thread sees its own PRs and those it waits on (`all`: the whole project, plus PRs shipped in the last 7 days). Owners hear only `shipped:` (or `dropped:`), without reading it: t4 watches production deploys and sends it when a deploy contains the PR - no wakes to check.",
    "`waitFor` a PR (any project, merged or not) blocking your work: you hear once, when it is live in production; `stopWaiting` undoes it.",
    "With `prs` (release manager only): record each PR's state: queued (handed off, not merged), merged (on the release branch), staging, held (waiting on the user, e.g. a promotion they gate), shipped (live), failed, dropped (won't ship from here: withdrawn, cancelled, transferred; removes it). An owner's handoff naming its PR queues it. A write returns only its rows and a count.",
    "Moving a PR to shipped or dropped notifies its owner (done + fyi) and its waiters - one message per owner per call. staging and failed notify no one: when a failure needs the owner, `t3_handoff` it to them with `ask`; a failed PR stays yours and its owner hears `shipped:` when a later deploy contains it. `merged` into a feature branch tells its owner, the thread on that branch and its waiters; `notify: false` records only.",
  ].join(" "),
  parameters: Schema.Struct({
    prs: Schema.optional(
      Schema.Array(
        Schema.Struct({
          pr: Schema.Number,
          state: ReleaseState,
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
