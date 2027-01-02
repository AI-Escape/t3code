# T3 Code, AI-Escape fork: session tooling for t4

This fork is T3 Code v0.1.0 (Orchestrator V2) with its session tooling
extended: handoffs and an obligation ledger between threads, a per-project
release-manager role, guarded settling, worktree spawning with short paths,
one-shot and cron wakes, decisions, and stall recovery. These are T3
features, exposed through T3's own MCP server, HTTP API and instructions.

t4 (`AI-Escape/t4`) used to provide them from outside (`t3agents.py`: CLIs, a
1-minute tick and JSON state files). With this fork, t4 is the dashboard,
the client instructions and skills, and isolation (per-client containers,
the Docker sidecar, ports, the reaper, test slots, the `pkill`/`gh` guards).

**Behaviour contract:** everything t4 does today keeps working exactly as it
does. Each feature below cites the `t3agents.py` function it is taken from;
that code is the spec. Every existing T3 tool stays available. A T3 tool whose
behaviour touches these features is updated to respect them; the rest are
unchanged.

## 1. MCP tools

### Extended T3 tools

| Tool                                                                                      | From                                                | Change                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         |
| ----------------------------------------------------------------------------------------- | --------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `t3_thread_send`                                                                          | `cmd_msg`, `deliver`                                | Messages between threads carry the sender header `Message from thread "<title>" (<short>):`. The two delivery notes are prepended when they apply: an unanswered ask-user question the message may have closed ("this message is NOT their answer … ask again"; a message-mode card stays open and gets no note - AI-114: the user saw it atop every handoff and agents repeated it), and a Claude tool call cancelled by the steer ("this message cancelled it - not the user"). Archived targets are refused. A plain (`auto`) message from another thread waits for a running turn to end instead of steering into it, so the command it runs is never cut; `steer` cuts in, `restart` is t4's `--interrupt`. A message after a pending settle cancels it unless it is a notice (see `t3_thread_organize`). Release managers receive turns on the RM model. |
| `t3_thread_organize` (`settle`)                                                           | `cmd_settle`, `tick_settles`, `dev_footprint`       | Refused for release managers ("release managers never settle") and while the thread owes anything (lists who, voiding closed askers). Retires the worktree's dev footprint with the repo's `scripts/*dev-retire` when there is one ("no dev environment to retire" otherwise; failure is left to the reaper). Notes pending wakes. Settles when the turn ends (existing `settlesWhenTurnEnds`); a later non-notice message cancels the request and tells the thread. `archive` on an asker voids debts owed to it.                                                                                                                                                                                                                                                                                                                                             |
| `t3_thread_launch`                                                                        | `cmd_spawn`, `create_worktree`, `new_thread`        | `workspaceStrategy: worktree` names the directory by the worktree naming setting (§3): issue id from the branch, else a slug, `-2…` suffixes, full branch kept, started from `origin/<base>`, project setup scripts run. New: `anyway` (the live-thread guard: running or active <3 h in the project, excluding the caller and release managers, refuses unless set), `modelPreset` (named selections, e.g. the dashboard's Codex/Claude presets), full access by default. When the caller is a thread: a parent→child `spawn` ledger entry and the spawn footer (release-manager wording when the parent is one).                                                                                                                                                                                                                                             |
| `create_threads`                                                                          | —                                                   | Same parent→child ledger entries and footers as `t3_thread_launch` when called from a thread; same live-thread guard.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `delegate_task`                                                                           | —                                                   | Unchanged behaviour. Its child threads are listed with their parent (lineage) in `t3_thread_list`; the instructions say when to delegate versus launch.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `schedule_task`, `list_scheduled_tasks`, `update_scheduled_task`, `delete_scheduled_task` | `cmd_wake`, `wake_list/cancel/adjust`, `tick_wakes` | New schedules: one-shot `{type:'at', at}` and `{type:'in', delayMs}`, and `{type:'cron', expression}` (5 fields) alongside `interval`, `fixed_time` and `webhook`. New `threadId` target (wake another thread). `onlyAtThisTime` on a one-shot for a step that must not be done late (AI-889). Thread-bound wakes: at most 8 pending per thread, one-shots at most 30 days out, intervals at least 5 minutes. A thread-bound run is delivered as `WAKE #<n> (you scheduled this <when>):` + note, with the recurring footer; archived or deleted targets drop the wake; a failed delivery retries next minute. List/update/delete give wake list/adjust/cancel.                                                                                                                                                                                                |
| `t3_thread_list`                                                                          | `cmd_sessions`                                      | Each thread also reports `isReleaseManager`, `owes` and `owedBy` counts, the caller marker, and the t4 state (running / waiting-you / settled / snoozed / idle / archived). New `allProjects` option.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `t3_thread_read`                                                                          | `cmd_show`                                          | Adds the ledger entries the thread owes and is owed, and the release-manager flag.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                             |
| `t3_thread_update`                                                                        | `cmd_title`                                         | Unchanged (`rename` covers it).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `t3_worktree_handoff`                                                                     | —                                                   | Uses the worktree naming setting.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `request_secret`                                                                          | —                                                   | Returns `pending` at once; the card stays open until the user answers, through restarts. The answer reaches the agent as a message (`secret_request.record` `wake`): the file path (written first; one per field for upstream's `fields` cards) or the one-use secretRef, or the decline. Only Stop or archiving the thread closes it; the same label asked again replaces an older open card. `timeoutMs` is ignored (upstream waited up to an hour, then closed the card).                                                                                                                                                                                                                                                                                                                                                                                   |

### New T3 tools

| Tool             | From                                                      | Behaviour                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| ---------------- | --------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `t3_handoff`     | `cmd_handoff`, `settle_owed`, `record_handoff`, `find_rm` | Hand work over with an explicit ledger effect. Parameters: `message`, `to?`, `done?`, `ask?`, `fyi?`, `interrupt?`, `check?`, `includeRetired?`. Without `to`: release handoff to the release manager of the project whose repository holds the named PR (the caller's own project when it names none or only an unlinked bare number), always `ask` (the RM itself is refused; `fyi` refused; so is a number linked in two repositories, or a repository no project has), runs `handoffGuard`, attaches the user's latest word, queues the named PR, and stops watching only that PR (or its project's watched PRs if none is named); if no RM exists, creates `Release manager — <project>` on the RM model, pins it, records it, and delivers intro + handoff as its first turn. With `to` (even to a release manager): direct thread-to-thread handoff requiring one of `done`/`ask`/`fyi` (`fyi`+`ask` refused, self refused), honoring the flags verbatim without queuing any PR, stopping watches, or running `handoffGuard`. Direct messages to an RM carry its queue brief, label the header as a non-release direct message, and return a recovery note when an unqueued or failed PR is mentioned (or on a direct `ask` with no PR). `done` settles every open entry from target→caller. Header `HANDOFF from "<title>" (<short>, <where>), <labels>:`; reply footer when asking (RM `ask` footers teach omitting `to` for releases vs passing `to` for direct replies, also to an owner in another project whose PR is in the RM's repository; handoffs to an RM omit the footer in favor of its queue brief). Non-asking deliveries (`done`-only and `fyi`) are recorded as notices and wait for a running turn to end, while `ask` steers in; pure `fyi` within 10 min is bundled by `fyiDigest`. A repeat with the same `clientRequestId`, or the same parameters and message within an hour, returns the first result. `ask` opens or updates the single (from, to) entry. Result: delivery mode, entries settled, "now owes you", and "you still owe them". `check` returns the release manager or none, for the PR in `message` when given. |
| `t3_owed`        | `cmd_owed`, `requester_closed`                            | What the caller owes (or, with `all`, the whole project), oldest first; debts to a settled, archived or deleted asker are void and omitted.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `t3_decisions`   | `cmd_decisions`                                           | Card notes for this project over `days` (default 14). `all` spans projects. `picks` includes option picks. `isNote` records whether the answer went beyond the offered labels. A note can include both a choice and conditions.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `wait_for_reply` | (new, AI-143)                                             | A thread waiting on someone outside t4 (customer, supplier, staff): `who`, `about?`, and `check` (a shell command that prints the reply once it exists, nothing before, and returns at once) or `email` (`from` / `thread`, built into `email replies --since <now> ...`), `deadline?` (1m-14d; default 1h, 2d for email), `every?` (1m-60m; default 1m up to a 3h wait, else 5m), `cancel?`. Same `who` replaces the watch; at most 5 per thread. Stored in `t4_meta` (`reply-watches`); the `t4-reply-watches` job runs each due check with `bash -c` in the thread's checkout (BASH_ENV gives it the client's keys and t4's helpers, 90 s timeout) and posts one message: `REPLY from ...` with the output, `NO REPLY ... by <deadline PT>`, or after 5 failures in a row the error. A settled, archived or deleted thread's watches are dropped silently. `/api/t4/state` lists them as `replyWatches`; the dashboard's "Waiting on a reply" lane.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |

### Linked issues (Linear)

Threads get linked issues the way T3 already links pull requests: a stored
list on the thread, not inferred from its title or branch (today's t4
dashboard and `spawn` parse an issue id out of the title/branch).

- Thread state: `linkedIssues` — `{ provider: "linear", identifier: "USA-1234",
  url, title, linkedAt }[]`, in thread shells (`/api/orchestration/shell`),
  `t3_thread_list` and `t3_thread_read`.
- New tools, mirroring `link_pull_request` / `unlink_pull_request` /
  `list_thread_pull_requests`: `link_issue` (identifier or URL; linking an
  issue another open thread owns is refused unless `force`, naming that
  thread), `unlink_issue`, `list_thread_issues`.
- Ownership: an issue is owned by the open (not settled/archived) thread that
  links it. `t3_thread_launch` / `create_threads` take `issues` and link them
  at creation, with the same ownership refusal (the dashboard's "already
  owned" check becomes this, not a title match). `issueOwner` lookup for the
  dashboard via `GET /api/t4/state`.
- Settling or archiving a thread releases its issues (it no longer owns them);
  the links stay on the thread as history.
- Migration: on import, each V1 thread's title/branch issue id (t4's current
  rule) becomes its first linked issue, so ownership carries over.
- Linear API calls (status, fetching titles) stay in the dashboard, which
  holds the client's `LINEAR_API_KEY`; T3 stores links only.
- Instructions: link every Linear issue you take ownership of (`linear-own`),
  unlink one you hand back; `title` keeps the issue id first.

## 2. Instructions

`T3_CODE_ORCHESTRATION_INSTRUCTIONS` (Claude system-prompt append) and
`buildCodexDeveloperInstructions` are rewritten to describe the toolset above
as one model of work: hand off with an explicit ledger effect, the release
manager's role, answer what you owe before settling, settle as the last act,
spawn into a worktree vs delegate a subtask vs message a thread, wakes, PR
linking. They stay short and only cover what the tools do; t4's per-client
doctrine still arrives through `CLAUDE.local.md` / `AGENTS.override.md`.

Apply choices and feedback to the work they address. Carry forward only explicit
ongoing instructions, within their stated scope and until they expire or the user
changes them. Questions, thanks, hypothetical amounts, one-off decisions and trials
do not establish permanent rules.

The dashboard sends imported launches as user messages. Thread context, provider
compaction and release handoffs use only the notes after the final
`Notes from the user for this task:` heading. The dashboard always appends it,
using `(none)` for empty notes, because titles and source text can contain the same
heading. Older launches use their source-specific note boundaries.

Claude `--settings` fix: the Agent SDK passes a single `--settings`, and T3's
own settings object (`showThinkingSummaries`) overwrites the provider's
`--settings <file>` launch arg (`sdk.mjs`: `Rn.settings = this.options.settings`),
dropping `/defaults/claude-settings.json` (`attribution: false`,
`sandbox: false`). The adapter merges a `--settings` file/JSON from
`launchArgs` under T3's keys.

Claude adapter switches (environment, set in t4's compose):

- `T4_CLAUDE_QUESTIONS_AS_MESSAGES=1` — AskUserQuestion posts a
  message-mode question (as Codex asks) and tells Claude to end its turn
  with the brief as its final, verbatim message (`t4/questionsAsMessages.ts`).
  A card's brief is in the turn that holds its own question call, by the call id.
  That need not be the turn the card is filed under: a live background wake that
  asks while another turn is queued gets its card filed under that other turn, and
  its call and brief land in the wake's own turn, later (AI-850).
  After a restart, a finished turn's brief gives way only to the answer to a note that
  asked for the brief (`OPEN_CARD_BRIEF_NOTE`); any other answer is a work update (AI-858).
  A turn that was cut still gives its brief when it had replied and then stayed silent: T3 had
  missed its end. Any other cut leaves the card without one, and the next message can be from
  anyone, so T3 asks for the brief once the session rests (`t4/T4MissingBriefs.ts`, AI-878).
  A usa-rs `Plan` card is held until the turn with the call ends
  (`t4/planBriefGate.ts`), in memory only. Its note says so, and that a turn cut
  off first has to ask again: five cards were lost that way in 12 days while their
  sessions thought them open, one for 14 hours (AI-829). Sessions missed that too, so a
  saved mark outlives the cut, and T3 tells a session at rest to ask the card again
  (AI-888), also when the turn reads as completed but its card was never checked. The card itself is not saved: all six cut in a week had no finished brief.
- `T4_CLAUDE_DECLINE_SAFETY_CHECKS=1` — a full-access thread never shows an
  approval card. Under `bypassPermissions` Claude Code still forwards its own
  safety checks (e.g. the dangerous-rm guard on a relative glob after a
  `cd`); T3 marks them `provider_check`. They are declined at once with a
  note to redo the command in a form the check can verify - literal
  absolute paths, no `cd` before the rm (`t4/declineSafetyChecks.ts`).
  Asks from a matched ask rule still reach the user.

Antigravity sessions with T3 MCP use `request_user_input_async` for durable
question cards. The assistant ends its turn with the full brief, and T3
delivers the user's answer into the thread as a new message. ACP permission
requests and native interactive prompts keep their live session handles.
`ProviderRegistry` auto-runs `refreshModels` once per OAuth credential stamp
when Antigravity is installed with an empty catalog so fresh and remote clients
discover Gemini 4 Neon without spawning on every health check.

Copy blocks (AI-117): a fenced block with `copy` as its language - a value
the user pastes somewhere, which t4's doctrine asks agents to write that way -
renders as its text with a Copy button beside it, no header
(`apps/web/src/components/chat/MarkdownCopyBlock.tsx`, routed from
`ChatMarkdown`'s `pre`). The button copies the block without its closing
newline; selecting the message copies it back as a `copy` fence.

## 3. Settings

- `releaseManager.model` — selection release managers run on that have no model
  of their own (t4: Codex gpt-6.1-sol, high).
- `roleFallbacks` — what standing roles fall back to until the user saves a list
  in the dashboard (AI-930, below). That list is in `t4_meta`.
- `worktreeNaming` — `branch` (upstream behaviour) or `issueId` (t4: flat
  `<worktreesDirectory>/<issue-id or slug>`). A thread whose worktree is
  gone (t4's reaper removes clean ones after 48 h settled) gets it back at
  its next turn, flat paths included: its branch is checked out again, or,
  if the branch is gone, a fresh one of that name starts from `origin/HEAD`;
  then upstream's turn start runs the project's setup script (v0.1.12; t4's
  own copy went in the v0.1.13 merge).
- `launchPresets` — named model selections for `t3_thread_launch` and the
  operator API.
- `stallRecovery` — enabled, silence minutes (15), repeat window (6 h).
- `T4_CODEX_ASK_GUARD` (env) — a script Codex's `request_user_input` runs
  through first, with the PreToolUse payload Claude Code sends its hooks; a
  refusal is answered to Codex as the reason instead of posting the card
  (AI-172; t4 sets it to `/defaults/lib/t4-rules-hook`).
- Existing settings keep their meaning (`sidebarAutoSettle*` off for t4,
  `continueThreadsAfterServerUpdate` on).

## 4. Server jobs

| Job                      | From                          | Notes                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| ------------------------ | ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Wake delivery            | `tick_wakes`                  | T3's `Scheduler`.                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Settle cancel rule       | `tick_settles`                | On message dispatch.                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| Models of standing roles | (new, AI-930)                 | Every minute, and right after a role is saved: each role's thread goes on the first of its models that has room (below).                                                                                                                                                                                                                                                                                                                                                 |
| Stall recovery           | `tick_stalled_turns`          | 15 min silence (no output, no tool call executing, not waiting on the user) → interrupt + restart note; a second stall within 6 h → stop + push. A T3 tool still running then has hung (AI-865): PR tools and the worktree handoff answer within 2 min, and one that may run longer is in `UNLIMITED_T3_TOOLS`. A Stop T3 accepted at any point wins over the restart (AI-902). Whoever waits for the cut turn, or stops it, follows it into the restarted one (AI-908). |
| Orphaned questions       | `tick_orphan_questions`       | Ported only where V2's own restart handling of pending requests doesn't already cover it (verified first).                                                                                                                                                                                                                                                                                                                                                               |
| Interrupted background   | `tick_interrupted_background` | Same: V2 already reports background work killed by a restart; ours fills gaps only.                                                                                                                                                                                                                                                                                                                                                                                      |
| Unstarted runs           | (new, AI-88)                  | A run a restart catches before Claude took its prompt (no provider turn) gets `provider-runtime.continue`; it sends that run's own message again, not "continue". Upstream cancelled it and the message (a wake, a handoff) was lost.                                                                                                                                                                                                                                    |
| Unread steers after Stop | (new, AI-96)                  | The Claude adapter stamps each steer with a uuid and follows Claude's `command_lifecycle` frames; a steer Claude never started when the turn is stopped or fails is `steer.updated` cancelled, and `T4UnreadSteerReactor` sends it again as the next turn (`queue_after_active`). Claude holds a steer until its running command returns, and Stop closes the CLI with the queue.                                                                                        |
| Limited-thread resume    | `cmd_resume`                  | Operator action: probe one thread, then a few at a time at T3's shared pace, in the order below, skipping threads already moving.                                                                                                                                                                                                                                                                                                                                        |

## 5. State

Fork-owned tables in their own database, `<userdata>/t4.sqlite` (T4Sql),
with their own migration ledger (`t4_sql_migrations`). T3's `statev2.sqlite`
is untouched: no upstream migration-id collisions
(`docs/internals/legacy-orchestration-migration.md`), no effect on T3's
planner statistics, and rolling back means ignoring one file. Its statements
run in a worker, so a slow disk never stops T3 (AI-827), and other callers run
between any two of them: a value read, changed and written back needs one
transaction, or a lock that is not held while a message is delivered. No
database of t4's is opened on the main thread, not even to read: a read can wait
for the disk as long as a write. `t4-usage.sqlite` has a thread of its own
(T4UsageStoreThread), and so have the files that come from Session Boxes
(below), each packing of a session's files for its own machine
(`LocalSnapshotExportThread`) and the databases Antigravity keeps for its
sessions (`antigravityDatabases.ts`). That last thread runs queries and knows
nothing of Antigravity: with the readers in it, it would load the contracts too,
122 MB for as long as T3 runs. Counting usage reads those databases from start to
end, so that has a thread with the reader in it, which ends when there was
nothing to read (`antigravityUsageThread.ts`).
Nor does t4 start a process from T3's own, on any
thread: the kernel copies T3's memory map for it and holds up the main thread
meanwhile, so code outside Effect starts them with `launchProcess.ts`. Only the
main thread has T3's launcher, so the packing asks it to run git and tar, and to
keep the line for each shared clone: two threads can hold one of Node's own locks
at once (AI-962). Session Boxes are read from memory, so only T4SessionBoxStore may write
`t4_session_boxes`, and the last use saved there can be a minute old, except after
a snapshot: a box's disk is deleted only when its snapshot is newer than its last
use. Tables:

- `t4_handoffs` (id, kind, from, from_title, to, project, summary, created_at,
  updated_at, settled_at)
- `t4_notices` (message_id, created_at), last 500
- `t4_release_managers` (project_id, thread_id)
- wakes are T3's own scheduled tasks (`once` / `cron` added); `t4_wakes`
  is unused
- `t4_settle_requests` (thread_id, requested_at)
- `t4_stalls`
- `t4_release_queue`; `t4_release_waiters` (threads that asked for a PR's staging and shipped notices)
- `t4_tool_calls`: write tool calls as they start and end, a day; after a restart the continuation lists the ones that never finished and the ones that did

One-time import on first start from `~/.config/t3-agents/state/*.json`
(handoffs, notices, release-managers, wakes, settle-requests); the files stay
as a backup.

## 6. HTTP API (dashboard and operators)

V2's HTTP API is read-only; commands go over WebSocket RPC. Added, admin
bearer token:

- `GET /api/t4/state` — ledger, release managers, issue links, wakes
  (scheduled tasks posted into threads), settle requests, per-thread facts
  - `?scope=active` is for the dashboard's overview, which asks at every build (AI-939). It gets only
    what the overview reads, because T3 builds and writes the answer on its main thread: each
    session's next wake, every release that has not shipped plus each owner's newest shipped one,
    two fields of an issue link, and the start of a handoff's text. The limits are in
    `t4/activeState.ts`. When the overview has to read more, change that file first.
  - Lists keep the order of the full answer, because the overview takes the first entry on a tie.
  - An open release stays also when this T3 does not list its owner: a session shows its PM's release,
    and the PM can be archived or on another T3.
- `GET /api/t4/tool-descriptions` — original names and descriptions from the
  agent tool registry. The editor needs these originals to show what removing
  an override restores. Agent lists and searches read `tool-descriptions.json`
  in `/defaults/private` and `/client` at request time because a reopened
  provider can reuse its credential. Nonblank client text wins over shared
  text. Outside MCP clients receive the originals.
- `GET /api/t4/releases` — shipped releases on demand. Use the last group's UTC
  `at` as the exclusive `before` cursor. The page includes all groups tied at
  that time, even across projects. `confirmed: true` means the time is when
  t4 learned of the shipment. Otherwise it is the successful production run's
  completion time. The queue keeps its own confirmation time so a late report
  still appears in the dashboard's three-day overview.
- `GET /api/t4/pending` — every pending question and approval, with text and
  options (the dashboard's approvals and phone pushes)
- `GET /api/t4/archived` — archived thread shells (V2's HTTP shell lists
  active threads only)
- `POST /api/t4/threads/:id/delete` — `t4 run`'s throwaway threads
- `POST /api/t4/launch` — launch with a preset and linked issues (the dashboard's Linear spawn)
- `POST /api/t4/threads/:id/restore` — unarchive / unsettle / unsnooze
- `POST /api/t4/resume-limited` — the limited-thread resume. Every reply, `dryRun`
  included, carries `order`: the ids of all open threads whose last turn failed,
  in the order they resume, also those whose logins are still used up. The
  dashboard sorts its own paced queue by it.
- `POST /api/t4/resume-pace` — the same pace for the dashboard's own paced starts
  (below). `{items, probe}` books a start for as many of the threads as have a
  login with a slot, in the given order, and returns them with the time to ask
  again. `{provider, weekly}` tells how much of each login's week is used.
- `POST /api/t4/threads/:id/message` — operator message
- `GET /api/t4/threads/:id/context` — what the user typed in the thread, their
  card answers, what is open, and up to three open threads outside its launch
  family whose titles look like the same work (AI-172; read by t4's
  `t4-rules-hook` after a compaction and before a card goes up). A repo script on
  a session machine, where there is no `t3` command, reads these too (AI-906):
  - `launch`: `{at, by, text}`, the session's first message whoever sent it (`by`
    is `user`, `agent` or `system`; `agent` also when a script started the
    session), cut at 16,000 characters, or null. It can be an agent's brief, so it
    stays out of what an agent gets after a compaction.
  - `sameIssue`: `[{threadId, title, issues}]`, the project's other sessions linked
    to one of this session's issues, settled and archived ones too, newest link
    first, at most 20. `issues` holds the issues they share, not all of the other
    session's. `?issue=USA-6441` adds an issue to look up, for a session with no
    linked issue.
  - `picked` on each answer: `[{label, description}]`, the options the user chose
    as the card described them. An answer in the user's own words has an empty list.

After a usage limit only a few threads resume at a time, so one order decides who
waits hours (`t4/limitResumeOrder.ts`; T3's own sweep, this route and the
dashboard all use it): release managers, then threads with a word from the user
no more than 24 hours before their stop, newest word first, then the oldest
stop. A helper takes the place of the thread it works for. The user's last word
is `latestUserAuthoredMessageAt`.

`createdBy: "user"` does not mean that the user wrote it (AI-891). t4's own notes
and the messages of agents and scripts arrive with it, and signing them `system`
would reopen no task for a helper's parent and leave queued messages on hold. So
whatever asks what the user said asks `isWrittenByUser` (`t4/t4Notes.ts`), and
whatever asks how a message is delivered goes by `createdBy`. Two things tell a
script's message:

- **Its source.** T3 signs every WebSocket message as the user and keeps only the
  `creationSource` that the sender gave. `server` is a script's, unless the
  message carries an answer of the user or belongs to no run, as imported history.
- **Its id.** The operator API has one token for the dashboard and for t4's
  scripts. A script sends `x-t4-sender: script` with
  `POST /api/t4/threads/:id/message` and `POST /api/t4/launch`, and T3 starts the
  message's id with `t4:script:` or `t4:launch:script:`.

How many go on at a time is counted per login (`t4/limitResumePace.ts`, AI-877):
one count for all of them let three sessions start every five minutes however
many logins were free. Counting alone is not enough, because every new process
opens on the first free login. So a start is booked on a login, and the process
or session opens on that one:

- **The booking is read where the login is chosen**: as Claude's process opens,
  and as the Orchestrator names a Codex session. What then really runs tells the
  pace its login, so a start counts where it landed, and later turns are not
  bound to the booking.
- **Work that still runs is not moved.** A thread with an open Claude process
  waits for a slot on that process's login, and a Codex thread with background
  work stays on its own. Moving either would end the work.
- **A Codex thread starts on its last login while that has a slot.** On another
  one its history is only a summary.
- **Each login is probed by itself** in `resume-limited`. A login of a pool that
  refuses is marked by its adapter, so the others go on. A provider with one
  login has no such mark: its refused probe closes it for one gap.
- **Two callers can want one thread.** T3 leaves a thread that the dashboard
  booked alone for two minutes, and the other way round.
- **A weekly reading only slows a login down, and ends by itself**, so a
  dashboard that is off does not slow resumes.
- The count is per server: clients that share a login each start that many on it.

The pace lets sessions in, not turns (`t4/limitLine.ts`, AI-885). Counting only
resumes did not help: at three resets, timers, messages and notices started 170
idle sessions at once, next to 25 resumes that had waited for a place. So while
a stopped session waits for a login, an idle one that could take it waits in the
same line before a message nobody typed starts it:

- **Idle means its last turn ended over an hour ago.** Work that goes on by
  itself comes back within minutes and must not stop in the middle.
- **Its message waits in the session's own queue**, marked with when it came. So
  the place survives a restart, and what a person writes meanwhile starts at once
  with the waiting messages behind it. The sweep alone starts it.
- **A free place goes to the first in the line, whoever asks.** The sweep knows
  the line. `resume-limited` and `resume-pace` get no place while somebody ahead
  could start on that login now, and ask again a tick later. What a person
  clicks goes before the last group.
- **Nobody holds up the others.** One that can't start (its model used up, a
  failed start waiting for its retry, booked by the dashboard) is stepped past.
- **A helper never waits**: it belongs to a session that has its place.
- **A session the limit stopped itself** reads its messages right after T3
  resumes it. If nothing will resume it, they start it: a queue behind a limited
  run never drains by itself.
- **Automatic settlement leaves these sessions open**, or their messages would be
  dropped unread.

The t4 dashboard and reaper move to these plus V2's read routes, adapted to
the V2 thread shape. Dashboard features are unchanged.

## 7. What leaves t4

`t3agents.py` and its CLIs (`sessions`, `spawn`, `msg`, `handoff`, `owed`,
`wake`, `settle`, `title`, `decisions`, `resume`) and the tick are retired once
the fork provides them. t4 keeps: dashboard, `t4-setup-worktree` (client
instructions and skills into worktrees), reaper, test slots, `stack`,
`ports`, `ci`, `linear`, `pkill`/`gh` guards, container and sidecar layout.
t4's doctrine and skills are updated to name the MCP tools.

## 8. Build and deploy

- The t4 image builds this fork (pnpm 11, Node 24) and runs the server bundle
  (`node apps/server/scripts/cli.ts build`, `node dist/bin.mjs`), pinned to a fork commit.
  `build:bundle` alone leaves out the workers for Session Boxes.
- Upstream releases merge into `t4`; fork code lives in new files where
  possible, with small marked hooks in upstream files.

## 9. Migration (from t4 on T3 0.0.45)

1. Dry run on a copy of `userdata` in an isolated container (no real
   worktrees, continue-after-restart and auto-resume off, T3 Connect
   stripped); measure the V1→V2 import of the 4.8 GB database.
2. Cutover: zero running turns, no pending questions; back up `userdata`,
   `~/.config/t3-agents`, `settings.json`, tag the current image; rename the
   stale Oct 7 `statev2.sqlite`; recreate; verify.
3. Rollback: retag the old image, restore `settings.json` and the t3-agents
   state; V1's `state.sqlite` is untouched by V2.

Known V2 migration cost: imported threads keep their transcript but not their
live provider session; each one's next turn starts a fresh session with a
~32k-character excerpt.

## Waits on people and release watches (AI-177)

The user got a card every time a `wait_for_reply` passed its deadline with no answer (usa-rs: 37
in two weeks, nearly every answer "wait"), and owners got `staging:`, `release failed` and
"still queued" notices besides `shipped:`. Both now work like the release manager's ledger: an
entry that only a real event can close, and a guard that nudges whoever owes it.

- **A wait never ends by itself** (`T4ReplyWatch.ts`). Its deadline only makes it overdue; the
  thread is not woken. It ends on the reply, a cancel, a closed thread, or the user's decision.
  A failing check tells the thread once and keeps retrying every 30 minutes.
- **Deliver, then clear** (AI-837). A message that was found, queued or owed is stored until T3
  has accepted it, and only then is its entry removed. A delivery can fail or take minutes (it
  wakes the thread's Session Box first), and the server can stop in between: an answer whose wait
  was removed first was lost. A stable `idempotencyKey` (`T4Delivery.deliverOnce`) makes sending
  it again post it once. A list or thread that can't be read is an error, never "empty" or
  "closed": the next save would wipe it.
- **The comms role** (standing role kind `comms`, one per client) posts one daily card from
  `waits` (`digest: true` opens a debt) and delivers the user's answer with `resolve_wait`: bump
  (the thread asks again, the wait stays, due a day later), go_ahead, info, drop. Each decision
  reaches its thread before the wait changes; a failed delivery leaves the wait and the digest
  open. `T4Comms.ts`' guard nudges an idle comms thread whose answered card is still open
  (hourly) or that missed a weekday card while waits are overdue (every 6 h). t4's rules hook
  refuses any other thread's "X hasn't answered" card.
- **Release watch** (`T4ReleaseWatch.ts`, every 2 min): for each queued or waited-on PR, its
  merge commit (a PR into a release or feature branch: the first promotion PR merged after it),
  then the newest successful production deploys on the default branch - a workflow whose name
  (or a dispatched run's title) says production and deploy/release, not rollback, staging or
  candidate; the commit it shipped is the full SHA in a dispatched run's title, else its head.
  When one contains the PR (GitHub compare), t4 records the shipment and pending notices
  together. For USA-RS a frontend deploy cannot confirm backend files. Commit watches also
  match a dispatched production run by the revision in its title, even with a different head.
  A late subscriber learns the result immediately. Retried deliveries reuse the same command
  and only an accepted delivery retires the notice. Other open PRs keep the handoff open.
  A failed train stays with the release manager, who asks the owner for fixes when needed.
  A plain hold waits quietly for a person. A hold with a blocker and next action belongs to
  the current release manager independently of the thread's handoff. A shipment, drop or
  named event wakes that manager for a fresh decision and never grants approval. Unresolved
  work gets an individual check after two hours and a combined daily follow-up after a day.
  A PR can also go live inside another one (AI-966): GitHub names the PR that brought its merge
  commit, or a closed PR's last commit, into the default branch. A repository released by hand
  has no production deploy to compare with, so there t4 records such a PR as shipped when the
  release manager has recorded that other one. An ordinary PR stays the release manager's call,
  because being contained in a shipped commit proves nothing there: t4 #1095 (docs) was live at
  once while #1093 and #1094, in the same commit, waited for a rollout. A closed PR is dropped
  only when GitHub says that no other one holds its commits; an unreadable answer is asked again.
  `T4_RELEASE_WATCH=off` stops the GitHub deploy checks.

## Checkpoints of a Session Box (AI-823)

A box's worktree exists only on the box. `VcsProcess` already ran git there, while the file steps
between those commands (private object folder, scratch index, recreating the folder) ran on the
server, so every capture failed with "not a git repository".

- **Whole operations move, not single file steps.** `sessionBoxCheckpoints.ts` sends capture,
  restore, copy-if-unchanged and the clean check to `session-box-checkpoint-worker.ts`, which is
  the same `GitVcsDriver` code running on the box. Splitting them further would put a network
  round trip and a half-finished state between every two steps. Operations that only run git stay
  on the server and go through `VcsProcess`. A new checkpoint operation that touches files belongs
  in the worker too.
- **The worker is one file for the Node 22 of the boxes**, sent over the existing `/fs/write`
  under a name made from its content, when the box says it is missing. That reaches boxes that are
  already running, without a new image or agent.
- **Errors keep their class** across the two machines, because `CheckpointService` treats a
  timeout and an unsupported folder differently.
- **An interrupted operation has ended on the box before the caller goes on.** Going back restores
  the earlier snapshot after a failure, which must not run beside a restore that is still writing.
  A time limit inside Effect releases the folder lock before that, so the router holds its own.
- **A turn end never starts a box.** `RunningSessionBoxOnly` makes its commands fail on a box that
  is not running. The empty success `VcsProcess` gives a status poll for such a box must never
  reach checkpoint code, where it reads as an empty repository.
- **Moving a session to a box** brings the checkpoints of the threads in that worktree in
  `git/checkpoints.bundle`. Other sessions' checkpoints in the shared clone stay. It is a separate
  file so that an agent that does not know it ignores it, and it never fails the move.

## Antigravity's own helpers on a Session Box (AI-953)

T3 tells from Antigravity's files whether a helper that it started itself (`invoke_subagent`) still works.
AI-770 had a second, shorter version of those rules for boxes. It read a file Antigravity never writes, so
a turn there ended while its helpers still worked.

- **The same readers run on the box**, in a worker of their own (`session-box-antigravity-worker.ts`,
  sent and started like the checkpoint worker). The files cannot be copied instead: one is a live SQLite
  database, a missing one makes a finished helper look busy, and a session with 58 helpers has 20 MB.
- **Nothing is started for a session without helper records.** One small file request says so.
- **"Still works" is reused** for 5 seconds, because T3 polls each helper on its own. "Nothing works"
  ends a turn and is always asked again.
- **A slow answer is reused for twice the time it took.** Helpers ask one after the other, under the lock
  that Stop needs for its 15 seconds. With a fixed time, an answer of 6 seconds was old before the next
  helper's turn, so 8 helpers kept Stop waiting for over a minute. A question is given up after 7 seconds.
- **"Still works" outlives failed runs for 30 seconds.** A box is slowest to answer while its helpers
  work hard.
- **A swarm worker that waits for a message shows as idle on a box.** T3 would otherwise ask about it
  every 3 seconds for as long as it waits.

## A helper that a usage limit stops (AI-856)

T3 resumes most limit stops within minutes, on another account. The parent was told `failed` one second
after the stop and started the same work again, so both were paid for.

- **The parent waits at most 5 minutes.** When T3 resumes the helper within that time, the task stays
  open and the resumed run continues it: the parent gets one result. The wait has to end, because a
  helper's task is the only word its parent gets.
- **One rule says whether T3 resumes a thread** (`automaticLimitResume`), for the parent's wait, for
  auto-settle and for the settlement sweep. A second answer to that question would leave a parent
  waiting for a resume that another part of T3 does not plan.
- **The timer is in memory; the wait is not.** It counts from the saved end of the run, so a restart
  only sets the timer again. A resume that is called off (stopped, settled, automatic resume switched
  off) writes no run update, so the orchestrator listens for those events while a helper is held.
- **A longer stop is told at once, with T3's own resume time.** The provider's line ("resets Jan 2,
  12pm") is the reset of one account, and a parent that read it planned around the wrong time.
- **A dashboard resume is known by its message id** (`isDashboardResume`), because it has to bring the
  helper's answer to the parent, and a continuation field would also mark the run as T3's own retry.
- **The parent hears of the stop once nothing of the helper runs any more** (`openWork`). What has ended
  and only waits with its notice or result can't start the helper before the reset. While that counted
  as work, a parent heard of the stop when the notice was handled (USA-RS, Jan 2: 9 and 11 minutes
  late, and only because T3 restarted; otherwise about 2 hours). Claude's ended command stays in the
  thread's background list until its notice is read, so the adapter marks it `ended`.
- **Work that still runs holds the word of the stop back.** A command can outlast the reset. The resumed
  run then ends on "waiting for the tests", and a parent already told of the stop gets that as the
  answer: what the resumed task has to wait for can have been started by any earlier run. A sub-helper's
  result starts the helper at once, also before the reset, and that answer found no open task. Since
  Dec 28, the commands of 7 stopped helpers ended within 7 minutes of the stop.
- **A stop speaks only for the task it stopped** (`followupWork`). Another follow-up of the same helper,
  whose own command or notice is still to come, stays open. So does the follow-up when the limit stops
  a Monitor update's run: the parent hears nothing of that stop, and the resumed run continues the
  follow-up, as a wake does.
- **A thread that waits for the helper asks the same question.** One that waits for a launched thread
  still waits for its notices, since a launched thread is nobody's helper. `task_cancel` and the closing
  of a finished helper's process don't use the rule: Claude's process holds the notice.
- **A notice that waits behind the stop continues the resumed run's task.** On a task of its own, the
  parent got a second, empty result, or the answer under the name of the notice. A Monitor update is
  left out, as always: its "nothing new" took the place of the answer.
- **A start that the limit refuses is a stop too** (`runHasOutcome`). A command of a helper can end
  while every account is used up, and the run with its notice then never starts (AI-932). T3 passed over
  that run, because it has no start time, and the parent got the run before it as the answer: "I'm
  waiting for the tests". Only a message taken back before it started has no outcome.
- **A refused run takes nothing over** (`writeIfProviderThreadOwner`). Only the newest run saves the
  helper's background list, and the refused one never does. The run before it goes on, so that the end
  of another command still reaches the parent.

## A helper that cannot start because of a usage limit (AI-932)

Delegated starts pass a queue (`DelegateLaunches`), which holds them while the provider is used up. A
parent ends its turn for its helper and heard nothing of that wait, so it did not pick another model.

- **The 5 minutes of AI-856 hold here too** (`LIMIT_RESUME_HOLD_MS`). A shorter wait stays in the queue.
  For a longer one `delegate_task` refuses and names the time, before anything is created. A start that
  is already in the queue ends as a usage-limit stop, so the rules above tell its parent and resume it.
  It never ran, so its thread's history, with the task, goes to the new conversation.
- **The account pool decides, not the account that ran out** (`opensAt`). The queue saw only that one,
  while another account can be free earlier. Without any signed-in account the start goes on, so the
  provider says what is wrong.
- **Starts that waited go one after the other** once there is room, also those held for one model: a
  whole batch at once would hit the limit again.
- **`quotaBlocks` leaves out the long waits.** It keeps the worker from claiming a start, and a start
  that is never claimed cannot leave the queue.
- **A refusal for Codex reads its usage again.** Nothing else does between two starts of T3, so an
  account that was reset early stayed used up. A reading with room ends the mark it began with
  (`endCodexAccountMark`), not one made meanwhile. For Claude the dashboard does that.

## Conversations on a rebuilt Session Box (AI-914)

A box that loses its disk comes back from a saved copy. That copy held only the main session's
conversation, so a helper there failed at its next message with "No conversation found".

- **T3 names the open helpers' conversations at each save**: the open threads in the box's folder
  (`readHelperConversations`), because what the box manager remembers is gone after a restart. Not the
  box's attached threads: `delegate_task` attaches none, so its helpers were missing from every copy
  until a test on a real box showed it. T3 settles a helper when its answer is delivered, and settled
  and archived helpers are left out. The box keeps what fits, last used first, before the checkpoints.
- **Before Claude resumes on a box, T3 asks the box for the conversation.** When it is missing, the
  thread goes on in a new one with its history, in the same run, as on this machine. A box that cannot
  answer leaves it to the CLI: a wrong "missing" would throw a conversation away.

## The worktree of a rebuilt Session Box (AI-940)

A saved copy holds commits, changes and untracked files, but nothing git ignores. So the worktree came
back without its Python environment and without the record of its development database.

- **After a rebuild T3 runs the project's own setup script, as in a new worktree.** A project without
  one, and a thread that may not run project scripts, get the plain `t4-setup-worktree`. So does a
  lookup that fails, because setup never keeps a box from starting. A box that only slept runs neither.
  The start waits up to 60 seconds for it, so a longer setup belongs in the background.
- **A saved copy takes an ignored file only by its full name** (`KEPT_IGNORED_FILES`, here and in the
  box's agent). A pattern or a size rule would take key files along, and copies stay for 30 days.

## How T3 stops (AI-834)

A stop waits for every open request, so a wait inside `Effect.uninterruptible` holds the whole server:
keep only the write that must finish in there, never the wait for a box, a lock or a turn before it.
Each stop adds one line with the time per step to `<userdata>/logs/stop-times.log`.

## A session that a restart cut during its setup (AI-959)

A restart cancelled every run whose workspace was still being set up. Nobody was told, a helper's parent
got a cancelled task, and a schedule lost its run. Now the run stays `preparing` and the next start sets
it up again. Upstream does this for the steps of its workflows only.

- **Recovery decides, not the setup.** When the server stops, the setup is interrupted like any other work.
  It used to record that as a failure, which would undo what recovery had just kept, so
  `ThreadLaunchService` leaves a setup that the stop itself cut alone.
- **A setup is reserved by its run.** The start, and the caller who repeats a launch or a delegation under
  its own key, can ask for the same run at once. By command id, each of them would set it up. Every attempt
  still writes under ids of its own, because an earlier attempt's ids only replay what it did.
- **The setup starts only once the server accepts commands.** Before that, an update can still go back to
  the old version, which would then run beside a setup that the new one started.
- **It is set up again three times at most**, as for a prompt that is sent again: a setup that brings the
  server down would do so forever. At the fourth cut the run is `interrupted`, not `cancelled`. Only that
  offers Retry, and the next message after a cancelled one would start in the project's main checkout.
- **An empty box is ended before the next setup.** The cut setup had its box, which would run on and keep
  the folder name, so the session would get a second machine and a `-2` folder. If it cannot be ended, the
  setup fails: Retry and the sweep for failed setups (AI-766) end boxes by the same rule.
- **A recorded worktree is used again only when it is there.** A clean stop removes it, and the write that
  clears its path can be lost with the server.
- **A new session's first message is sent again even after a crash.** Upstream holds it unless the stop was
  planned and under five minutes ago. This server runs unattended, an agent's prompt is already sent again
  after a crash, and nothing tells the user that the new session waits for a click. Later messages of a user
  stay held, because they may no longer fit after what the crash cut.

## Idle stop of a Session Box (AI-839)

T3 stops a box 10 minutes after its thread goes quiet, and sees only the processes it started. So it
first asks the machine, with the same rule as `working()` in t4's `devbox`: a job container or a
5-minute load of 0.6 or more keeps the box, and so does a healthy box that cannot answer. The question
never counts as activity, so the box stops at the first sweep after its job. A forced stop does not ask.

## A Session Box whose agent hangs (AI-960)

An agent that hangs still takes connections and never answers, on a machine AWS calls healthy. T3 asked
it again forever, and the session stood still. After 5 minutes and 5 failed tries T3 restarts the machine
on the same disk, at most once an hour, and then sets it up like any box that rebooted.

- **Silence counts only while the link is known to work.** After a relay outage, or after T3 itself stood
  still, every box is silent at once, and a restart ends the commands of all of them. So another box
  must have answered within the minute, or this is the only silent box and its own port still takes
  connections. Two hanging boxes therefore wait until a third one answers.
- **The last look before a restart waits much longer than the others.** The agent on a busy machine can
  be slow for minutes, and a restart would end the work that makes it slow.
- **A box is looked at until it is set up, not until it answers.** After a restart the agent answers
  `/health` and refuses everything else, a save before an idle stop too, and an idle session asks for
  nothing that would set it up.
- **The restart gives the sessions their tries back**, because those failed on the silent agent, and
  tells them what stopped. A turn cut off by it is resumed whatever its error says: the provider only
  sees its process end.

## Waiting for a place (AI-844)

`maxRunning` limits how many boxes run. Waiting for a place once was a loop in each waiting session,
and every loop swept all boxes, held a git place and took the place of whoever looked last.

- **The line belongs to the manager, not to those who wait.** One keeper loop hands places out in
  order. `handOutRunningSlots` and `tryClaimRunningSlot` are the only two ways to a place, and the
  second never goes ahead of the line.
- **What holds a place is counted from machines**, not from rows: a box with a machine, or one this T3
  is starting. Rows that cannot be read mean that nobody gets a place.
- **Whoever waits holds nothing that others need.** `wakeSessionBox` runs before git takes its place,
  and `OutsideEffectLane` gives the worker's lane place back. A new limited resource around a call
  that can wake a box needs the same.
- **Only a caller with `waitUntilFree` waits without an end**: turns, saves and setup, which would
  otherwise be lost. Each other caller of a shared wake has its own 60 seconds.
- **An early stop is a normal stop with a shorter idle time.** It never closes a terminal. An agent that
  could not go on later (`canResumeLater`) keeps its box.
- **A sweep asks AWS once.** A box missing from that answer, or changed since, waits for the next sweep,
  because "not in the answer" must never read as "gone".
- **A box that stopped less than 2 minutes ago is never a ghost.** AWS can still say "running" for some
  seconds after a stop, by t4 or by the box itself, and a ghost with a safe snapshot loses its disk.

## Messages to a Session Box (AI-863)

Sending a message once waited until the recipient's box was ready. One release notice to a stopped box
then held the release manager for 16 minutes, and no other owner heard that their work was live.

- **A send stores the message and returns. Only the turn waits for the box.** Turn start wakes it and
  has the recovery when it fails. A worktree on this machine is still restored before the message is
  stored, so that the sender hears at once when that is impossible.
- **Ask "is it on a box" before `ThreadWorktreeRestore.restore`, never inside it.** `restore` takes the
  folder's lock, and a turn that waits for its box holds that lock: the second message would wait again.
- **A turn that could not get its box shows the box's own error.** The folder of a box is never on this
  machine, so "the folder is gone" is always true for it and says nothing. The automatic recovery also
  knows a failed box by that text.
- **One owner does not hold up the others.** `deliverReleases` waits 20 seconds for each owner, then the
  send goes on in the background. It is the same send: the next pass leaves it alone until it ends.

## The answer to a card is read next (AI-866)

A card answer that could not be steered stood behind every older message. A release manager with 12 of
them told the user three times that it waited for an answer it already had.

- **`answerReceipts.ts` is the one place that knows which messages bring an answer**, by their ids: a
  question's, one for a card closed meanwhile, a secret's, a link's, and each of them sent again after
  Stop. A new kind of card needs its id there, or its answer is read last.
- **It takes both the place and the order of delivery.** `queuePosition` says nothing between messages
  and notifications, and the answer to a secret or link card is a notification.
- **Answers keep their order, and a `/goal` that is first stays first.** It can have stopped a turn so
  that nothing else runs under the old goal.
- **A typed message keeps its place.** The session does not wait for it, and the composer shows the line
  with "Send now" beside it. In a release manager's thread it goes first (AI-901).

## A stopped release manager can change its model (AI-871)

USA-RS's release manager stopped on a used-up model, and the user answered its card with "Switch to sol".
The card knew only Wait and Retry, so the answer went to the used-up model as a message and failed. Two
of the 29 waiting messages named that model themselves, and moving the thread alone left them behind.

- **The thread and all its waiting messages move in one command** (`moveQueued`). In two steps, a failure
  in between leaves messages that pull the thread back to the used-up model. They then follow the
  thread's model, so the next switch needs nothing special. Wakes of the old session move too.
- **The answer starts before everything that waits**, and it carries every note the user saved meanwhile.
  A note read one turn later comes after the release it was meant to hold.
- **The same holds when the limit resets.** T3 resumes the thread seconds later, long before a sweep, so
  the saved note goes out as that resume. A message from another thread can come first and brings the
  note along. The note can then arrive more than once: nobody knows yet whether that turn will run.
- **After an error only an answer starts it again.** T3 does not resume that stop, and a sweep that sent
  a saved note would restart the old model while the question still asks which one to use.
- **It is saved before it is sent.** After a crash in between, the sweep sends it again under its key.
- **A switch nobody asked for is worse than asking again.** A picked option stands, whatever the note
  below it says. Of typed text only a sentence that is nothing but the command counts. Anything else
  stays a note, and the same question stays open under a new request id.
  The dashboard then shows the reason, and a late answer to the old one changes nothing.
- **The card lists only models with known quota; a typed name may also be unknown.** What T3 reports for
  Gemini has no quota, because t4's clients do not give it the Google login, so the dashboard's own
  reading is used.
- **The card recommends what gets releases moving soonest (AI-928).** It recommended waiting however long,
  and six PRs would have waited five days while another model was due back in 45 minutes. Waiting stays
  the recommendation for up to an hour. How long it takes is the later of the thread's reset and its
  account pool, because T3 resumes only when both are over.
- **A switch at a later time is the user's pick, never the card's.** It is saved with the card and takes
  the steps of an answer at that time, so a model that has no room then is a new question, not a wait
  nobody asked for. Whoever moves the release manager before that, or gets it going, ends it.

## A standing role falls back to another model (AI-930)

Max, January 2, 2027: "Roles should have the same kind of fallback config options as reviews, so if a role
like release manager on codex runs out of usage it can fall back to Claude or something else. Build it
out same way as review fallback system." Until then a release manager that ran out asked its card's
question, and any other role stood still: its check-ins were held, or failed on Gemini.

- **The role's saved model is its own, and the thread is put on the first of it and its fallbacks that
  has room** (`T4RoleFallback.ts`). A list of the role's own replaces the All roles list, and an empty one
  turns this off. That is unlike reviews, where empty means the shared list.
- **A model on the thread that this job did not put there was picked by hand, and becomes the role's
  own.** Max had moved a release manager to Neon while its saved model still was Sol; going by the saved
  one would have undone that. So each move is noted before it is made. A wake that is right only now
  (AI-889) also brings a model along, and that one is nobody's pick.
- **Not being able to read a quota is no reason to move or to skip a model**, as for reviews. What was
  known to be used up stays so until its reset, or for an hour when nobody knows that.
- **No role moves while T3 has yet to check the provider of its own model, its present one or a
  fallback.** Until the first check T3 holds a placeholder that says "not installed", and right after a
  restart a role left a model that was fine. Leaving such a provider out is no answer either: a role whose
  own provider is signed out would go back to it at every restart.
- **A model that stopped the role counts as used up although it reads as free**, but only after five
  minutes: T3 goes on with another account of the same model within a minute or two. Without the first
  rule a wrong reading would move the role back and forth every minute.
- **A stopped role moves like the answer to its card does** (`carryOn`, under the same lock), and that
  message is its resume. T3's own resume at the reset finds a newer run and does nothing. An idle role
  moves without a message, both ways.
- **"Wait" and a switch for later are the user's decision, and stand.** An open question that nobody has
  answered is not one: the role moves and the card closes.
- **Nothing moves under work that still runs**: a turn, its question, a command in the background.
- **It runs as a job of its own and again before the triggers of each sweep.** The triggers of one sweep
  can take minutes, which must not hold up a stopped role, and what they start must not go to a model
  that is used up. The two start in the same tick, and a save can come in between, so each reads the role
  again under the lock: an older copy would undo a pick that the other one had just kept.

## A release manager reads what waits together (AI-901)

T3 starts one turn per waiting message, and a turn of USA-RS's release manager costs up to 50 seconds
before and after the work (saving the files, starting the session). On January 1, 2027, 33 messages came
in half an hour and 17 were read, so the last ones waited for an hour. It fed itself: once a message has
waited for five minutes, T3 steers no new request into the running turn, so those joined the line too.

- **The first waiting message starts the turn with the text of all** (`rmWaitingMessages.ts`). The runs of
  the others are cancelled in the same write, so a crash leaves either the old line or the joined turn.
  Their messages move to the joined run, as with "Send now", so `t3_thread_wait` on one of them follows it.
- **Nothing in the ledger changes.** An answer settles what its thread asked, whatever turn read it. The
  joined message has no sender for that reason; each part names its own.
- **What the user wrote goes first and alone**: typed, a card's answer, or notes saved while the release
  manager was stopped. Joined with 20 handoffs, a "stop" would be read last. A typed message that Stop
  dropped unread is sent again as an agent's message, so its first line says that the user wrote it
  (`typedByUser`).
- **A message that T3 follows by its run keeps its turn**: a wake, a notification, a helper's result, a
  required output, a fresh session, another model. So does one with files, or with a slash command.
- **48,000 bytes a turn.** A turn that fails before the provider got its message brings it along
  whole only up to 64,000 bytes (`handoffBudget.ts`). What does not fit waits for the next turn, and
  nothing behind it overtakes it.
- **The queue line is read when the turn starts.** The line of each message said what was true when it was
  sent, 50 times over. If it can't be read, the turn starts without it.
- **Only for release managers.** Of 400 other threads that day, 24 had a message waiting behind another, and
  most of those were finished helpers, which T3 already joins.

## A wake that is right only at its time (AI-889)

The user approved a reboot for 11:00. The wake started on time, its model ran out of quota three seconds
later, and nothing else happened: T3 would have resumed the session the next day at 1:55 PM, and it
would have rebooted the server then, without asking.

- **The agent says so when it schedules the wake** (`onlyAtThisTime`). Nothing else can tell a reboot
  from a check that is as good an hour later, and asking about every late check would bury the one
  question that counts. The field is in `schedule` only, next to the time: agents
  put it there when it was offered beside `schedule`, where it was dropped without a word.
- **The task's row is the whole state.** Due means T3 still works on it, failed with no next run means
  the user is being asked, and no row means it is done or answered. A second record would have to agree
  with this one after every crash.
- **A started step is never sent again.** A reboot cuts off the very turn that asked for it, so a turn
  that ran a tool and stopped looks the same whether the step happened or not. Only a model that never
  read the prompt, or did nothing with it, is replaced by another.
  The next turn checks how far the step got and asks about the rest itself, because it knows more than
  T3's question, which then closes.
- **Only a turn that began in time can have done it.** A later one is told not to do the step, so the
  work it does instead says nothing about it. The note and the run's start use the same moment:
  otherwise a turn that starts at the ten minutes could do the step and still be asked about.
- **After the user stepped in, T3 never starts the step again by itself.** Their Stop ends it, unless
  they resume. Once they wrote in the thread, or another agent stopped the turn, T3 asks instead of
  trying another model: what they wrote may be "don't". All of this goes by the last turn that had to
  do the step, because any message makes a newer one.
- **Another model is tried only when T3 does not resume the session in time.** A limit that resets
  within minutes stays with the resume (AI-838). Each send names the run it follows (`ifLatestRunId`)
  and is refused when another one started meanwhile, so the two never both do the step.
- **After ten minutes the user is asked, and T3's resume stays on.** Other work in the session may go on
  at the reset. Seven senders can start a stopped session again, so the warning is added where all of
  them end: at the start of a turn (`timedWakeNotes.ts`). A new sender needs nothing, but one that
  sends as the user needs its opening in `isResumeMessage`, or the agent reads it as the user's own
  words.
- **What the user writes does not close the question by itself.** T3 cannot tell "reboot it now" from a
  question about disk space. The agent can, so it closes the question by deleting the task, and does
  that before the step: a reboot leaves no turn to do it in.
- **The prompt carries the time limit too.** A busy turn can read a wake long after it was sent, and no
  turn starts then.

## What a moved conversation left out (AI-872)

When a conversation moves to a new session, the record of the move named every left-out item by ID,
twice. On a thread with 123,222 of them that was 20.5 MB in one event, and every live listener was cut
off. Nobody reads the whole list: the prompt names the 20 newest, and a later turn start only asks
whether one item was already accounted for.

- **The record holds two forms.** `history.omittedItemIds` lists the 20 newest. `history.omittedThrough`
  holds one pair per run: its ordinal and the position of its last left-out item. Items of another
  thread (a fork) or without a run (an import) get no pair, because no turn start ever asks about them.
- **A pair covers only items of its own run.** A queued message can stand among the items of the run
  before it, so a position range alone would lose it when its run fails. What a run gains after the
  move stands past its pair and is still carried.
- **Every caller passes whole runs, and that is what makes a pair right.** Only a retry passes less: it
  skips what is already accounted for. A new caller that skips other items of a run would have a later
  turn take them for delivered.
- **Older records list every ID, in `history` and in `delivery`.** They are never rewritten, so both
  lists still count. A turn start does not load them (AI-951): SQLite parses a whole record for each
  field, 91 MB on our largest thread. `getTurnStartContext` keeps the rest of such a record in memory and
  names it in `longHandoffIds`. Ask about single items with `getLeftOutItemIds`, and read the record with
  `getContextHandoffs` before writing it back, or its lists are lost.
- **At the next merge of T3:** take #62926 and #62961 as they come, and turn the `omittedRuns` entries
  of #62961 into pairs in `omittedHistory`. Upstream's own form lists messages by ID and would be about
  7 MB on our largest thread. Keep our copy of #65290 through v0.1.18, which does not have it.

## What a turn start reads of its thread (AI-951)

A turn start used to read every run, attempt and provider turn. On a release manager with 16,776 runs
that took seconds and ran hundreds of times a day.

- **`getTurnStartContext` leaves out old completed runs.** Each question a start asks walks back to the
  newest run that answers it, or is about runs that did not complete. The store finds the first kind
  with one query each and keeps everything from the oldest of them on, and all runs of the second kind.
- **A new question needs its own run in that read.** Code in `ProviderTurnStartService` that asks about
  the newest completed run with some other property gets a wrong answer when that run is an old one. Add
  the property to `readTurnStartRuns`, or read all runs with `getThreadRecords` when the step is rare.
- **There is no separate path for short threads,** so the stories run the same read and catch this.
- **Look at the plan of a new query, not at its time.** `thread_id = ? AND <id> IN (…)` can use the index
  on the thread and visit every row of it. In memory that takes 50 ms, from disk over a second, and in a
  small test database nothing. `+thread_id` makes SQLite use the key. `TurnStartReads.test.ts` checks it.

## Connections of a Session Box (AI-831)

Codex and OpenCode threads share live connections, and find them by name alone. A connection runs
on one machine, so the name of one on a box ends in `:box:<boxId>`. One Codex thread whose
connection ran on a box under the plain name made every Codex thread without a box fail to start.

- **A name can be out of date when a turn starts.** A launch names the connection before its box
  exists, and a box can be deleted between two messages. The orchestrator names it from the box of
  the moment, and `ProviderTurnStartService` corrects it, because every turn passes there.
- **`ProviderSessionManager.open` refuses a shared name that is not for the thread's box**, before
  anything starts. It never corrects the name itself: the thread would be saved under another one.
  The effect worker tries the start again, which corrects it.
- **`sessionBoxForThread` is the one answer to "which box".** A second version of that rule brings
  the bug back wherever the two differ, for example for a deleted box whose folder has a new one.
- **No turn waits long for a box that may be gone.** Changing the Codex login on one machine waits until
  the old connection lets go of the conversation. Between two machines there is no shared file to
  protect and a deleted box never answers, so that detach is a plain one, and `detachFromBox` limits
  the whole wait. Each step of a detach has a limit of its own, but there is one per subagent.
- **The conversation of a deleted box comes back only with its saved copy.** Codex keeps it in a file on
  the box. Without a copy the thread goes on in a new Codex conversation with its visible history.

## Git of a Session Box (AI-854)

A refresh after a turn took 7 minutes on usa-rs with 180 boxes, while git itself needed 0.2 seconds.
All boxes shared the two places for background git on this machine, and a refresh made about 20 calls,
one after another. It makes 3 now.

- **Git of a box takes a place of that box** (`inSessionBoxPlace`), never one of this machine's. The
  places here protect this machine's processor and disk, where that git does not run. One box that
  hangs must hold up only its own session. Calls to GitHub keep their limits, because those protect
  the GitHub account.
- **A refresh makes one trip for the reads it will need.** More trips at once would only move the wait
  to T3's main thread, where every call costs work. What to ask for is what the last refresh of that
  folder used. For a new folder, or one whose situation changed (its branch has no upstream yet), it
  is what the project's other folders used, with the branch name replaced. The git code knows nothing
  about this, and a wrong guess costs one more trip, never a wrong answer.
- **An answer belongs to the refresh that fetched it and serves one read.** It is dropped when the
  refresh ends, after a command that may change something (everything `isSharedSessionBoxRead` does not
  name), and after 5 seconds. A second read of the branch in one refresh asks whether the branch moved,
  so it goes to the box. Foreground git never takes one.
- **This machine's disk says nothing about a folder on a box.** Code that looks there for a repository,
  an index or a lock finds nothing and asks the box again, or hashes the server's own 21 MB of refs for
  each box. Ask `isOnSessionBox` first. The status may therefore use a box's base branch for up to 5
  minutes after only its refs changed. Foreground git always looks it up.
- **No status read starts a box or counts as activity**, whoever asks: `VcsStatusBroadcaster` marks them
  all as background. A browser tab asks for a fresh status of every session it shows each time it wakes,
  and that started stopped boxes. Background git uses `targetForRunningBox`, never `ensureBoxReady`,
  which repairs a box whose record says "running" and so started one that was just stopping.
- **New files of a box are prepared on the box** (AI-855, `sessionBoxReviewFiles.ts`). Git compares new
  files only through a temporary index, and the steps between the git commands read the disk: on this
  machine every new file of a box looked deleted, so agents' new files were missing from Changes. It is
  a shell script because a box holds no T3 code for this, and one call costs T3's main thread less than
  a call per step. It also runs the comparison for the total, so a refresh makes 4 calls with new files.
  A script that fails is an error, never "no new files". Each run removes its predecessors' folders
  after 10 minutes, because the views that read them end on this machine. Change it together with
  `prepareReviewIndex`; the tests compare both on the same folder.
- **Between two git commands, use the disk that holds the folder** (AI-862, `fileSystemOfFolder`). A commit
  prepares an index, locks it and puts it in place with file steps between its git commands. On this
  machine's disk those fail for a box, so the Commit button never worked there. A step on a box is one
  call that never starts the box and is never repeated. A box that does not answer is an error, never
  "the file is not there". A folder on this machine keeps Effect's own file system.
- **A box's own clone has the path of this machine's clone.** To ask whether two worktrees belong to one
  repository, compare the box and the path, or T3 pushes the server's branch in place of the box's.
- **A second worktree of a session is on its box too** (AI-915, `FolderOnSessionBox`). T3 finds the box of a
  folder by the session's own folder, so a branch in `~/work/<issue>` on the box was looked up on this
  machine and its pull request refused. Git on the box named that folder, so `createPullRequest` says for
  the length of its call that it is there. The server or another box may hold another folder at the same
  path. Nothing read there is saved on the box's record, which shows a stopped box's own branch and files.
  The box's own clone stays refused: T3 remembers what it read at the clone's path by path.
- **A writer of text runs on this machine**, in a fixed folder of the server when the session's folder is
  on a box. It needs nothing from the folder: the prompt carries the changes and the repository's rules.

## Files from a Session Box (AI-923)

Boxes send every file they save: 66 of the 69 requests a second on usa-rs, a third of the main thread's
work. They come in on a port of their own now, `T4_BOX_FILES_PORT` (3774; 0 turns it off), which a
thread inside T3 listens on. It opens only where Session Boxes are set up, at the address T3 listens
on, and not on a T3 that is private to its own network, because only T3's own port turns away
connections from outside.

- **That thread is the only code that writes what a box sent.** The routes on T3's own port stay for
  older boxes and hand it their bytes, so both answer alike. What it loads may not reach the session
  manager or the contracts: that is 48 MB and half a second at each start.
- **The order per file and the limit of two copies hold for the whole process.** The main thread copies
  the same files when it pulls, so it keeps the lines for both (`sessionBoxFileWrites.ts`), not Node's
  locks, for the reason packing has (above). The thread asks for each turn, file and copy slot in one
  question, so its files wait while the main thread is held up. When the thread dies, its turns end only
  once it is gone, because a write it began can still land until then.
- **What the main thread knows about a box reaches the thread first.** Whether an old private file is a
  copy or a change depends on how the box started, so `boxStarts` and `placing` are awaited before the
  box can send. `SessionBoxFilesThread` keeps it all, because a thread that starts again has to know too.
- **The box says which files are old copies (AI-905).** A box that starts again offers every file once
  more, and only it knows which ones it had before: it says so of every file with `fromBefore`, and
  sends their time. Such a file never replaces a newer one here, in either folder. T3 remembers nothing
  for that, so it also holds when T3 restarts in the middle of it. `false` means the session's own work,
  which wins with an old date too; only an older box leaves `false` out.
- **Only `~/private` has a memory rule besides**, for a file an older box says nothing about and for
  files T3 itself puts on a running box: those come back with `false`, because the box cannot tell them
  from its own. `~/artifacts` must not get one: a file there has the time it arrived here, so
  it nearly always looks newer than the box's, and a file unpacked with an old date after the start
  would be lost.
- **No answer means "send it again".** When T3 stops or the thread dies, the connection closes, or T3's
  own port answers 500. A write that began is done first, and only then is it `ok`.
- **The main thread decides about tokens**, and the thread remembers a good one for a minute, by its
  hash. A box whose token is withdrawn can therefore send files for one more minute.

## The files of a new disk (AI-944)

A session's next disk got only the folders named exactly like its issues. Everything else in
`~/private` and `~/artifacts` was safe on this machine and never came back.

- **The box's own file list decides, not folder names.** Before a disk goes, T3 compares every file on
  it with this machine anyway. It keeps that list now (`sessionBoxHomeFileList.ts`). It goes file by
  file, because two sessions can use the same folder name: a file that this machine has in another
  version than the list says is another session's, and stays here. The folders of the session's issues
  still go whole and first, because parents put files there for a child.
- **What a box sends after its list counts as its own**, so that it also comes back when the disk is lost
  without a stop. Only the thread that takes those files knows them, so it keeps the lists, and the main
  thread never packs or reads one.
- **A disk goes only with a saved list.** `homeFilesListed` says so, beside `homeFoldersCopied`. That one
  still decides alone how a wake treats the disk: a box that stopped before there were lists is looked
  at once more, but must not get less when it starts.
- **The first list of a new disk keeps what that disk did not get yet**, or a transfer that was cut off,
  or a file over a limit, would be forgotten. T3 cannot tell such a file from one the session deleted
  before that first stop, so that one comes back once more.
- **A disk that ran since T3 last compared it gets only files it lacks**, never another version of one:
  the version on the disk can be newer. What a disk of its own lacks in `~/artifacts` follows after the
  start, because looking through all of it first would hold up every wake.
- **A finished session that is opened again gets its own box back (AI-956)**, with that box's own list. A
  new box of the same session starts from the lists of its earlier ones until it has its own.

## A finished session that is opened again (AI-956)

Finishing a session saves a copy of its box and deletes the machine. Its next message then got a
checkout on this machine and a new conversation: none of the files git does not know, and work that
Session Boxes should keep off this machine.

- **The ended box becomes a hibernated one again, and that is all.** A hibernated box starts from the same
  kind of copy, so nothing new has to start, retry or stop it. `reopenBox` only changes the record, so a
  sender never waits for a machine (AI-863).
- **Only a thread that is about to work reopens its box** (`sessionBoxToWorkOn`): a turn, a send, a
  terminal, a rewind. Everything else asks `sessionBoxForThread`, which takes an ended box as ended.
  Otherwise looking at a finished session, or cleaning up after it, would bring its box back.
- **Work that ran here since wins.** When any thread of the folder started a turn after the box ended, the
  newest files are on this machine, and the copy would hide them. That counts forks, helpers, and
  archived or deleted threads, because they all wrote to the same folder. A turn has started once it
  reached its model, so one that failed before that does not count.
- **The box must have ended in the thread's present folder.** A thread can move to another worktree, and a
  box holds only its own.
- **A box without a usable copy changes nothing**: the session goes on here, as it did before. A database
  that cannot be read is an error that the turn tries again, because a checkout here would make this
  machine the one with the newest work for good.
- **A message can come while the box is being ended.** The start waits for the end and then finds no box,
  so `restoreMissingWorktree` asks once more and starts the reopened one. Only once: a second end in
  the same start is not a race any more.
- **The removal of old copies looks at the box again under its lock.** Its pass can take minutes, and a box
  that was opened again in that time needs its copy to start.
