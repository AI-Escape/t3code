/**
 * t4 fork: schema for t4's session tooling. These migrations keep their own ledger table,
 * `t4_sql_migrations`, never T3's `effect_sql_migrations`: the migrator skips every id at or below
 * the highest recorded, so a fork id that upstream later reuses would mask upstream's migration
 * forever (docs/internals/legacy-orchestration-migration.md).
 */
import * as Effect from "effect/Effect";
import * as Migrator from "effect/sql/Migrator";
import * as SqlClient from "effect/sql/SqlClient";

const T4_MIGRATIONS_TABLE = "t4_sql_migrations";

const Migration0001 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  // One open entry per (from, to): a follow-up to a thread that already owes
  // the sender an answer updates that entry instead of opening a second debt.
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_handoffs (
      id TEXT PRIMARY KEY,
      kind TEXT NOT NULL,
      from_thread_id TEXT NOT NULL,
      from_title TEXT NOT NULL,
      to_thread_id TEXT NOT NULL,
      project_id TEXT NOT NULL,
      summary TEXT NOT NULL,
      created_at TEXT NOT NULL,
      updated_at TEXT,
      settled_at TEXT
    )
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_handoffs_open_to
      ON t4_handoffs (to_thread_id) WHERE settled_at IS NULL
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_handoffs_open_from
      ON t4_handoffs (from_thread_id) WHERE settled_at IS NULL
  `;
  // Deliveries that ask nothing of their recipient: a pending settle survives them.
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_notices (
      message_id TEXT PRIMARY KEY,
      created_at TEXT NOT NULL
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_release_managers (
      project_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_issue_links (
      thread_id TEXT NOT NULL,
      provider TEXT NOT NULL,
      identifier TEXT NOT NULL,
      url TEXT,
      title TEXT,
      linked_at TEXT NOT NULL,
      PRIMARY KEY (thread_id, provider, identifier)
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_issue_links_identifier
      ON t4_issue_links (provider, identifier)
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_wakes (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      thread_id TEXT NOT NULL,
      thread_title TEXT NOT NULL,
      by_thread_id TEXT NOT NULL,
      note TEXT NOT NULL,
      schedule_json TEXT NOT NULL,
      due TEXT NOT NULL,
      created_at TEXT NOT NULL,
      fired INTEGER NOT NULL DEFAULT 0
    )
  `;
  yield* sql`CREATE INDEX IF NOT EXISTS t4_wakes_due ON t4_wakes (due)`;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_settle_requests (
      thread_id TEXT PRIMARY KEY,
      requested_at TEXT NOT NULL
    ) WITHOUT ROWID
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_stalls (
      thread_id TEXT NOT NULL,
      at TEXT NOT NULL
    )
  `;
  // Markers such as the one-time import of the old JSON state.
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_meta (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL
    ) WITHOUT ROWID
  `;
});

// Thread roles (AI-58): a thread marks itself PM (`set_thread_role`), or the
// user does from the dashboard. Release managers come from
// t4_release_managers; every other thread is an owner.
const Migration0002 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_thread_roles (
      thread_id TEXT PRIMARY KEY,
      role TEXT NOT NULL,
      updated_at TEXT NOT NULL
    ) WITHOUT ROWID
  `;
});

// The release manager's queue (AI-71): one row per PR it releases, so it reads
// its queue from t4 instead of a file it re-read 2,130 times in a week
// (usa-rs, 2026-11-09), and the dashboard lists what is on staging.
const Migration0003 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_release_queue (
      project_id TEXT NOT NULL,
      pr INTEGER NOT NULL,
      title TEXT,
      owner_thread_id TEXT,
      owner_title TEXT,
      issue TEXT,
      state TEXT NOT NULL,
      commit_sha TEXT,
      note TEXT,
      queued_at TEXT NOT NULL,
      merged_at TEXT,
      staged_at TEXT,
      shipped_at TEXT,
      updated_at TEXT NOT NULL,
      PRIMARY KEY (project_id, pr)
    ) WITHOUT ROWID
  `;
});

// Threads waiting on a PR they don't own hear its staging and shipped notices.
// Write tool calls are logged so a restart note can say which ones went through.
const Migration0004 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_release_waiters (
      project_id TEXT NOT NULL,
      pr INTEGER NOT NULL,
      thread_id TEXT NOT NULL,
      created_at TEXT NOT NULL,
      PRIMARY KEY (project_id, pr, thread_id)
    ) WITHOUT ROWID
  `;
  yield* sql`CREATE INDEX IF NOT EXISTS t4_release_waiters_thread ON t4_release_waiters (thread_id)`;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_tool_calls (
      id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      tool TEXT NOT NULL,
      summary TEXT NOT NULL,
      boot TEXT NOT NULL,
      started_at TEXT NOT NULL,
      finished_at TEXT,
      result TEXT
    ) WITHOUT ROWID
  `;
  yield* sql`CREATE INDEX IF NOT EXISTS t4_tool_calls_thread ON t4_tool_calls (thread_id)`;
});

// Standing roles (AI-140): persistent, pinned threads that wake on check-ins and
// on polled triggers. A role's trigger state and check-in task ids live in t4_meta.
const Migration0005 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_roles (
      id TEXT PRIMARY KEY,
      kind TEXT NOT NULL,
      title TEXT NOT NULL,
      project_id TEXT NOT NULL,
      thread_id TEXT,
      enabled INTEGER NOT NULL,
      config_json TEXT NOT NULL,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    ) WITHOUT ROWID
  `;
});

// Threads the user asked to keep open (AI-167): settle refused, auto-archive skips them.
const Migration0006 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_keep_open (
      thread_id TEXT PRIMARY KEY,
      set_at TEXT NOT NULL,
      set_by TEXT NOT NULL
    ) WITHOUT ROWID
  `;
});

// shipped_at is when the queue heard about a shipment. Only a successful
// production run supplies deployed_at. Older confirmations stay untouched.
const Migration0007 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE t4_release_queue ADD COLUMN release_id TEXT`;
  yield* sql`ALTER TABLE t4_release_queue ADD COLUMN deployed_at TEXT`;
  yield* sql`CREATE INDEX t4_release_open ON t4_release_queue (project_id, queued_at)
    WHERE state != 'shipped'`;
  yield* sql`CREATE INDEX t4_release_recent ON t4_release_queue (shipped_at)
    WHERE state = 'shipped'`;
  yield* sql`CREATE INDEX t4_release_legacy ON t4_release_queue (project_id, commit_sha, shipped_at)
    WHERE state = 'shipped' AND release_id IS NULL`;
  yield* sql`CREATE INDEX t4_release_history ON t4_release_queue (coalesce(deployed_at, shipped_at))
    WHERE state = 'shipped' AND release_id IS NOT NULL`;
  yield* sql`CREATE INDEX t4_project_history ON t4_release_queue (project_id, coalesce(deployed_at, shipped_at))
    WHERE state = 'shipped' AND release_id IS NOT NULL`;
});

// A release train may deploy a revision other than the PR's merge commit.
const Migration0008 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE t4_release_queue ADD COLUMN deployed_sha TEXT`;
  yield* sql`CREATE INDEX t4_release_owner ON t4_release_queue (owner_thread_id, state, shipped_at)`;
});

// Checklist outcome IDs now strip trailing verification notes before hashing (AI-419).
// Reset pre-upgrade baselines once so stale raw-line hashes cannot block already-verified issues;
// open markers, forks, holds, and live Linear/history rechecks remain intact.
const Migration0009 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`DELETE FROM t4_meta WHERE key >= 'completion-baseline:' AND key < 'completion-baseline;'`;
});

// A plain held row, including every pre-upgrade hold, stays a human pause.
const Migration0010 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE t4_release_queue ADD COLUMN dependency TEXT`;
  yield* sql`CREATE TABLE t4_release_notices (
    project_id TEXT NOT NULL, pr INTEGER NOT NULL, thread_id TEXT NOT NULL,
    batch TEXT NOT NULL, state TEXT NOT NULL, owner INTEGER NOT NULL, at TEXT NOT NULL,
    title TEXT, note TEXT, sender TEXT, body TEXT,
    PRIMARY KEY (project_id, pr, thread_id)
  ) WITHOUT ROWID`;
});

// Explicit user pause on held rows: distinguishes intentional human pauses
// from legacy or incomplete holds (AI-500).
const Migration0011 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE t4_release_queue ADD COLUMN user_pause INTEGER NOT NULL DEFAULT 0`;
});

// Cold-payload archival manifests for aged archived threads (AI-767).
const Migration0012 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_cold_archives (
      thread_id TEXT PRIMARY KEY,
      archive_path TEXT NOT NULL,
      sha256 TEXT NOT NULL,
      turn_item_count INTEGER NOT NULL,
      node_count INTEGER NOT NULL,
      position_count INTEGER NOT NULL,
      archived_at TEXT NOT NULL,
      restored_at TEXT
    )
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_cold_archives_active
      ON t4_cold_archives (thread_id) WHERE restored_at IS NULL
  `;
});

// t4 fork (AI-770): Ephemeral per-session EC2 Session Boxes & authoritative preview port leases.
const Migration0013 = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_session_boxes (
      box_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      project_id TEXT NOT NULL,
      worktree_path TEXT NOT NULL,
      branch TEXT,
      instance_id TEXT,
      private_ip TEXT,
      direct_endpoint TEXT,
      az TEXT,
      instance_type TEXT,
      pricing_mode TEXT NOT NULL DEFAULT 'spot-first',
      state TEXT NOT NULL DEFAULT 'provisioning',
      last_active_at TEXT NOT NULL,
      stopped_at TEXT,
      hibernated_at TEXT,
      terminated_at TEXT,
      snapshot_path TEXT,
      snapshot_sha256 TEXT,
      snapshot_created_at TEXT,
      cached_git_status_json TEXT,
      preferred_port_lo INTEGER,
      session_metadata_json TEXT,
      attached_threads_json TEXT,
      error TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_session_boxes_thread_idx
      ON t4_session_boxes (thread_id)
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_session_boxes_worktree_idx
      ON t4_session_boxes (worktree_path)
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_session_boxes_state_idx
      ON t4_session_boxes (state)
  `;
  yield* sql`
    CREATE TABLE IF NOT EXISTS t4_preview_ports (
      port_lo INTEGER PRIMARY KEY,
      port_hi INTEGER NOT NULL,
      box_id TEXT NOT NULL,
      thread_id TEXT NOT NULL,
      private_ip TEXT NOT NULL,
      leased_at TEXT NOT NULL
    )
  `;
  yield* sql`
    CREATE INDEX IF NOT EXISTS t4_preview_ports_box_idx
      ON t4_preview_ports (box_id)
  `;
});

const t4MigrationEntries = [
  [1, "T4SessionTooling", Migration0001],
  [2, "T4ThreadRoles", Migration0002],
  [3, "T4ReleaseQueue", Migration0003],
  [4, "T4WaitersAndToolCalls", Migration0004],
  [5, "T4Roles", Migration0005],
  [6, "T4KeepOpen", Migration0006],
  [7, "T4ReleaseHistory", Migration0007],
  [8, "T4DeployedRevision", Migration0008],
  [9, "ResetUnnormalizedCompletionBaselines", Migration0009],
  [10, "ReleaseDependencies", Migration0010],
  [11, "T4ReleaseUserPause", Migration0011],
  [12, "T4ColdArchives", Migration0012],
  [13, "T4SessionBoxes", Migration0013],
] as const;

const run = Migrator.make({});

/** Runs pending t4 migrations; called right after T3's own `runMigrations`. */
export const runT4Migrations = Effect.fn("runT4Migrations")(function* () {
  const executed = yield* run({
    loader: Migrator.fromRecord(
      Object.fromEntries(t4MigrationEntries.map(([id, name, m]) => [`${id}_${name}`, m])),
    ),
    table: T4_MIGRATIONS_TABLE,
  });
  if (executed.length > 0) {
    yield* Effect.log("t4 migrations ran").pipe(
      Effect.annotateLogs({ migrations: executed.map(([id, name]) => `${id}_${name}`) }),
    );
  }
  return executed;
});
