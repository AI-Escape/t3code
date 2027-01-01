// oxlint-disable effecttsgo/node-builtin-import -- t4 runtime helper
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import type { UsageRecord } from "@t3tools/provider-core/server/usage";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Tracer from "effect/Tracer";
import * as HttpClient from "effect/http/HttpClient";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import { parseRateTable } from "../usage/usagePricing.ts";
import { makeScanCacheWriter, type ScanCache } from "../usage/usageScanCache.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import {
  aggregateClientUsage,
  aggregateClientUsageAsync,
  classifyTranscriptFile,
  layer as usageLayer,
  matchWorkspaceRoot,
  probeCodexRolloutCwd,
  resolveRemoteIngestAttribution,
  resolveUsageWindow,
  T4Usage,
  type ClientAttribution,
  type T4UsageReport,
} from "./T4Usage.ts";
import { LEGACY_SCOPED_CACHE_FILE_NAME, USAGE_DB_FILE_NAME } from "./T4UsageStore.ts";

const RATES = parseRateTable({
  "claude-opus-5-5": {
    input_cost_per_token: 5 / 1_000_000,
    output_cost_per_token: 25 / 1_000_000,
    cache_read_input_token_cost: 0.5 / 1_000_000,
    cache_creation_input_token_cost: 6.25 / 1_000_000,
  },
  "gpt-6.2-sol": {
    input_cost_per_token: 2 / 1_000_000,
    output_cost_per_token: 8 / 1_000_000,
    cache_read_input_token_cost: 0.25 / 1_000_000,
  },
  "gemini-4-neon": {
    input_cost_per_token: 1 / 1_000_000,
    output_cost_per_token: 4 / 1_000_000,
    cache_read_input_token_cost: 0.1 / 1_000_000,
  },
});

const rec = (overrides: Partial<UsageRecord>): UsageRecord => ({
  provider: "claude",
  timestampMs: Date.parse("2026-12-05T18:00:00Z"),
  model: "claude-opus-5-5",
  sessionId: "11111111-1111-4111-8111-111111111111",
  totals: {
    uncachedInputTokens: 1_000_000,
    cachedInputTokens: 0,
    cacheCreationTokens: 0,
    outputTokens: 0,
    reasoningTokens: 0,
  },
  reportedCostUsd: null,
  speed: "standard",
  dedupeKey: null,
  ...overrides,
});

const sampleAttribution = (): ClientAttribution => ({
  projects: new Map([
    ["p1", "usa-rs"],
    ["p2", "shopify-theme-v2"],
  ]),
  workspaceRoots: [
    { projectId: "p1", projectTitle: "usa-rs", root: "/srv/Code/usa-rs" },
    { projectId: "p2", projectTitle: "shopify-theme-v2", root: "/srv/Code/shopify-theme-v2" },
  ],
  threads: new Map([
    [
      "t-pm",
      {
        id: "t-pm",
        projectId: "p1",
        projectTitle: "usa-rs",
        title: "PM: USA-100 Program",
        lineageParent: null,
        lineageRel: null,
        spawnParent: null,
        role: "pm",
        roleKey: "pm",
        roleTitle: null,
        issues: [{ identifier: "USA-100", url: "https://linear.app/x/USA-100", title: "Program" }],
      },
    ],
    [
      "t-child",
      {
        id: "t-child",
        projectId: "p1",
        projectTitle: "usa-rs",
        title: "USA-101 Implement worker",
        lineageParent: null,
        lineageRel: null,
        spawnParent: "t-pm",
        role: "owner",
        roleKey: "owner",
        roleTitle: null,
        issues: [
          { identifier: "USA-101", url: "https://linear.app/x/USA-101", title: "Worker A" },
          { identifier: "USA-102", url: "https://linear.app/x/USA-102", title: "Worker B" },
        ],
      },
    ],
    [
      "t-delegated",
      {
        id: "t-delegated",
        projectId: "p1",
        projectTitle: "usa-rs",
        title: "Review worker",
        lineageParent: "t-child",
        lineageRel: "subagent",
        spawnParent: null,
        role: "owner",
        roleKey: "owner",
        roleTitle: null,
        issues: [],
      },
    ],
    [
      "t-sentry",
      {
        id: "t-sentry",
        projectId: "p2",
        projectTitle: "shopify-theme-v2",
        title: "Sentry watch - shopify",
        lineageParent: null,
        lineageRel: null,
        spawnParent: null,
        role: "standing",
        roleKey: "sentry-watch",
        roleTitle: "Sentry watch",
        issues: [],
      },
    ],
  ]),
  sessions: new Map([
    ["11111111-1111-4111-8111-111111111111", { threadId: "t-pm", subagentKind: "main" }],
    ["22222222-2222-4222-8222-222222222222", { threadId: "t-child", subagentKind: "main" }],
    [
      "33333333-3333-4333-8333-333333333333",
      { threadId: "t-delegated", subagentKind: "delegated" },
    ],
    ["44444444-4444-4444-8444-444444444444", { threadId: "t-sentry", subagentKind: "main" }],
  ]),
  claudeAgents: new Map([["a12345", "t-pm"]]),
});

describe("T4Usage", () => {
  it("matches only this client's Claude/Codex transcripts and flags native subagents", () => {
    const attr = sampleAttribution();
    expect(
      classifyTranscriptFile(
        "claude",
        "/home/max/.claude/projects/-t3-worktrees-foo/11111111-1111-4111-8111-111111111111.jsonl",
        attr,
      ),
    ).toEqual({
      matched: true,
      fallbackThreadId: "t-pm",
      forceSubagentKind: null,
    });

    expect(
      classifyTranscriptFile(
        "claude",
        "/home/max/.claude/projects/-t3-worktrees-foo/11111111-1111-4111-8111-111111111111/subagents/agent-xyz.jsonl",
        attr,
      ),
    ).toEqual({
      matched: true,
      fallbackThreadId: "t-pm",
      forceSubagentKind: "native",
    });

    // Unowned session in shared directory is skipped.
    expect(
      classifyTranscriptFile(
        "claude",
        "/home/max/.claude/projects/-t3-worktrees-other/99999999-9999-4999-8999-999999999999.jsonl",
        attr,
      ),
    ).toEqual({ matched: false });

    // Unknown Codex rollout asks for cached first-line cwd probe.
    expect(
      classifyTranscriptFile(
        "codex",
        "/home/max/.codex/sessions/2026/10/17/rollout-2026-10-17T13-40-46-99999999-9999-4999-8999-999999999999.jsonl",
        attr,
      ),
    ).toEqual({ matched: false, needsCwdProbe: true });
  });

  it("extracts cwd from legacy Codex session_meta even when first line is > 4KB", async () => {
    const dir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t4-usage-"));
    try {
      const file = NodePath.join(dir, "rollout.jsonl");
      const pad = "x".repeat(5000);
      await NodeFSP.writeFile(
        file,
        `{"type":"session_meta","payload":{"cwd":"/srv/Code/usa-rs/backend","blob":"${pad}"}}\n`,
      );
      const cwd = await probeCodexRolloutCwd(file);
      expect(cwd).toBe("/srv/Code/usa-rs/backend");
      expect(matchWorkspaceRoot(cwd, sampleAttribution().workspaceRoots)?.projectId).toBe("p1");
    } finally {
      await NodeFSP.rm(dir, { recursive: true, force: true });
    }
  });

  it("deduplicates across window boundaries, splits multi-issue threads evenly, and rolls up PM trees + subagents", () => {
    const attr = sampleAttribution();
    const win = resolveUsageWindow(
      { days: 7, timeZone: "America/Los_Angeles", sinceDay: "2026-11-30", untilDay: "2026-12-06" },
      Date.parse("2026-12-06T16:00:00Z"),
    );
    const report = aggregateClientUsage({
      window: win,
      attribution: attr,
      rates: RATES,
      pricing: { status: "fresh", fetchedAt: "2026-12-06T16:00:00Z", knownModels: RATES.size },
      scanDurationMs: 12,
      readAt: "2026-12-06T16:00:00Z",
      cached: false,
      files: [
        {
          provider: "claude",
          filePath: "/claude/11111111-1111-4111-8111-111111111111.jsonl",
          records: [
            // Out-of-window record claims dedupe key k-old so resumed copy inside window is ignored.
            rec({
              timestampMs: Date.parse("2026-11-20T18:00:00Z"),
              dedupeKey: "k-old",
            }),
            rec({
              timestampMs: Date.parse("2026-12-05T18:00:00Z"),
              dedupeKey: "k-old",
            }),
            // Real PM main turn: 2M uncached input @ $5/M = $10 (streaming dup keeps max)
            rec({
              dedupeKey: "k-pm",
              totals: {
                uncachedInputTokens: 1_000_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 0,
                reasoningTokens: 0,
              },
            }),
            rec({
              dedupeKey: "k-pm",
              totals: {
                uncachedInputTokens: 2_000_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 0,
                reasoningTokens: 0,
              },
            }),
          ],
        },
        {
          provider: "claude",
          filePath: "/claude/11111111-1111-4111-8111-111111111111/subagents/agent-1.jsonl",
          forceSubagentKind: "native",
          fallbackThreadId: "t-pm",
          records: [
            // PM native subagent: 1M input = $5
            rec({ dedupeKey: "k-pm-sub" }),
          ],
        },
        {
          provider: "codex",
          filePath: "/codex/rollout-22222222-2222-4222-8222-222222222222.jsonl",
          records: [
            // Spawned child main turn: 5M input @ $2/M = $10 (linked to 2 issues -> $5 each)
            rec({
              provider: "codex",
              model: "gpt-6.2-sol",
              sessionId: "22222222-2222-4222-8222-222222222222",
              totals: {
                uncachedInputTokens: 5_000_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 0,
                reasoningTokens: 0,
              },
            }),
          ],
        },
        {
          provider: "antigravity",
          filePath: "/ag/33333333-3333-4333-8333-333333333333.db",
          records: [
            // Delegated subagent of t-child: 4M input @ $1/M = $4 (mapped from orchestrator rate model)
            rec({
              provider: "antigravity",
              model: "gemini-pro-orchestrator-neon",
              sessionId: "33333333-3333-4333-8333-333333333333",
              totals: {
                uncachedInputTokens: 4_000_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 0,
                reasoningTokens: 0,
              },
            }),
          ],
        },
        {
          provider: "claude",
          filePath: "/claude/44444444-4444-4444-8444-444444444444.jsonl",
          records: [
            // Standing role sentry-watch (unlinked): 1M input = $5, 2M cached read = $1, savings = $9
            rec({
              sessionId: "44444444-4444-4444-8444-444444444444",
              totals: {
                uncachedInputTokens: 1_000_000,
                cachedInputTokens: 2_000_000,
                cacheCreationTokens: 0,
                outputTokens: 0,
                reasoningTokens: 0,
              },
            }),
          ],
        },
      ],
    });

    // Total = PM ($10 main + $5 native sub) + child ($10 main + $4 delegated sub) + sentry ($6) = $35
    expect(report.totals.costUsd).toBeCloseTo(35, 5);
    expect(report.totals.mainCostUsd).toBeCloseTo(26, 5);
    expect(report.totals.subagentCostUsd).toBeCloseTo(9, 5);
    expect(report.totals.nativeSubagentCostUsd).toBeCloseTo(5, 5);
    expect(report.totals.delegatedSubagentCostUsd).toBeCloseTo(4, 5);
    expect(report.totals.cacheSavingsUsd).toBeCloseTo(9, 5);
    expect(report.series).toHaveLength(7);

    // PM tree rolls up child ($10 + $4 = $14) under t-pm ($15) => $29
    expect(report.pmTrees).toHaveLength(1);
    expect(report.pmTrees[0]!.selfCostUsd).toBeCloseTo(15, 5);
    expect(report.pmTrees[0]!.childrenCostUsd).toBeCloseTo(14, 5);
    expect(report.pmTrees[0]!.totalCostUsd).toBeCloseTo(29, 5);

    // Multi-issue child ($14 total) splits evenly between USA-101 ($7) and USA-102 ($7).
    const byId = new Map(report.issues.map((i) => [i.identifier, i]));
    expect(byId.get("USA-100")!.directCostUsd).toBeCloseTo(15, 5);
    expect(byId.get("USA-100")!.rolledUpCostUsd).toBeCloseTo(29, 5);
    expect(byId.get("USA-101")!.directCostUsd).toBeCloseTo(7, 5);
    expect(byId.get("USA-102")!.directCostUsd).toBeCloseTo(7, 5);
    expect(report.unlinkedIssues.costUsd).toBeCloseTo(6, 5);
    // Direct issues + unlinked reconciles to 100% of total cost.
    const directSum =
      report.issues.reduce((sum, i) => sum + i.directCostUsd, 0) + report.unlinkedIssues.costUsd;
    expect(directSum).toBeCloseTo(report.totals.costUsd, 5);

    // Standing role classified cleanly
    expect(report.roles.find((r) => r.key === "sentry-watch")?.costUsd).toBeCloseTo(6, 5);
    expect(report.roles.find((r) => r.key === "pm")?.costUsd).toBeCloseTo(15, 5);
    expect(report.roles.find((r) => r.key === "owner")?.costUsd).toBeCloseTo(14, 5);
  });

  it("reports every Gemini 4 Neon effort and serving name as one priced row (AI-229)", () => {
    const win = resolveUsageWindow(
      { days: 7, timeZone: "America/Los_Angeles", sinceDay: "2026-11-30", untilDay: "2026-12-06" },
      Date.parse("2026-12-06T16:00:00Z"),
    );
    // As agy writes them: XHigh by its serving name and its display name, High by its bare name.
    const neon = (model: string, rateModel?: string) =>
      rec({
        provider: "antigravity",
        model,
        ...(rateModel ? { rateModel } : {}),
        sessionId: "33333333-3333-4333-8333-333333333333",
      });
    const report = aggregateClientUsage({
      window: win,
      attribution: sampleAttribution(),
      rates: RATES,
      pricing: { status: "fresh", fetchedAt: "2026-12-06T16:00:00Z", knownModels: RATES.size },
      scanDurationMs: 1,
      readAt: "2026-12-06T16:00:00Z",
      cached: false,
      files: [
        {
          provider: "antigravity",
          filePath: "/ag/33333333-3333-4333-8333-333333333333.db",
          records: [
            neon("gemini-4-neon-s", "gemini-4-neon"),
            neon("gemini-4-neon-xhigh", "gemini-4-neon"),
            neon("gemini-4-neon-high"),
            neon("gemini-4-neon"),
          ],
        },
      ],
    });
    expect(report.models.map((m) => [m.provider, m.model, m.records, m.unpricedRecords])).toEqual([
      ["antigravity", "gemini-4-neon", 4, 0],
    ]);
    // 4 records x 1M uncached input @ $1/M
    expect(report.models[0]!.costUsd).toBeCloseTo(4, 5);
  });

  it("prices gpt-6.3-astra Codex records via fallback rates even on cached tables without 6.3 (AI-284)", () => {
    const win = resolveUsageWindow(
      { days: 7, timeZone: "America/Los_Angeles", sinceDay: "2026-11-30", untilDay: "2026-12-06" },
      Date.parse("2026-12-06T16:00:00Z"),
    );
    const report = aggregateClientUsage({
      window: win,
      attribution: sampleAttribution(),
      rates: RATES,
      pricing: { status: "cached", fetchedAt: "2026-12-06T16:00:00Z", knownModels: RATES.size },
      scanDurationMs: 1,
      readAt: "2026-12-06T16:00:00Z",
      cached: false,
      files: [
        {
          provider: "codex",
          filePath: "/codex/44444444-4444-4444-8444-444444444444.jsonl",
          records: [
            rec({
              provider: "codex",
              model: "gpt-6.3-astra",
              sessionId: "44444444-4444-4444-8444-444444444444",
              totals: {
                uncachedInputTokens: 100_000,
                cachedInputTokens: 50_000,
                cacheCreationTokens: 0,
                outputTokens: 10_000,
                reasoningTokens: 4_000,
              },
            }),
          ],
        },
      ],
    });
    expect(report.models).toHaveLength(1);
    expect(report.models[0]!.model).toBe("gpt-6.3-astra");
    expect(report.models[0]!.unpricedRecords).toBe(0);
    // 100k * $8/1M + 50k * $0.40/1M + 10k * $40/1M = $0.80 + $0.02 + $0.40 = $1.22
    expect(report.models[0]!.costUsd).toBeCloseTo(1.22, 6);
  });

  it("builds 24 aligned hourly slots for 24h windows", () => {
    const win = resolveUsageWindow(
      { days: 1, timeZone: "America/Los_Angeles" },
      Date.parse("2026-12-06T15:23:00Z"),
    );
    expect(win.resolution).toBe("hour");
    expect(win.slots).toHaveLength(24);
    expect(win.untilTime).toBe("2026-12-06T16:00:00.000Z");
    expect(win.sinceTime).toBe("2026-12-05T16:00:00.000Z");
  });

  it("aggregateClientUsageAsync yields to the event loop and matches aggregateClientUsage identically", async () => {
    const attr = sampleAttribution();
    const win = resolveUsageWindow(
      { days: 7, timeZone: "America/Los_Angeles", sinceDay: "2026-11-30", untilDay: "2026-12-06" },
      Date.parse("2026-12-06T16:00:00Z"),
    );
    const claudeRecords: UsageRecord[] = [];
    const codexRecords: UsageRecord[] = [];
    for (let i = 0; i < 12_000; i += 1) {
      claudeRecords.push(
        rec({
          dedupeKey: `k-${i}`,
          totals: {
            uncachedInputTokens: 1_000,
            cachedInputTokens: 500,
            cacheCreationTokens: 0,
            outputTokens: 100,
            reasoningTokens: 0,
          },
        }),
      );
    }
    for (let i = 0; i < 9_000; i += 1) {
      codexRecords.push(
        rec({
          provider: "codex",
          model: "gpt-6.2-sol",
          sessionId: "22222222-2222-4222-8222-222222222222",
          dedupeKey: null,
          totals: {
            uncachedInputTokens: 2_000,
            cachedInputTokens: 0,
            cacheCreationTokens: 0,
            outputTokens: 200,
            reasoningTokens: 0,
          },
        }),
      );
    }

    const options = {
      window: win,
      attribution: attr,
      rates: RATES,
      pricing: { status: "fresh" as const, fetchedAt: "2026-12-06T16:00:00Z", knownModels: 3 },
      scanDurationMs: 5,
      readAt: "2026-12-06T16:00:00Z",
      cached: false,
      files: [
        {
          provider: "claude" as const,
          filePath: "/claude/11111111-1111-4111-8111-111111111111.jsonl",
          records: claudeRecords,
        },
        {
          provider: "codex" as const,
          filePath: "/codex/rollout-22222222-2222-4222-8222-222222222222.jsonl",
          records: codexRecords,
        },
      ],
    };

    const syncReport = aggregateClientUsage(options);

    let interleavedTicks = 0;
    let running = true;
    const scheduleProbe = () => {
      setImmediate(() => {
        if (!running) return;
        interleavedTicks += 1;
        scheduleProbe();
      });
    };
    scheduleProbe();
    const asyncReport = await aggregateClientUsageAsync(options);
    running = false;

    expect(interleavedTicks).toBeGreaterThan(0);
    expect(asyncReport).toEqual(syncReport);
  });

  it("attributes remote-ingest Claude subagents as native and falls back to boxId owner", () => {
    const attr: ClientAttribution = {
      ...sampleAttribution(),
      boxOwners: new Map([["box-42", { threadId: "t-child", projectId: "p1" }]]),
    };

    // Known parentUuid remote Claude subagent -> native subagent of parent thread.
    expect(
      resolveRemoteIngestAttribution(
        "claude",
        "remote:session-box:box-42:.claude/projects/-t3-worktrees-foo/11111111-1111-4111-8111-111111111111/subagents/agent-xyz.jsonl",
        attr,
      ),
    ).toEqual({
      fallbackThreadId: "t-pm",
      forceSubagentKind: "native",
    });

    // Unknown parentUuid remote Claude subagent -> still native subagent + boxId fallback owner.
    expect(
      resolveRemoteIngestAttribution(
        "claude",
        "remote:session-box:box-42:.claude/projects/-t3-worktrees-foo/99999999-9999-4999-8999-999999999999/subagents/agent-unmapped.jsonl",
        attr,
      ),
    ).toEqual({
      fallbackThreadId: "t-child",
      fallbackProject: { id: "p1", title: "usa-rs" },
      forceSubagentKind: "native",
    });

    // Unmapped Session Box Codex rollout -> falls back to boxId owner thread & project.
    expect(
      resolveRemoteIngestAttribution(
        "codex",
        "remote:session-box:box-42:.codex/sessions/2026/12/30/rollout-2026-12-30T10-00-00-99999999-9999-4999-8999-999999999999.jsonl",
        attr,
      ),
    ).toEqual({
      fallbackThreadId: "t-child",
      fallbackProject: { id: "p1", title: "usa-rs" },
    });
  });
});

describe("T4Usage service (SQLite ledger end-to-end)", () => {
  const makeUsageServiceLayer = (home: string) =>
    usageLayer.pipe(
      Layer.provideMerge(
        Layer.mergeAll(
          T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory)),
          ServerSettings.layerTest(),
          Layer.succeed(
            HttpClient.HttpClient,
            HttpClient.make(() => Effect.die("T4Usage tests do not make outbound HTTP requests")),
          ),
        ),
      ),
      Layer.provideMerge(ServerConfig.layerTest(home, NodePath.join(home, "base"))),
      Layer.provideMerge(SqlitePersistence.layerMemory),
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      Layer.provideMerge(Layer.succeed(HostProcess.HomeDirectory, home)),
      Layer.provideMerge(Layer.succeed(HostProcess.Environment, {})),
    );

  const seedProject = Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    yield* sql`
      INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
      VALUES ('p1', 'repo', '/srv/Code/repo', '[]', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')
    `;
  });

  const totalTokens = (report: T4UsageReport) =>
    report.providers.reduce((sum, provider) => sum + provider.totalTokens, 0);

  const codexTokenLine = (isoTs: string, input: number, output: number) =>
    `${JSON.stringify({
      type: "event_msg",
      timestamp: isoTs,
      payload: {
        type: "token_count",
        info: {
          last_token_usage: {
            input_tokens: input,
            cached_input_tokens: 0,
            cache_write_input_tokens: 0,
            output_tokens: output,
            reasoning_output_tokens: 0,
          },
        },
      },
    })}\n`;

  const encodeVarint = (field: number, value: number): number[] => {
    const encode = (n: number) => {
      const out: number[] = [];
      let cur = n;
      do {
        const chunk = cur % 128;
        cur = Math.floor(cur / 128);
        out.push(chunk + (cur > 0 ? 128 : 0));
      } while (cur > 0);
      return out;
    };
    return [...encode(field * 8), ...encode(value)];
  };

  const encodeBytes = (field: number, bytes: readonly number[]): number[] => {
    const header = encodeVarint(field, bytes.length);
    header[0] = header[0]! + 2;
    return [...header, ...bytes];
  };

  const encodeText = (field: number, value: string): number[] =>
    encodeBytes(field, [...Buffer.from(value)]);

  const encodeAntigravityGen = (requestId: string, inputTokens: number, epochSeconds: number) =>
    new Uint8Array(
      encodeBytes(1, [
        ...encodeBytes(4, [...encodeVarint(2, inputTokens), ...encodeText(11, requestId)]),
        ...encodeText(19, "Gemini 3 Pro"),
        ...encodeBytes(9, encodeBytes(4, encodeVarint(1, epochSeconds))),
      ]),
    );

  const remoteRow = (timestampMs: number, tokens: number, dedupeKey: string): UsageRecord => ({
    provider: "claude",
    timestampMs,
    model: "claude-opus-5-5",
    sessionId: "99999999-9999-4999-8999-999999999999",
    totals: {
      uncachedInputTokens: tokens,
      cachedInputTokens: 0,
      cacheCreationTokens: 0,
      outputTokens: 0,
      reasoningTokens: 0,
    },
    reportedCostUsd: null,
    speed: "standard",
    dedupeKey,
  });

  it.live("keeps T3 running while a usage ingest waits for the database (AI-827)", () => {
    const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-wait-"));
    return Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const usage = yield* T4Usage;
      const nowMs = yield* Clock.currentTimeMillis;
      const ingest = (dedupeKey: string) =>
        usage.ingestUsage({
          sourceKey: `session-box:box-9:.claude/projects/p/${dedupeKey}.jsonl`,
          provider: "claude",
          records: [remoteRow(nowMs, 100, dedupeKey)],
        });
      yield* ingest("first");
      const other = new NodeSqlite.DatabaseSync(NodePath.join(config.stateDir, USAGE_DB_FILE_NAME));
      try {
        other.exec("BEGIN IMMEDIATE");
        const write = yield* Effect.forkChild(ingest("second"), { startImmediately: true });
        // A write on the event loop sleeps in SQLite here, and so does the commit it waits for.
        // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- one turn of the event loop, not a wait for time
        yield* Effect.promise(() => new Promise<void>((resolve) => setImmediate(resolve)));
        other.exec("COMMIT");
        expect((yield* Fiber.join(write)).inserted).toBe(1);
      } finally {
        other.close();
      }
    }).pipe(
      Effect.provide(makeUsageServiceLayer(home)),
      Effect.ensuring(Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true }))),
    );
  });

  it.live("concurrent multi-window reads after a Codex append never double-count tokens", () => {
    const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-concurrent-"));
    const sid = "22222222-2222-4222-8222-222222222222";
    const dir = NodePath.join(home, ".codex", "sessions", "2026", "12", "28");
    NodeFS.mkdirSync(dir, { recursive: true });
    const file = NodePath.join(dir, `rollout-2026-12-28T00-00-00-${sid}.jsonl`);

    return Effect.gen(function* () {
      yield* seedProject;
      const nowMs = yield* Clock.currentTimeMillis;
      const iso = (minsAgo: number) =>
        DateTime.formatIso(DateTime.makeUnsafe(nowMs - minsAgo * 60_000));
      NodeFS.writeFileSync(
        file,
        `${JSON.stringify({
          type: "session_meta",
          timestamp: iso(60),
          payload: { id: sid, cwd: "/srv/Code/repo", model_provider: "openai" },
        })}\n${JSON.stringify({
          type: "turn_context",
          timestamp: iso(59),
          payload: { model: "gpt-6.3-astra", turn_id: "t1", cwd: "/srv/Code/repo" },
        })}\n${codexTokenLine(iso(50), 1_000, 0)}`,
      );

      const usage = yield* T4Usage;
      const first = totalTokens(yield* usage.readUsage({ days: 7, fresh: true }));
      expect(first).toBe(1_000);

      NodeFS.appendFileSync(file, codexTokenLine(iso(40), 500, 0));
      const [sevenDay, thirtyDay] = yield* Effect.all(
        [usage.readUsage({ days: 7, fresh: true }), usage.readUsage({ days: 30, fresh: true })],
        { concurrency: 2 },
      );
      expect(totalTokens(sevenDay)).toBe(1_500);
      expect(totalTokens(thirtyDay)).toBe(1_500);

      const settled = totalTokens(yield* usage.readUsage({ days: 90, fresh: true }));
      expect(settled).toBe(1_500);

      // Session Boxes send rows while two scans of the same growing transcript run.
      NodeFS.appendFileSync(file, codexTokenLine(iso(30), 250, 0));
      yield* Effect.all(
        [
          usage.readUsage({ days: 7, fresh: true }),
          usage.readUsage({ days: 30, fresh: true }),
          ...["k1", "k2", "k3"].map((key) =>
            usage.ingestUsage({
              sourceKey: "session-box:box-9:.claude/projects/p/remote.jsonl",
              provider: "claude",
              mode: "append",
              records: [remoteRow(nowMs - 60_000, 10_000, key)],
            }),
          ),
        ],
        { concurrency: "unbounded" },
      );
      expect(totalTokens(yield* usage.readUsage({ days: 90, fresh: true }))).toBe(31_750);
    }).pipe(
      Effect.provide(makeUsageServiceLayer(home)),
      Effect.ensuring(Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true }))),
    );
  });

  it.live(
    "reads Antigravity usage committed only to -wal and preserves older window history",
    () => {
      const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-agy-wal-"));
      return Effect.gen(function* () {
        yield* seedProject;
        const config = yield* ServerConfig.ServerConfig;
        const nowMs = yield* Clock.currentTimeMillis;
        const nowSec = Math.floor(nowMs / 1_000);
        const conv = NodePath.join(
          config.stateDir,
          "providers",
          "antigravity",
          "default",
          "antigravity-acp",
          "conversations",
        );
        NodeFS.mkdirSync(conv, { recursive: true });
        const db = new NodeSqlite.DatabaseSync(
          NodePath.join(conv, "33333333-3333-4333-8333-333333333333.db"),
        );
        try {
          db.exec(
            "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE gen_metadata (idx INTEGER, data BLOB); CREATE TABLE steps (idx INTEGER, metadata BLOB)",
          );
          // One older row (15 days ago) + one recent row (10 min ago).
          db.prepare("INSERT INTO gen_metadata VALUES (?, ?)").run(
            0,
            encodeAntigravityGen("r-old", 2_000, nowSec - 15 * 86_400),
          );
          db.prepare("INSERT INTO gen_metadata VALUES (?, ?)").run(
            1,
            encodeAntigravityGen("r1", 1_000, nowSec - 600),
          );

          const usage = yield* T4Usage;
          expect(totalTokens(yield* usage.readUsage({ days: 7, fresh: true }))).toBe(1_000);

          // Append into WAL without checkpointing: main .db mtime/size stays unchanged.
          db.prepare("INSERT INTO gen_metadata VALUES (?, ?)").run(
            2,
            encodeAntigravityGen("r2", 500, nowSec - 300),
          );
          expect(totalTokens(yield* usage.readUsage({ days: 7, fresh: true }))).toBe(1_500);
          // Expanding to 30d still includes the 15-day-old row synced during the 7d pass.
          expect(totalTokens(yield* usage.readUsage({ days: 30, fresh: true }))).toBe(3_500);
        } finally {
          db.close();
        }
      }).pipe(
        Effect.provide(makeUsageServiceLayer(home)),
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true }))),
      );
    },
  );

  it.live(
    "fails closed on migration error so a later healthy boot imports legacy JSON history",
    () => {
      const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-mig-retry-"));
      return Effect.gen(function* () {
        const nowMs = yield* Clock.currentTimeMillis;
        const gone = `${home}/.claude/projects/-srv-Code-repo/11111111-1111-4111-8111-111111111111.jsonl`;
        const cache: ScanCache = new Map([
          [
            gone,
            {
              size: 10,
              mtimeMs: nowMs - 3_600_000,
              provider: "claude",
              tailRecords: [],
              malformedRecords: [],
              position: { resumeOffset: 10, guardLength: 0, guardHash: 0, state: null },
              records: [
                {
                  provider: "claude",
                  timestampMs: nowMs - 3_600_000,
                  model: "claude-opus-5-5",
                  sessionId: "11111111-1111-4111-8111-111111111111",
                  totals: {
                    uncachedInputTokens: 7_777,
                    cachedInputTokens: 0,
                    cacheCreationTokens: 0,
                    outputTokens: 0,
                    reasoningTokens: 0,
                  },
                  reportedCostUsd: null,
                  speed: "standard",
                  dedupeKey: "k1",
                },
              ],
            },
          ],
        ]);
        const jsonText = [...makeScanCacheWriter()(cache, { codexCwds: {} })].join("");

        const runBoot = (prepare: (stateDir: string) => void) =>
          Effect.gen(function* () {
            yield* seedProject;
            const sql = yield* SqlClient.SqlClient;
            yield* sql`
              INSERT INTO orchestration_v2_projection_provider_threads (
                provider_thread_id, thread_id, provider, status, updated_at, payload_json
              ) VALUES (
                '11111111-1111-4111-8111-111111111111',
                'thread:deleted-claude',
                'claudeAgent',
                'idle',
                '2026-12-01T00:00:00Z',
                '{"nativeThreadRef":{"nativeId":"11111111-1111-4111-8111-111111111111"}}'
              )
            `;
            const config = yield* ServerConfig.ServerConfig;
            prepare(config.stateDir);
            const usage = yield* T4Usage;
            const result = yield* Effect.result(usage.readUsage({ days: 7, fresh: true }));
            return {
              stateDir: config.stateDir,
              result,
            };
          }).pipe(Effect.provide(makeUsageServiceLayer(home)));

        // First boot: simulate migration failure by blocking t4-usage.sqlite.tmp with a directory.
        const first = yield* runBoot((dir) => {
          NodeFS.mkdirSync(dir, { recursive: true });
          NodeFS.writeFileSync(NodePath.join(dir, LEGACY_SCOPED_CACHE_FILE_NAME), jsonText, "utf8");
          NodeFS.mkdirSync(NodePath.join(dir, `${USAGE_DB_FILE_NAME}.tmp`));
        });
        expect(first.result._tag).toBe("Failure");
        expect(NodeFS.existsSync(NodePath.join(first.stateDir, USAGE_DB_FILE_NAME))).toBe(false);
        expect(
          NodeFS.existsSync(NodePath.join(first.stateDir, LEGACY_SCOPED_CACHE_FILE_NAME)),
        ).toBe(true);

        // Second healthy boot imports the saved history cleanly.
        const second = yield* runBoot((dir) => {
          NodeFS.rmSync(NodePath.join(dir, `${USAGE_DB_FILE_NAME}.tmp`), {
            recursive: true,
            force: true,
          });
        });
        expect(second.result._tag).toBe("Success");
        if (second.result._tag === "Success") {
          expect(totalTokens(second.result.success)).toBe(7_777);
        }
        expect(NodeFS.existsSync(NodePath.join(second.stateDir, USAGE_DB_FILE_NAME))).toBe(true);
        expect(
          NodeFS.existsSync(
            NodePath.join(second.stateDir, `${LEGACY_SCOPED_CACHE_FILE_NAME}.migrated`),
          ),
        ).toBe(true);
      }).pipe(
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true }))),
      );
    },
  );

  it.live(
    "skips reading unchanged Antigravity DBs on cold restart via t4-usage.sqlite fingerprints",
    () => {
      const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-agy-cold-"));
      return Effect.gen(function* () {
        const nowSec = Math.floor((yield* Clock.currentTimeMillis) / 1_000);
        let dbPath = "";

        const runWithSpanCount = <E>(
          action: (usage: T4Usage["Service"], stateDir: string) => Effect.Effect<number, E>,
        ) => {
          let readDbSpans = 0;
          const tracer = Tracer.make({
            span(options) {
              if (options.name === "readDatabase") readDbSpans += 1;
              return new Tracer.NativeSpan(options);
            },
          });
          return Effect.gen(function* () {
            yield* seedProject;
            const config = yield* ServerConfig.ServerConfig;
            const usage = yield* T4Usage;
            const tokens = yield* action(usage, config.stateDir);
            return { tokens, readDbSpans };
          }).pipe(Effect.provide(makeUsageServiceLayer(home)), Effect.withTracer(tracer));
        };

        // First boot: creates Antigravity DB and populates t4-usage.sqlite fingerprint.
        const boot1 = yield* runWithSpanCount((usage, stateDir) =>
          Effect.gen(function* () {
            const conv = NodePath.join(
              stateDir,
              "providers",
              "antigravity",
              "default",
              "antigravity-acp",
              "conversations",
            );
            NodeFS.mkdirSync(conv, { recursive: true });
            dbPath = NodePath.join(conv, "55555555-5555-4555-8555-555555555555.db");
            const db = new NodeSqlite.DatabaseSync(dbPath);
            try {
              db.exec(
                "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE gen_metadata (idx INTEGER, data BLOB); CREATE TABLE steps (idx INTEGER, metadata BLOB)",
              );
              db.prepare("INSERT INTO gen_metadata VALUES (?, ?)").run(
                0,
                encodeAntigravityGen("cold-r1", 3_000, nowSec - 600),
              );
            } finally {
              db.close();
            }
            return totalTokens(yield* usage.readUsage({ days: 7, fresh: true }));
          }),
        );
        expect(boot1.tokens).toBe(3_000);
        expect(boot1.readDbSpans).toBe(1);

        // Second fresh boot (empty RAM antigravityCache): unchanged DB is skipped completely.
        const boot2 = yield* runWithSpanCount((usage) =>
          Effect.map(usage.readUsage({ days: 7, fresh: true }), totalTokens),
        );
        expect(boot2.tokens).toBe(3_000);
        expect(boot2.readDbSpans).toBe(0);

        // Mutating the DB via WAL triggers a re-read of the changed DB on the next scan.
        const boot3 = yield* runWithSpanCount((usage) =>
          Effect.gen(function* () {
            const db = new NodeSqlite.DatabaseSync(dbPath);
            try {
              db.exec("PRAGMA wal_autocheckpoint=0");
              db.prepare("INSERT INTO gen_metadata VALUES (?, ?)").run(
                1,
                encodeAntigravityGen("cold-r2", 1_200, nowSec - 300),
              );
              return totalTokens(yield* usage.readUsage({ days: 7, fresh: true }));
            } finally {
              db.close();
            }
          }),
        );
        expect(boot3.tokens).toBe(4_200);
        expect(boot3.readDbSpans).toBe(1);
      }).pipe(
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true }))),
      );
    },
  );

  it.live(
    "ingestUsage persists remote records without clearing responseCache, respects fresh=true, and attributes remote Claude subagents + boxId fallbacks",
    () => {
      const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-ingest-"));
      return Effect.gen(function* () {
        yield* seedProject;
        const sql = yield* SqlClient.SqlClient;
        yield* sql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            created_at, updated_at, payload_json
          ) VALUES
            ('t-primary', 'p1', 'Primary Box Thread', 'claudeAgent', 'full-access', 'default',
             '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '{}'),
            ('t-secondary', 'p1', 'Attached Secondary Thread', 'claudeAgent', 'full-access', 'default',
             '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '{}')
        `;
        yield* sql`
          INSERT INTO orchestration_v2_projection_provider_threads (
            provider_thread_id, thread_id, provider, status, updated_at, payload_json
          ) VALUES
            ('pt-sec', 't-secondary', 'claudeAgent', 'idle', '2026-12-01T00:00:00Z',
             '{"nativeThreadRef":{"nativeId":"22222222-2222-4222-8222-222222222222"}}')
        `;
        const nowMs = yield* Clock.currentTimeMillis;
        const usage = yield* T4Usage;
        const initial = yield* usage.readUsage({ days: 7 });
        expect(totalTokens(initial)).toBe(0);

        const ingested = yield* usage.ingestUsage({
          sourceKey:
            "session-box:box-9:.claude/projects/-t3-worktrees-x/99999999-9999-4999-8999-999999999999/subagents/agent-a1.jsonl",
          provider: "claude",
          records: [
            {
              provider: "claude",
              timestampMs: nowMs - 60_000,
              model: "claude-opus-5-5",
              sessionId: "99999999-9999-4999-8999-999999999999",
              totals: {
                uncachedInputTokens: 4_200,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 300,
                reasoningTokens: 0,
              },
              reportedCostUsd: null,
              speed: "standard",
              dedupeKey: "remote-k1",
            },
          ],
        });
        expect(ingested.inserted).toBe(1);

        // Within RESPONSE_TTL_MS, un-fresh readUsage stays cached (NOT wiped or marked refreshing).
        const cachedRead = yield* usage.readUsage({ days: 7 });
        expect(cachedRead.cached).toBe(true);
        expect(cachedRead.refreshing).toBeUndefined();
        expect(totalTokens(cachedRead)).toBe(0);

        // Explicit fresh=true picks up ingested records; remote Claude subagent counts as native.
        const freshRead = yield* usage.readUsage({ days: 7, fresh: true });
        expect(freshRead.cached).toBe(false);
        expect(totalTokens(freshRead)).toBe(4_500);
        expect(freshRead.totals.nativeSubagentTokens).toBe(4_500);
        expect(freshRead.totals.mainTokens).toBe(0);

        // Subsequent un-fresh read serves the refreshed cached response.
        const cachedAfterFresh = yield* usage.readUsage({ days: 7 });
        expect(cachedAfterFresh.cached).toBe(true);
        expect(totalTokens(cachedAfterFresh)).toBe(4_500);

        // Delta append adds a secondary thread session on the same box.
        const delta = yield* usage.ingestUsage({
          sourceKey:
            "session-box:box-9:.claude/projects/-t3-worktrees-x/22222222-2222-4222-8222-222222222222.jsonl",
          provider: "claude",
          mode: "append",
          records: [
            {
              provider: "claude",
              timestampMs: nowMs - 30_000,
              model: "claude-opus-5-5",
              sessionId: "22222222-2222-4222-8222-222222222222",
              totals: {
                uncachedInputTokens: 1_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 500,
                reasoningTokens: 0,
              },
              reportedCostUsd: null,
              speed: "standard",
              dedupeKey: "remote-k2",
            },
          ],
        });
        expect(delta.inserted).toBe(1);
        const afterDelta = yield* usage.readUsage({ days: 7, fresh: true });
        expect(totalTokens(afterDelta)).toBe(6_000);
        expect(afterDelta.totals.nativeSubagentTokens).toBe(4_500);
        expect(afterDelta.totals.mainTokens).toBe(1_500);
        expect(afterDelta.projects.find((p) => p.id === "p1")?.totalTokens).toBe(1_500);
      }).pipe(
        Effect.provide(makeUsageServiceLayer(home)),
        Effect.ensuring(Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true }))),
      );
    },
  );

  it.live("attributes unmapped Session Box remote-ingest rows via T4Store.sessionBoxOwners", () => {
    const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-box-owner-"));
    const configLayer = ServerConfig.layerTest(home, NodePath.join(home, "base")).pipe(
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    );
    const fullLayer = usageLayer.pipe(
      Layer.provideMerge(
        Layer.mergeAll(
          T4Store.layer.pipe(Layer.provide(T4Sql.layer)),
          ServerSettings.layerTest(),
          Layer.succeed(
            HttpClient.HttpClient,
            HttpClient.make(() => Effect.die("T4Usage tests do not make outbound HTTP requests")),
          ),
        ),
      ),
      Layer.provideMerge(configLayer),
      Layer.provideMerge(SqlitePersistence.layerMemory),
      Layer.provideMerge(Layer.succeed(HostProcess.HomeDirectory, home)),
      Layer.provideMerge(Layer.succeed(HostProcess.Environment, {})),
    );
    return Effect.gen(function* () {
      // Seed real t4_session_boxes row in t4.sqlite so T4Store.sessionBoxOwners reads it live.
      yield* Effect.gen(function* () {
        const t4Sql = yield* SqlClient.SqlClient;
        yield* t4Sql`
          INSERT INTO t4_session_boxes (
            box_id, thread_id, project_id, worktree_path, pricing_mode, state,
            last_active_at, created_at, updated_at
          ) VALUES (
            'box-55', 't-box-owner', 'p1', '/t3/worktrees/box-55', 'spot-first', 'running',
            '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z', '2026-12-30T00:00:00Z'
          )
        `;
      }).pipe(Effect.provide(T4Sql.layer.pipe(Layer.provide(configLayer))));

      const report = yield* Effect.gen(function* () {
        const appSql = yield* SqlClient.SqlClient;
        yield* appSql`
          INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
          VALUES ('p1', 'usa-rs', '/srv/Code/usa-rs', '[]', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')
        `;
        yield* appSql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            created_at, updated_at, payload_json
          ) VALUES
            ('t-box-owner', 'p1', 'Box Owner Thread', 'codex', 'full-access', 'default',
             '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '{}'),
            ('t-attached', 'p1', 'Attached Secondary Thread', 'codex', 'full-access', 'default',
             '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z', '{}')
        `;
        yield* appSql`
          INSERT INTO orchestration_v2_projection_provider_threads (
            provider_thread_id, thread_id, provider, status, updated_at, payload_json
          ) VALUES
            ('pt-att', 't-attached', 'codex', 'idle', '2026-12-01T00:00:00Z',
             '{"nativeThreadRef":{"nativeId":"77777777-7777-4777-8777-777777777777"}}')
        `;
        const nowMs = yield* Clock.currentTimeMillis;
        const usage = yield* T4Usage;

        // Unmapped Codex rollout on box-55 -> attributes to t-box-owner / p1 via boxId fallback.
        yield* usage.ingestUsage({
          sourceKey:
            "session-box:box-55:.codex/sessions/2026/12/30/rollout-2026-12-30T10-00-00-88888888-8888-4888-8888-888888888888.jsonl",
          provider: "codex",
          records: [
            {
              provider: "codex",
              timestampMs: nowMs - 60_000,
              model: "gpt-6.3-astra",
              sessionId: "88888888-8888-4888-8888-888888888888",
              totals: {
                uncachedInputTokens: 5_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 500,
                reasoningTokens: 0,
              },
              reportedCostUsd: null,
              speed: "standard",
              dedupeKey: null,
            },
          ],
        });

        // Secondary attached thread on the same box with a known sessionId still attributes to t-attached.
        yield* usage.ingestUsage({
          sourceKey:
            "session-box:box-55:.codex/sessions/2026/12/30/rollout-2026-12-30T10-05-00-non-uuid-name.jsonl",
          provider: "codex",
          records: [
            {
              provider: "codex",
              timestampMs: nowMs - 30_000,
              model: "gpt-6.3-astra",
              sessionId: "77777777-7777-4777-8777-777777777777",
              totals: {
                uncachedInputTokens: 2_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 200,
                reasoningTokens: 0,
              },
              reportedCostUsd: null,
              speed: "standard",
              dedupeKey: null,
            },
          ],
        });

        // Unmapped remote Claude subagent on box-55 -> native subagent + attributed to t-box-owner / p1.
        yield* usage.ingestUsage({
          sourceKey:
            "session-box:box-55:.claude/projects/-t3-worktrees-x/88888888-8888-4888-8888-888888888888/subagents/agent-sub1.jsonl",
          provider: "claude",
          records: [
            {
              provider: "claude",
              timestampMs: nowMs - 15_000,
              model: "claude-opus-5-5",
              sessionId: "88888888-8888-4888-8888-888888888888",
              totals: {
                uncachedInputTokens: 3_000,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 300,
                reasoningTokens: 0,
              },
              reportedCostUsd: null,
              speed: "standard",
              dedupeKey: "sub-k1",
            },
          ],
        });

        return yield* usage.readUsage({ days: 7, fresh: true });
      }).pipe(Effect.provide(fullLayer));

      // Zero unassigned tokens; all 11,000 tokens attribute to p1 (usa-rs).
      expect(report.projects.find((p) => p.id === "(unassigned)")).toBeUndefined();
      expect(report.projects.find((p) => p.id === "p1")?.totalTokens).toBe(11_000);
      expect(report.totals.nativeSubagentTokens).toBe(3_300);
      expect(report.totals.mainTokens).toBe(7_700);
      const ownerRole = report.roles.find((r) => r.key === "owner");
      const byThread = new Map((ownerRole?.topThreads ?? []).map((t) => [t.id, t]));
      expect(byThread.get("t-box-owner")?.totalTokens).toBe(8_800);
      expect(byThread.get("t-attached")?.totalTokens).toBe(2_200);
    }).pipe(
      Effect.ensuring(Effect.sync(() => NodeFS.rmSync(home, { recursive: true, force: true }))),
    );
  });
});
