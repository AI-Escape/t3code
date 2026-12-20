#!/usr/bin/env node
// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers, effecttsgo/global-console, effecttsgo/global-date, effecttsgo/global-fetch, effecttsgo/global-random -- standalone load generator script.
/**
 * t4 fork (AI-176): one T3 server on a fresh `VACUUM INTO` copy of a real database, polled like
 * t4's dashboard, with N replay sessions; per stage, main-thread CPU, read latency and a profile.
 * Restore the copy before each run (the server resumes the last run's sessions); no network.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";

const { values: args } = NodeUtil.parseArgs({
  options: {
    "base-dir": { type: "string" },
    sessions: { type: "string", default: "0,10,20" },
    window: { type: "string", default: "120" },
    settle: { type: "string", default: "60" },
    warmup: { type: "string", default: "30" },
    "overview-ms": { type: "string", default: "5000" },
    model: { type: "string", default: "bench-stream" },
    "profile-dir": { type: "string" },
    out: { type: "string" },
    port: { type: "string", default: "13773" },
    costs: { type: "boolean", default: false },
    // Seconds a session idles between turns (randomized +-50%), to match production's event rate.
    think: { type: "string", default: "0" },
    "cost-calls": { type: "string", default: "6" },
  },
});

const baseDir = NodePath.resolve(args["base-dir"] ?? fail("--base-dir is required"));
const stages = (args.sessions ?? "0").split(",").map(Number);
const windowSec = Number(args.window);
const settleSec = Number(args.settle);
const warmupSec = Number(args.warmup);
const overviewMs = Number(args["overview-ms"]);
const port = Number(args.port);
const origin = `http://127.0.0.1:${port}`;
const serverDir = NodePath.resolve(import.meta.dirname, "..");
const workDir = NodePath.join(baseDir, "..", "work");
const project = NodePath.join(workDir, "project");
const home = NodePath.join(workDir, "home");
const CLK_TCK = 100;

function fail(message: string): never {
  console.error(message);
  process.exit(2);
}
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const log = (message: string) => console.error(`[t4-load ${new Date().toISOString()}] ${message}`);

NodeFS.mkdirSync(home, { recursive: true });
if (!NodeFS.existsSync(NodePath.join(project, ".git"))) {
  NodeFS.mkdirSync(project, { recursive: true });
  NodeFS.writeFileSync(NodePath.join(project, "README.md"), "# load\n");
  for (const gitArgs of [
    ["init", "-q", "-b", "main"],
    ["add", "."],
    ["-c", "user.email=load@t3.codes", "-c", "user.name=load", "commit", "-qm", "init"],
  ]) {
    NodeChildProcess.execFileSync("git", gitArgs, { cwd: project });
  }
}
const settingsPath = NodePath.join(baseDir, "userdata/settings.json");
const settings = NodeFS.existsSync(settingsPath)
  ? (JSON.parse(NodeFS.readFileSync(settingsPath, "utf8")) as Record<string, unknown>)
  : {};
NodeFS.writeFileSync(
  settingsPath,
  JSON.stringify({
    ...settings,
    providerInstances: {
      ...(settings.providerInstances as Record<string, unknown> | undefined),
      devReplay: {
        displayName: "Replay (dev)",
        driver: "acpRegistry",
        config: {
          source: "local",
          commandPath: process.execPath,
          commandArgs: [NodePath.join(serverDir, "scripts/dev-replay-agent.ts")],
        },
      },
    },
  }),
);

const env = {
  ...process.env,
  HOME: home,
  T3CODE_DEV_SEED: "0",
  T3CODE_HOME: undefined,
} as NodeJS.ProcessEnv;

const cli = (cliArgs: ReadonlyArray<string>) =>
  NodeChildProcess.execFileSync(
    process.execPath,
    ["src/bin.ts", ...cliArgs, "--base-dir", baseDir],
    {
      cwd: serverDir,
      env,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "pipe"],
    },
  );

const execFileAsync = NodeUtil.promisify(NodeChildProcess.execFile);
const cliAsync = async (cliArgs: ReadonlyArray<string>) =>
  (
    await execFileAsync(process.execPath, ["src/bin.ts", ...cliArgs, "--base-dir", baseDir], {
      cwd: serverDir,
      env,
      encoding: "utf8",
    })
  ).stdout;

log(`starting the server on ${baseDir}`);
const server = NodeChildProcess.spawn(
  process.execPath,
  [
    "--inspect=127.0.0.1:9229",
    "src/bin.ts",
    "serve",
    "--base-dir",
    baseDir,
    "--port",
    `${port}`,
    "--host",
    "127.0.0.1",
    project,
  ],
  { cwd: serverDir, env, stdio: ["ignore", "ignore", "pipe"] },
);
let serverStderr = "";
server.stderr.on("data", (chunk: Buffer) => {
  serverStderr = (serverStderr + chunk.toString()).slice(-20_000);
});
const pid = server.pid!;
const stop = () => {
  try {
    server.kill("SIGTERM");
  } catch {}
};
process.on("exit", stop);
process.on("SIGINT", () => process.exit(130));
process.on("SIGTERM", () => process.exit(143));

const started = performance.now();
for (;;) {
  if (server.exitCode !== null) fail(`server exited ${server.exitCode}:\n${serverStderr}`);
  const up = await fetch(`${origin}/`, { signal: AbortSignal.timeout(2_000) }).then(
    () => true,
    () => false,
  );
  if (up && NodeFS.existsSync(NodePath.join(baseDir, "userdata/server-runtime.json"))) break;
  await sleep(500);
}
log(`server answering after ${((performance.now() - started) / 1000).toFixed(0)} s`);
const token = cli(["auth", "session", "issue", "--token-only"]).trim();
try {
  cli(["project", "add", project]);
} catch {}

const cpuOf = (statPath: string) => {
  const fields = NodeFS.readFileSync(statPath, "utf8").split(") ")[1]!.split(" ");
  return (Number(fields[11]) + Number(fields[12])) / CLK_TCK;
};
const mainCpu = () => cpuOf(`/proc/${pid}/task/${pid}/stat`);
const processCpu = () => cpuOf(`/proc/${pid}/stat`);
/** Seconds the main thread spent waiting for a CPU while runnable. */
const mainWait = () =>
  Number(NodeFS.readFileSync(`/proc/${pid}/task/${pid}/schedstat`, "utf8").split(" ")[1]) / 1e9;
const rssMB = () => {
  const line = NodeFS.readFileSync(`/proc/${pid}/status`, "utf8").match(/VmRSS:\s+(\d+)/);
  return line ? Math.round(Number(line[1]) / 1024) : 0;
};

const latencies = new Map<string, number[]>();
const record = (name: string, ms: number) => {
  let list = latencies.get(name);
  if (!list) latencies.set(name, (list = []));
  list.push(ms);
};
const quantile = (values: ReadonlyArray<number>, q: number) => {
  if (values.length === 0) return null;
  const sorted = values.toSorted((a, b) => a - b);
  return Math.round(sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!);
};

const t3 = async (path: string, init: RequestInit = {}) => {
  const t0 = performance.now();
  const response = await fetch(`${origin}${path}`, {
    ...init,
    headers: {
      authorization: `Bearer ${token}`,
      "content-type": "application/json",
      "x-t3-orchestration-protocol": "2",
      ...init.headers,
    },
    signal: AbortSignal.timeout(60_000),
  });
  const body = await response.text();
  const name = path.replace(/\?.*/, "").replace(/threads\/[^/]+\//, "threads/:id/");
  record(name, performance.now() - t0);
  if (!response.ok) throw new Error(`${path}: ${response.status} ${body.slice(0, 200)}`);
  return { body, bytes: body.length, json: () => JSON.parse(body) };
};

type ShellThread = {
  readonly id: string;
  readonly status: string;
  readonly activeRunId: string | null;
  readonly pendingRuntimeRequest: unknown;
};
let lastShell: ReadonlyArray<ShellThread> = [];
let shellBytes = 0;
const questionsRead = new Set<string>();
let running = true;
let dashboardOn = true;

// t4's dashboard (AI-175): one overview read in flight per client, every `overviewMs` at most.
const dashboard = (async () => {
  while (running) {
    if (!dashboardOn) {
      await sleep(200);
      continue;
    }
    const t0 = performance.now();
    try {
      const [, shell, , pending] = await Promise.all([
        t3("/.well-known/t3/environment"),
        t3("/api/orchestration/shell"),
        t3("/api/t4/state?threads=0"),
        t3("/api/t4/pending"),
      ]);
      shellBytes = shell.bytes;
      lastShell = (shell.json() as { threads: ReadonlyArray<ShellThread> }).threads;
      const approvals = (pending.json() as { pending?: ReadonlyArray<Record<string, unknown>> })
        .pending;
      for (const row of approvals ?? []) {
        const threadId = String(row.threadId ?? "");
        const requestId = String(row.requestId ?? "");
        const key = `${threadId}/${requestId}`;
        if (!threadId || questionsRead.has(key)) continue;
        questionsRead.add(key);
        await t3(
          `/api/t4/threads/${encodeURIComponent(threadId)}/question?requestId=${encodeURIComponent(requestId)}`,
        ).catch(() => undefined);
      }
    } catch (error) {
      record("overview-error", 0);
      log(`overview failed: ${(error as Error).message}`);
    }
    record("overview", performance.now() - t0);
    await sleep(Math.max(0, overviewMs - (performance.now() - t0)));
  }
})();

// Event-loop lag as a client sees it: a cheap read once a second.
const ping = (async () => {
  while (running) {
    if (!dashboardOn) {
      await sleep(200);
      continue;
    }
    await t3("/.well-known/t3/environment").catch(() => undefined);
    await sleep(1_000);
  }
})();

const sessions: string[] = [];
const startSession = async (index: number) => {
  const out = await cliAsync([
    "thread",
    "start",
    "--provider",
    "devReplay",
    "--model",
    args.model!,
    "--title",
    `load ${index}`,
    "--json",
    project,
    `load session ${index}: stream a long answer`,
  ]);
  const parsed = JSON.parse(out) as { threadId?: string; thread?: { id?: string }; id?: string };
  const id = parsed.threadId ?? parsed.thread?.id ?? parsed.id;
  if (!id) throw new Error(`no thread id in: ${out.slice(0, 300)}`);
  sessions.push(id);
};
let turnsSent = 0;
const lastSent = new Map<string, number>();
const idleSince = new Map<string, number>();
const thinkMs = Number(args.think) * 1000;
// Keeps each session working: an idle one gets its next turn.
const keepWorking = (async () => {
  while (running) {
    await sleep(5_000);
    const byId = new Map(lastShell.map((thread) => [thread.id, thread]));
    for (const id of sessions) {
      const thread = byId.get(id);
      if (!thread || thread.activeRunId !== null) {
        idleSince.delete(id);
        continue;
      }
      if (thread.status === "running" || thread.status === "starting") continue;
      if (!idleSince.has(id))
        idleSince.set(id, performance.now() + thinkMs * (0.5 + Math.random()));
      if (performance.now() < idleSince.get(id)!) continue;
      idleSince.delete(id);
      if (performance.now() - (lastSent.get(id) ?? -Infinity) < 30_000) continue;
      lastSent.set(id, performance.now());
      cliAsync(["thread", "send", id, "next turn: keep streaming"]).then(
        () => (turnsSent += 1),
        (error: Error) => log(`send to ${id} failed: ${error.message.slice(0, 200)}`),
      );
    }
  }
})();

const cdp = async () => {
  const targets = (await (await fetch("http://127.0.0.1:9229/json/list")).json()) as Array<{
    webSocketDebuggerUrl: string;
  }>;
  const socket = new WebSocket(targets[0]!.webSocketDebuggerUrl);
  await new Promise((resolve, reject) => {
    socket.onopen = resolve;
    socket.onerror = reject;
  });
  let nextId = 1;
  const waiting = new Map<number, (result: unknown) => void>();
  socket.onmessage = (event) => {
    const message = JSON.parse(String(event.data)) as { id?: number; result?: unknown };
    if (message.id !== undefined) waiting.get(message.id)?.(message.result);
  };
  const send = (method: string, params: Record<string, unknown> = {}) =>
    new Promise<any>((resolve) => {
      const id = nextId++;
      waiting.set(id, resolve);
      socket.send(JSON.stringify({ id, method, params }));
    });
  return { send, close: () => socket.close() };
};

type ProfileNode = {
  id: number;
  callFrame: { functionName: string; url: string; lineNumber: number };
  hitCount?: number;
  children?: number[];
};
const summarizeProfile = (profile: {
  nodes: ProfileNode[];
  startTime: number;
  endTime: number;
  samples: number[];
}) => {
  const total = profile.samples.length;
  const msPerSample = (profile.endTime - profile.startTime) / 1000 / Math.max(1, total);
  const byFile = new Map<string, number>();
  const byFunction = new Map<string, number>();
  for (const node of profile.nodes) {
    const hits = node.hitCount ?? 0;
    if (hits === 0) continue;
    const url = node.callFrame.url.replace(/^file:\/\//, "");
    const file =
      url === ""
        ? `(${node.callFrame.functionName || "native"})`
        : url.includes("/node_modules/")
          ? `npm:${url
              .split("/node_modules/")
              .at(-1)!
              .split("/")
              .slice(0, url.includes("/node_modules/@") ? 2 : 1)
              .join("/")}`
          : url.replace(/^.*\/apps\/server\//, "").replace(/^.*\/packages\//, "packages/");
    byFile.set(file, (byFile.get(file) ?? 0) + hits);
    const fn = `${node.callFrame.functionName || "(anonymous)"} ${file}:${node.callFrame.lineNumber + 1}`;
    byFunction.set(fn, (byFunction.get(fn) ?? 0) + hits);
  }
  const top = (map: Map<string, number>, n: number) =>
    [...map.entries()]
      .toSorted((a, b) => b[1] - a[1])
      .slice(0, n)
      .map(([name, hits]) => ({
        name,
        pct: Math.round((hits / total) * 1000) / 10,
        ms: Math.round(hits * msPerSample),
      }));
  return { samples: total, byFile: top(byFile, 40), byFunction: top(byFunction, 60) };
};

const traceFile = NodePath.join(baseDir, "userdata/logs/server.trace.ndjson");
const traceSpans = (sinceMs: number, untilMs: number) => {
  const byName = new Map<string, { count: number; totalMs: number }>();
  let bytes = 0;
  for (const file of [traceFile, `${traceFile}.1`]) {
    if (!NodeFS.existsSync(file)) continue;
    for (const line of NodeFS.readFileSync(file, "utf8").split("\n")) {
      if (!line) continue;
      let span: {
        name?: string;
        startTimeUnixNano?: string;
        endTimeUnixNano?: string;
        durationMs?: number;
      };
      try {
        span = JSON.parse(line);
      } catch {
        continue;
      }
      const end = Number(span.endTimeUnixNano ?? 0) / 1e6;
      if (end < sinceMs || end > untilMs) continue;
      bytes += line.length + 1;
      const name = span.name ?? "?";
      const entry = byName.get(name) ?? { count: 0, totalMs: 0 };
      entry.count += 1;
      entry.totalMs +=
        span.durationMs ?? (Number(span.endTimeUnixNano) - Number(span.startTimeUnixNano)) / 1e6;
      byName.set(name, entry);
    }
  }
  return {
    bytesPerMin: Math.round(bytes / ((untilMs - sinceMs) / 60_000) / 1024),
    top: [...byName.entries()]
      .toSorted((a, b) => b[1].count - a[1].count)
      .slice(0, 40)
      .map(([name, { count, totalMs }]) => ({ name, count, avgMs: Math.round(totalMs / count) })),
  };
};

log(`settling ${settleSec} s (startup recovery and sweeps)`);
await sleep(settleSec * 1_000);

// Main-thread CPU per call of each hot read, on a server doing nothing else.
const costs: Record<string, unknown> = {};
if (args.costs) {
  dashboardOn = false;
  await sleep(10_000);
  const idleWindow = 30;
  const idle0 = mainCpu();
  await sleep(idleWindow * 1_000);
  const idleRate = (mainCpu() - idle0) / idleWindow;
  costs.idleMainCpuPct = Math.round(idleRate * 1000) / 10;
  const pending = (await t3("/api/t4/pending")).json() as {
    pending?: ReadonlyArray<Record<string, unknown>>;
  };
  const asking = pending.pending?.[0];
  const someThread = lastShell[0]?.id ?? "";
  const calls = Number(args["cost-calls"]);
  const probes: Array<[string, () => Promise<unknown>]> = [
    ["GET /api/orchestration/shell", () => t3("/api/orchestration/shell")],
    ["GET /api/t4/state?threads=0", () => t3("/api/t4/state?threads=0")],
    ["GET /api/t4/state (world + facts)", () => t3("/api/t4/state")],
    ["GET /api/t4/pending", () => t3("/api/t4/pending")],
    ["GET /api/t4/archived", () => t3("/api/t4/archived")],
    ["GET /api/t4/roles", () => t3("/api/t4/roles")],
    [
      "GET /api/t4/threads/:id/context (world)",
      () => t3(`/api/t4/threads/${encodeURIComponent(someThread)}/context`),
    ],
    ...(asking
      ? ([
          [
            "GET /api/t4/threads/:id/question",
            () =>
              t3(
                `/api/t4/threads/${encodeURIComponent(String(asking.threadId))}/question?requestId=${encodeURIComponent(String(asking.requestId))}`,
              ),
          ],
        ] as Array<[string, () => Promise<unknown>]>)
      : []),
  ];
  for (const [name, call] of probes) {
    await call().catch(() => undefined);
    // The idle rate right before each probe: background sweeps come in bursts.
    const i0 = mainCpu();
    await sleep(15_000);
    const idleRate = (mainCpu() - i0) / 15;
    const c0 = mainCpu();
    const t0 = performance.now();
    let failed = 0;
    for (let i = 0; i < calls; i++) await call().catch(() => (failed += 1));
    const wall = (performance.now() - t0) / 1000;
    const cpu = mainCpu() - c0 - idleRate * wall;
    costs[name] = {
      idleMainCpuPct: Math.round(idleRate * 1000) / 10,
      mainCpuMsPerCall: Math.round((cpu / calls) * 1000),
      wallMsPerCall: Math.round((wall / calls) * 1000),
      failed,
    };
    log(`cost ${name}: ${JSON.stringify(costs[name])}`);
  }
  dashboardOn = true;
}

const results: Array<Record<string, unknown>> = [];
for (const target of stages) {
  if (server.exitCode !== null || server.signalCode !== null) {
    log(`server gone (${server.exitCode ?? server.signalCode}); stopping`);
    break;
  }
  let startFailures = 0;
  while (sessions.length < target && startFailures < 3) {
    const batch = Array.from(
      { length: Math.min(4, target - sessions.length) },
      (_, offset) => sessions.length + offset,
    );
    const outcomes = await Promise.allSettled(batch.map((index) => startSession(index)));
    for (const outcome of outcomes) {
      if (outcome.status === "rejected") {
        startFailures += 1;
        log(`session start failed: ${String(outcome.reason).slice(0, 300)}`);
      }
    }
  }
  log(`stage ${target}: ${sessions.length} sessions; warming ${warmupSec} s`);
  await sleep(warmupSec * 1_000);
  latencies.clear();
  const turnsBefore = turnsSent;
  const profiler = args["profile-dir"] ? await cdp() : null;
  if (profiler) {
    await profiler.send("Profiler.enable");
    await profiler.send("Profiler.setSamplingInterval", { interval: 1000 });
    await profiler.send("Profiler.start");
  }
  const wallStart = Date.now();
  const main0 = mainCpu();
  const wait0 = mainWait();
  const proc0 = processCpu();
  let rssPeak = rssMB();
  const runningSamples: number[] = [];
  const t0 = performance.now();
  while (performance.now() - t0 < windowSec * 1_000) {
    await sleep(5_000);
    rssPeak = Math.max(rssPeak, rssMB());
    const ids = new Set(sessions);
    runningSamples.push(
      lastShell.filter((thread) => ids.has(thread.id) && thread.activeRunId !== null).length,
    );
  }
  const elapsed = (performance.now() - t0) / 1000;
  const mainPct = ((mainCpu() - main0) / elapsed) * 100;
  const procPct = ((processCpu() - proc0) / elapsed) * 100;
  const waitPct = ((mainWait() - wait0) / elapsed) * 100;
  let profileSummary: unknown = null;
  if (profiler && args["profile-dir"]) {
    const { profile } = await profiler.send("Profiler.stop");
    profiler.close();
    NodeFS.mkdirSync(args["profile-dir"], { recursive: true });
    NodeFS.writeFileSync(
      NodePath.join(args["profile-dir"], `stage-${target}.cpuprofile`),
      JSON.stringify(profile),
    );
    profileSummary = summarizeProfile(profile);
  }
  const reads = Object.fromEntries(
    [...latencies.entries()].map(([name, values]) => [
      name,
      {
        n: values.length,
        p50: quantile(values, 0.5),
        p95: quantile(values, 0.95),
        max: quantile(values, 1),
      },
    ]),
  );
  const result = {
    sessions: sessions.length,
    runningAvg:
      Math.round(
        (runningSamples.reduce((a, b) => a + b, 0) / Math.max(1, runningSamples.length)) * 10,
      ) / 10,
    turnsStarted: turnsSent - turnsBefore,
    windowSec: Math.round(elapsed),
    mainThreadCpuPct: Math.round(mainPct),
    mainThreadWaitPct: Math.round(waitPct),
    processCpuPct: Math.round(procPct),
    rssPeakMB: rssPeak,
    shellKB: Math.round(shellBytes / 1024),
    activeThreads: lastShell.length,
    reads,
    trace: traceSpans(wallStart, Date.now()),
    profile: profileSummary,
  };
  results.push(result);
  if (args.out)
    NodeFS.writeFileSync(args.out, JSON.stringify({ baseDir, costs, stages: results }, null, 1));
  log(
    `stage ${target}: main ${result.mainThreadCpuPct}% (waited ${result.mainThreadWaitPct}%) process ${result.processCpuPct}% running ${result.runningAvg} rss ${rssPeak} MB shell p95 ${(reads["/api/orchestration/shell"] as { p95: number } | undefined)?.p95} ms ping p95 ${(reads["/.well-known/t3/environment"] as { p95: number } | undefined)?.p95} ms`,
  );
}

running = false;
const output = JSON.stringify(
  { baseDir, overviewMs, model: args.model, costs, stages: results },
  null,
  1,
);
if (args.out) NodeFS.writeFileSync(args.out, output);
console.log(output);
void dashboard;
void ping;
void keepWorking;
process.exit(0);
