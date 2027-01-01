// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & files for home folder copy tests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, beforeEach, describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import { useLauncher } from "../launchProcess.testkit.ts";
import type { SessionBoxTarget } from "./RemoteProcessTransport.ts";
import {
  startMockSessionAgent,
  type StartedMockSessionAgent,
} from "./SessionBoxMockAgent.testkit.ts";
import { findArtifactLinks } from "./sessionBoxArtifactLinks.ts";
import { copyForRequest, inFileTurn, replaceFile } from "./sessionBoxFileWrites.ts";
import {
  ARTIFACTS_FOLDER,
  type CopyLimits,
  collectSafeFiles,
  pullHomeFolders,
  pullLinkedArtifacts,
  restoreArtifactFiles,
  restorePrivateFiles,
} from "./sessionBoxHomeFolders.ts";

const MTIME_MS = Date.parse("2026-12-31T12:00:00.000Z");
const MIB = 1024 * 1024;

describe("~/private and ~/artifacts copies between a Session Box and mserv (AI-818, AI-819)", () => {
  const { startedHere } = useLauncher();

  let tmp = "";
  let homeDir = "";
  let agent: StartedMockSessionAgent;
  let target: SessionBoxTarget;

  beforeEach(async () => {
    tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-private-files-"));
    homeDir = NodePath.join(tmp, "home");
    const pair = NodeCrypto.generateKeyPairSync("ed25519");
    agent = await startMockSessionAgent({
      boxId: "box-818",
      client: "usa-rs",
      publicKey: pair.publicKey,
      fsRoot: NodePath.join(tmp, "box"),
      initialBootstrapped: true,
    });
    target = {
      boxId: "box-818",
      client: "usa-rs",
      privateIp: null,
      directEndpoint: agent.url,
      relayProxyUrl: null,
      privateKey: pair.privateKey,
    };
  });

  afterEach(async () => {
    await agent.close();
    NodeFS.rmSync(tmp, { recursive: true, force: true });
  });

  const pullBoth = (limits: Partial<CopyLimits> = {}) =>
    pullHomeFolders({ target, homeDir, noProgressMs: 20_000, maxMs: 60_000, ...limits });
  const pull = async (limits?: Partial<CopyLimits>) => {
    const { ok, folders } = await pullBoth(limits);
    return { ok, pulled: folders.reduce((total, folder) => total + folder.pulled, 0) };
  };
  const onMserv = (rel: string) => NodePath.join(homeDir, "private", rel);
  const artifact = (rel: string) => NodePath.join(homeDir, "artifacts", rel);
  const boxArtifact = (rel: string) => NodePath.join(tmp, "box/home/max/artifacts", rel);
  const writeArtifact = (rel: string, content: Buffer | string, mtimeMs: number) => {
    NodeFS.mkdirSync(NodePath.dirname(artifact(rel)), { recursive: true });
    NodeFS.writeFileSync(artifact(rel), content);
    NodeFS.utimesSync(artifact(rel), mtimeMs / 1000, mtimeMs / 1000);
  };

  it("copies a folder of 3,000 files in one try and reads nothing again the next time", async () => {
    for (let i = 0; i < 3_000; i += 1) {
      agent.writePrivateFile(`USA-6331/replay/${i % 40}/${i}.json`, `{"n":${i}}`, {
        mtimeMs: MTIME_MS,
      });
    }
    expect(await pull()).toEqual({ ok: true, pulled: 3_000 });
    expect(NodeFS.readFileSync(onMserv("USA-6331/replay/39/2999.json"), "utf8")).toBe('{"n":2999}');

    const reads = agent.state.fsReadCalls.length;
    expect(await pull()).toEqual({ ok: true, pulled: 0 });
    expect(agent.state.fsReadCalls.length).toBe(reads);
  });

  it("carries on with a large file where the last try stopped", async () => {
    const trace = NodeCrypto.randomBytes(30 * MIB);
    agent.writePrivateFile("USA-6373/trace.json", trace, { mode: 0o644, mtimeMs: MTIME_MS });
    const cutShort = await pull({ shouldYield: () => agent.state.fsReadCalls.length >= 3 });
    expect(cutShort.ok).toBe(false);
    expect(NodeFS.existsSync(onMserv("USA-6373/trace.json"))).toBe(false);
    const part = NodeFS.readdirSync(onMserv("USA-6373"))[0]!;
    expect(part).toContain(".t4-part-");
    const kept = NodeFS.statSync(onMserv(`USA-6373/${part}`)).size;
    expect(kept).toBe(12 * MIB);

    agent.state.fsReadCalls.length = 0;
    expect(await pull()).toEqual({ ok: true, pulled: 1 });
    expect(agent.state.fsReadCalls.length).toBe(Math.ceil((trace.byteLength - kept) / (4 * MIB)));
    expect(NodeFS.readFileSync(onMserv("USA-6373/trace.json")).equals(trace)).toBe(true);
    expect(NodeFS.readdirSync(onMserv("USA-6373"))).toEqual(["trace.json"]);
    const copied = NodeFS.statSync(onMserv("USA-6373/trace.json"));
    expect(copied.mode & 0o777).toBe(0o600);
    expect(Math.trunc(copied.mtimeMs)).toBe(MTIME_MS);
  });

  it("starts over when the large file changed since the last try", async () => {
    agent.writePrivateFile("USA-1/big.bin", Buffer.alloc(20 * MIB, 1), { mtimeMs: MTIME_MS });
    agent.state.fsReadDelayMs = 60;
    expect((await pull({ maxMs: 250 })).ok).toBe(false);
    agent.state.fsReadDelayMs = 0;
    const changed = Buffer.alloc(20 * MIB, 2);
    agent.writePrivateFile("USA-1/big.bin", changed, { mtimeMs: MTIME_MS + 60_000 });
    expect(await pull()).toEqual({ ok: true, pulled: 1 });
    expect(NodeFS.readFileSync(onMserv("USA-1/big.bin")).equals(changed)).toBe(true);
    expect(NodeFS.readdirSync(onMserv("USA-1"))).toEqual(["big.bin"]);
  });

  it("copies the rest when one file cannot be read, and still says it is not done", async () => {
    agent.writePrivateFile("USA-1/bad.json", "bad", { mtimeMs: MTIME_MS });
    agent.writePrivateFile("USA-1/good.json", "good", { mtimeMs: MTIME_MS });
    agent.state.failFsReadPaths.add("/home/max/private/USA-1/bad.json");
    const result = await pull();
    expect(result.ok).toBe(false);
    expect(result.pulled).toBe(1);
    expect(NodeFS.readFileSync(onMserv("USA-1/good.json"), "utf8")).toBe("good");
  });

  it("is not done when a folder cannot be listed", async () => {
    agent.writePrivateFile("USA-1/sub/a.json", "a", { mtimeMs: MTIME_MS });
    agent.state.failFsListPaths.add("/home/max/private/USA-1/sub");
    expect((await pull()).ok).toBe(false);
  });

  it("restores only what the box lacks or has older, and keeps a newer file on the box", async () => {
    const write = (rel: string, text: string, mtimeMs: number) => {
      NodeFS.mkdirSync(NodePath.dirname(onMserv(rel)), { recursive: true, mode: 0o755 });
      NodeFS.writeFileSync(onMserv(rel), text, { mode: 0o644 });
      NodeFS.utimesSync(onMserv(rel), mtimeMs / 1000, mtimeMs / 1000);
    };
    write("USA-1/missing.bin", "from mserv", MTIME_MS);
    write("USA-1/older-on-box.bin", "from mserv", MTIME_MS);
    write("USA-1/newer-on-box.bin", "from mserv", MTIME_MS);
    write("USA-1/same.bin", "from mserv", MTIME_MS);
    agent.writePrivateFile("USA-1/older-on-box.bin", "box", { mtimeMs: MTIME_MS - 60_000 });
    agent.writePrivateFile("USA-1/newer-on-box.bin", "box", { mtimeMs: MTIME_MS + 60_000 });
    agent.writePrivateFile("USA-1/same.bin", "from mserv", { mtimeMs: MTIME_MS });

    const relPaths = ["missing", "older-on-box", "newer-on-box", "same"].map(
      (name) => `USA-1/${name}.bin`,
    );
    expect(await restorePrivateFiles({ target, homeDir, relPaths })).toEqual({
      sent: 2,
      noRoom: 0,
    });
    expect(startedHere("t4-private-restore-")).toEqual([]);
    const boxDir = NodePath.join(tmp, "box/home/max/private");
    const onBox = (name: string) =>
      NodeFS.readFileSync(NodePath.join(boxDir, "USA-1", name), "utf8");
    expect(onBox("missing.bin")).toBe("from mserv");
    expect(onBox("older-on-box.bin")).toBe("from mserv");
    expect(onBox("newer-on-box.bin")).toBe("box");
    expect(NodeFS.statSync(NodePath.join(boxDir, "USA-1/missing.bin")).mode & 0o777).toBe(0o600);
    expect(NodeFS.readdirSync(boxDir)).toEqual(["USA-1"]);
  });

  it("keeps every ~/artifacts file whatever its size, readable for /dl/, and never moves a credential", async () => {
    // USA-6459: 238 MB that the box never sent, beside a file it did send with an arrival time.
    const titles = NodeCrypto.randomBytes(17 * MIB);
    agent.writeArtifactFile("USA-6459/check/titles.jsonl", titles, { mtimeMs: MTIME_MS });
    agent.writeArtifactFile("USA-6459/notes.md", "sent", { mtimeMs: MTIME_MS });
    agent.writeArtifactFile("USA-6459/password.liquid", Buffer.alloc(17 * MIB));
    agent.writeArtifactFile("USA-6459/.cache/a/b.bin", "x");
    agent.writePrivateFile("USA-6459/working.json", "{}", { mtimeMs: MTIME_MS });
    expect(agent.syncArtifacts(homeDir)).toContain("USA-6459/notes.md");

    const first = await pullBoth();
    expect(first.ok).toBe(true);
    expect(first.folders.map(({ folder, pulled }) => [folder, pulled])).toEqual([
      ["private", 1],
      ["artifacts", 1],
    ]);
    expect(first.folders[1]!.leftOut.names.toSorted()).toEqual([
      "USA-6459/.cache/",
      "USA-6459/password.liquid",
    ]);
    const copied = NodeFS.statSync(artifact("USA-6459/check/titles.jsonl"));
    expect(NodeFS.readFileSync(artifact("USA-6459/check/titles.jsonl")).equals(titles)).toBe(true);
    expect(copied.mode & 0o777).toBe(0o644);
    expect(Math.trunc(copied.mtimeMs)).toBe(MTIME_MS);
    expect(NodeFS.statSync(artifact("USA-6459/check")).mode & 0o777).toBe(0o755);

    agent.state.fsReadCalls.length = 0;
    expect(await pull()).toEqual({ ok: true, pulled: 0 });
    expect(agent.state.fsReadCalls).toEqual([]);
  });

  it("decides by size and time which ~/artifacts version stays", async () => {
    const later = MTIME_MS + 3_600_000;
    const large = (fill: number, mib = 17) => Buffer.alloc(mib * MIB, fill);
    // USA-6269: an early copy arrived empty or half done, and the finished file kept its old date.
    agent.writeArtifactFile("A-1/empty-early.json", large(1), { mtimeMs: MTIME_MS });
    writeArtifact("A-1/empty-early.json", "", later);
    agent.writeArtifactFile("A-1/partial-early.json", large(2), { mtimeMs: MTIME_MS });
    writeArtifact("A-1/partial-early.json", "partial", later);
    agent.writeArtifactFile("A-1/small.md", "box", { mtimeMs: MTIME_MS });
    writeArtifact("A-1/small.md", "written on mserv", later);
    agent.writeArtifactFile("A-1/both-large.bin", large(3), { mtimeMs: MTIME_MS });
    writeArtifact("A-1/both-large.bin", large(4, 18), later);
    agent.writeArtifactFile("A-1/newer-on-box.bin", large(5), { mtimeMs: later });
    writeArtifact("A-1/newer-on-box.bin", large(6, 18), MTIME_MS);

    const { ok, folders } = await pullBoth();
    expect(ok).toBe(true);
    expect(folders[1]!.pulled).toBe(3);
    expect(NodeFS.readFileSync(artifact("A-1/empty-early.json")).equals(large(1))).toBe(true);
    expect(NodeFS.readFileSync(artifact("A-1/partial-early.json")).equals(large(2))).toBe(true);
    const beside = "partial-early.mserv-20261231T130000.json";
    expect(NodeFS.readFileSync(artifact(`A-1/${beside}`), "utf8")).toBe("partial");
    expect(NodeFS.readFileSync(artifact("A-1/small.md"), "utf8")).toBe("written on mserv");
    expect(NodeFS.statSync(artifact("A-1/both-large.bin")).size).toBe(18 * MIB);
    expect(NodeFS.readFileSync(artifact("A-1/newer-on-box.bin")).equals(large(5))).toBe(true);
    expect(NodeFS.readdirSync(artifact("A-1"))).toHaveLength(6);
    expect(folders[1]!.mservKept.names.toSorted()).toEqual(["A-1/both-large.bin", "A-1/small.md"]);
    expect(folders[1]!.replaced.names).toEqual(["A-1/empty-early.json"]);
    expect(folders[1]!.movedAside.names).toEqual([`A-1/partial-early.json -> ${beside}`]);

    expect(await pull()).toEqual({ ok: true, pulled: 0 });
  });

  it("writes through a link that stays inside ~/artifacts and never through or over any other", async () => {
    NodeFS.mkdirSync(artifact("real"), { recursive: true, mode: 0o775 });
    NodeFS.chmodSync(artifact("real"), 0o775);
    NodeFS.mkdirSync(NodePath.join(tmp, "elsewhere"));
    NodeFS.symlinkSync("real", artifact("inside"));
    NodeFS.symlinkSync(NodePath.join(tmp, "elsewhere"), artifact("outside"));
    writeArtifact("target.txt", "target", MTIME_MS);
    NodeFS.symlinkSync("target.txt", artifact("link.txt"));
    NodeFS.mkdirSync(artifact("folder.txt"));
    for (const rel of ["inside/a.txt", "outside/a.txt", "link.txt", "folder.txt", "ok.txt"]) {
      agent.writeArtifactFile(rel, `box ${rel}`, { mtimeMs: MTIME_MS + 60_000 });
    }
    const result = await pullBoth();
    expect(result.ok).toBe(false);
    expect(!result.ok && result.reason).toMatch(/^~\/artifacts: 3 file\(s\) failed: /);
    expect(result.folders[1]!.failed.names.toSorted()).toEqual([
      "non-regular file at ~/artifacts/folder.txt",
      "outside/a.txt: ~/artifacts/outside links outside ~/artifacts",
      "symlink rejected at ~/artifacts/link.txt",
    ]);
    expect(NodeFS.readFileSync(artifact("real/a.txt"), "utf8")).toBe("box inside/a.txt");
    expect(NodeFS.statSync(artifact("real")).mode & 0o777).toBe(0o775);
    expect(NodeFS.readFileSync(artifact("target.txt"), "utf8")).toBe("target");
    expect(NodeFS.readFileSync(artifact("ok.txt"), "utf8")).toBe("box ok.txt");
    expect(NodeFS.readdirSync(NodePath.join(tmp, "elsewhere"))).toEqual([]);
  });

  it("still copies ~/artifacts when a ~/private file fails, and says which folder is not done", async () => {
    agent.writePrivateFile("USA-1/bad.json", "bad", { mtimeMs: MTIME_MS });
    agent.state.failFsReadPaths.add("/home/max/private/USA-1/bad.json");
    agent.writeArtifactFile("USA-1/report.pdf", Buffer.alloc(17 * MIB), { mtimeMs: MTIME_MS });
    const result = await pullBoth();
    expect(result).toMatchObject({ ok: false, yielded: false });
    expect(!result.ok && result.reason).toMatch(/^~\/private: 1 file\(s\) failed/);
    expect(NodeFS.existsSync(artifact("USA-1/report.pdf"))).toBe(true);
  });

  it("keeps the later of two copies of one file, and a failed one holds nobody up", async () => {
    writeArtifact("USA-1/report.pdf", "first", MTIME_MS);
    writeArtifact("USA-1/folder/inside.txt", "stays", MTIME_MS);
    const report = artifact("USA-1/report.pdf");
    const slowDisk = Promise.withResolvers<void>();
    const older = inFileTurn(report, async () => {
      await slowDisk.promise;
      await replaceFile(report, "older copy", 0o644);
    });
    const newer = inFileTurn(report, () => replaceFile(report, "newer copy", 0o644));
    // Another file does not wait for the slow one. This one fails: a folder is in its place.
    const folder = artifact("USA-1/folder");
    await expect(inFileTurn(folder, () => replaceFile(folder, "x", 0o644))).rejects.toThrow();
    await inFileTurn(folder, () => replaceFile(`${folder}/next.txt`, "written", 0o644));
    expect(NodeFS.readFileSync(report, "utf8")).toBe("first");
    slowDisk.resolve();
    await Promise.all([older, newer]);
    expect(NodeFS.readFileSync(report, "utf8")).toBe("newer copy");
    expect(NodeFS.readdirSync(artifact("USA-1"), { recursive: true }).toSorted()).toEqual([
      "folder",
      "folder/inside.txt",
      "folder/next.txt",
      "report.pdf",
    ]);
  });

  it.effect("a cut-off upload ends the copy it began and gives up one still in line (AI-834)", () =>
    Effect.gen(function* () {
      const report = artifact("USA-1/report.pdf");
      const begun = yield* Deferred.make<void>();
      const slowDisk = Promise.withResolvers<void>();
      const upload = (work: () => Promise<void>) =>
        copyForRequest({
          try: (signal) => inFileTurn(report, work, signal),
          catch: () => "not copied",
        }).pipe(Effect.forkChild({ startImmediately: true }));
      writeArtifact("USA-1/report.pdf", "first", MTIME_MS);
      const first = yield* upload(async () => {
        Deferred.doneUnsafe(begun, Effect.void);
        await slowDisk.promise;
        await replaceFile(report, "begun", 0o644);
      });
      const inLine = yield* upload(() => replaceFile(report, "never begun", 0o644));
      yield* Deferred.await(begun);
      const stopping = yield* Fiber.interruptAll([first, inLine]).pipe(
        Effect.forkChild({ startImmediately: true }),
      );
      slowDisk.resolve();
      yield* Fiber.join(stopping);
      expect(NodeFS.readFileSync(report, "utf8")).toBe("begun");
    }),
  );

  it("lets other work run while it compares a folder mserv already has", async () => {
    for (let i = 0; i < 3_000; i += 1) {
      agent.writeArtifactFile(`USA-5727/${i}.json`, "{}", { mtimeMs: MTIME_MS });
    }
    agent.syncArtifacts(homeDir);
    let turnsWhileComparing = 0;
    const listed = agent.state.fsListCalls;
    let isDone = false;
    const count = () => {
      if (isDone) return;
      if (listed.includes("/home/max/artifacts/USA-5727")) turnsWhileComparing += 1;
      setImmediate(count);
    };
    count();
    expect(await pull()).toEqual({ ok: true, pulled: 0 });
    isDone = true;
    expect(turnsWhileComparing).toBeGreaterThan(4);
  });

  it("gives a new disk its large files back without the box sending them, or the next check fetching them", async () => {
    const sizes = {
      "big.bin": 20 * MIB,
      "mid.bin": 2 * MIB,
      "small.txt": 10,
      "over.bin": 30 * MIB,
    };
    for (const [name, size] of Object.entries(sizes)) {
      writeArtifact(`USA-5727/${name}`, Buffer.alloc(size, 7), MTIME_MS);
    }
    writeArtifact("USA-5727/written-by-thread.txt", "from mserv", MTIME_MS);
    agent.writeArtifactFile("USA-5727/written-by-thread.txt", "from the thread");
    agent.syncArtifacts(NodePath.join(tmp, "nowhere"));

    const restore = async (maxFiles = 100) =>
      restoreArtifactFiles({
        target,
        homeDir,
        files: await collectSafeFiles(
          ARTIFACTS_FOLDER,
          NodePath.join(homeDir, "artifacts"),
          "USA-5727",
        ),
        maxBytes: 25 * MIB,
        maxFiles,
        shouldStop: () => false,
      });
    expect(await restore(1)).toMatchObject({ sent: 1, leftBehind: 3 });
    expect(await restore()).toEqual({
      sent: 2,
      sentBytes: 22 * MIB,
      leftBehind: 1,
      leftBehindBytes: 30 * MIB,
      failed: { count: 0, names: [] },
    });
    expect(agent.state.fsWriteCalls.map(({ size }) => size).toSorted((a, b) => a - b)).toEqual([
      10,
      2 * MIB,
      20 * MIB,
    ]);
    expect(NodeFS.readFileSync(boxArtifact("USA-5727/written-by-thread.txt"), "utf8")).toBe(
      "from the thread",
    );
    for (const name of ["big.bin", "mid.bin", "small.txt"]) {
      expect(NodeFS.statSync(boxArtifact(`USA-5727/${name}`)).mtimeMs).toBe(MTIME_MS);
    }
    expect(agent.syncArtifacts(homeDir)).toEqual([]);
    agent.state.fsReadCalls.length = 0;
    expect((await pullBoth()).ok).toBe(true);
    expect(agent.state.fsReadCalls).toEqual(["/home/max/artifacts/USA-5727/written-by-thread.txt"]);
  });

  it("finds linked files in a message and copies them while the box runs", async () => {
    const video = NodeCrypto.randomBytes(17 * MIB);
    agent.writeArtifactFile("USA-1/clip (1).mp4", video, { mtimeMs: MTIME_MS });
    agent.writeArtifactFile("USA-1/plain.zip", "zip", { mtimeMs: MTIME_MS });
    agent.writeArtifactFile("USA-1/my notes.pdf", "pdf", { mtimeMs: MTIME_MS });
    const message = [
      "[clip](https://t4.example/dl/usa-rs/USA-1/clip%20%281%29.mp4) and **~/artifacts/USA-1/plain.zip**.",
      "See `/home/max/artifacts/USA-1/my notes.pdf`, not https://t4.example/dl/research/USA-1/other.mp4",
      "or ~/artifacts/USA-1/api-token.json, ~/artifacts/../private/x and ~/artifacts/USA-1/gone.pdf:12.",
    ].join("\n");
    const links = findArtifactLinks([message], { client: "usa-rs", homeDir });
    expect(links.map((paths) => paths.at(-1))).toContain("USA-1/clip (1).mp4");
    expect(links.flat().some((path) => /token|private|other/.test(path))).toBe(false);

    const result = await pullLinkedArtifacts({
      target,
      homeDir,
      links,
      noProgressMs: 20_000,
      maxMs: 60_000,
    });
    expect(result.pulled.names.toSorted()).toEqual([
      "USA-1/clip (1).mp4",
      "USA-1/my notes.pdf",
      "USA-1/plain.zip",
    ]);
    expect(result.failed.count).toBe(0);
    expect(NodeFS.readFileSync(artifact("USA-1/clip (1).mp4")).equals(video)).toBe(true);
    expect(
      findArtifactLinks(
        [Array.from({ length: 30 }, (_, i) => `~/artifacts/a/${i}.txt`).join(" ")],
        {
          client: "usa-rs",
          homeDir,
        },
      ),
    ).toHaveLength(20);
  });
});
