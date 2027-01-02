// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & files for home folder copy tests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";

import { afterEach, beforeEach, describe, expect, it, vi } from "@effect/vitest";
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
  makeHomeFileLists,
  packFiles,
  sentBytesOf,
  type FindHomeFiles,
} from "./sessionBoxHomeFileList.ts";
import { ARTIFACTS_FOLDER, PRIVATE_FOLDER } from "./sessionBoxHomeFiles.ts";
import {
  artifactsToUnpack,
  type CopyLimits,
  collectSafeFiles,
  type HomeFileEntry,
  listTree,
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

  const commands = (command: string) =>
    agent.state.spawns.filter((spawn) => spawn.command === command).length;
  const requests = () => agent.state.fsListCalls.length + agent.state.fsReadCalls.length;

  it("brings 25,000 files in 3,000 nested folders with a few commands, then finds them all there (AI-835)", async () => {
    const files = Array.from({ length: 25_000 }, (_, i) => {
      const at = i % 3_000;
      const rel = `USA-6628/before/src/${at % 12}/${at % 60}/${at % 300}/${at}/${i}.ts`;
      return { rel, text: `export const n = ${i};\n` };
    });
    for (const [i, { rel, text }] of files.entries()) {
      agent.writePrivateFile(rel, text, { mode: i % 50 === 0 ? 0o755 : 0o644, mtimeMs: MTIME_MS });
    }
    agent.writePrivateFile("USA-6628/before/node_modules/left-pad/index.js", "no");
    agent.writePrivateFile("USA-6628/before/.cache/x.json", "no");

    // As long as T3 itself gives a copy: a busy computer needs over a minute for it.
    const first = await pullBoth({ maxMs: 5 * 60_000 });
    expect(first.ok).toBe(true);
    expect(first.folders[0]).toMatchObject({ pulled: 25_000, inArchives: 25_000 });
    expect([commands("bash"), commands("tar"), requests()]).toEqual([1, 13, 0]);
    expect(
      files.filter(({ rel, text }) => NodeFS.readFileSync(onMserv(rel), "utf8") !== text),
    ).toEqual([]);
    const modes = files.slice(0, 2).map(({ rel }) => NodeFS.statSync(onMserv(rel)));
    expect(modes.map((stat) => stat.mode & 0o777)).toEqual([0o700, 0o600]);
    expect(modes.map((stat) => Math.trunc(stat.mtimeMs))).toEqual([MTIME_MS, MTIME_MS]);
    for (const dir of ["USA-6628", "USA-6628/before/src/0/0/0/0"]) {
      expect(NodeFS.statSync(onMserv(dir)).mode & 0o777).toBe(0o700);
    }
    expect(NodeFS.readdirSync(onMserv("USA-6628/before"))).toEqual(["src"]);

    expect(await pull()).toEqual({ ok: true, pulled: 0 });
    expect([commands("bash"), commands("tar"), requests()]).toEqual([2, 13, 0]);
  });

  const writeMany = (count = 200) => {
    for (let i = 0; i < count; i += 1) {
      agent.writePrivateFile(`USA-1/many/${i}.json`, `box ${i}`, { mtimeMs: MTIME_MS });
    }
  };
  const many = (i: number) => onMserv(`USA-1/many/${i}.json`);
  const writeOnMserv = (path: string, content: string, mtimeMs: number) => {
    NodeFS.mkdirSync(NodePath.dirname(path), { recursive: true });
    NodeFS.writeFileSync(path, content);
    NodeFS.utimesSync(path, mtimeMs / 1000, mtimeMs / 1000);
  };

  it("never lets an archive replace a file on mserv, follow a link out, or misread a name (AI-835)", async () => {
    writeMany();
    writeOnMserv(many(1), "newer on mserv", MTIME_MS + 60_000);
    writeOnMserv(many(2), "older on mserv", MTIME_MS - 60_000);
    agent.writePrivateFile("-rf", "a name like an option", { mtimeMs: MTIME_MS });
    agent.writePrivateFile('USA-1/many/é "q" *.json', "odd name", { mtimeMs: MTIME_MS });
    NodeFS.symlinkSync("/etc/hostname", NodePath.join(tmp, "box/home/max/private/USA-1/many/link"));
    expect(await pullBoth()).toMatchObject({ ok: true, folders: [{ inArchives: 200 }, {}] });
    expect(NodeFS.readFileSync(many(1), "utf8")).toBe("newer on mserv");
    expect(NodeFS.readFileSync(many(2), "utf8")).toBe("box 2");
    expect(NodeFS.readFileSync(onMserv("-rf"), "utf8")).toBe("a name like an option");
    expect(NodeFS.readFileSync(onMserv('USA-1/many/é "q" *.json'), "utf8")).toBe("odd name");
    expect(NodeFS.existsSync(onMserv("USA-1/many/link"))).toBe(false);

    for (let i = 0; i < 60; i += 1) {
      agent.writeArtifactFile(`USA-2/shots/${i}.txt`, `shot ${i}`, { mtimeMs: MTIME_MS });
    }
    NodeFS.mkdirSync(artifact("USA-1/shots"), { recursive: true });
    NodeFS.mkdirSync(artifact("USA-2"));
    NodeFS.symlinkSync("../USA-1/shots", artifact("USA-2/shots"));
    expect(await pullBoth()).toMatchObject({ ok: true, folders: [{}, { inArchives: 60 }] });
    expect(NodeFS.lstatSync(artifact("USA-2/shots")).isSymbolicLink()).toBe(true);
    expect(NodeFS.readFileSync(artifact("USA-1/shots/59.txt"), "utf8")).toBe("shot 59");
    expect(NodeFS.statSync(artifact("USA-1/shots/59.txt")).mode & 0o777).toBe(0o644);
  });

  it("does not follow a link in an archive to other files on mserv (AI-835)", async () => {
    writeMany();
    writeOnMserv(NodePath.join(tmp, "mserv-only/0.json"), "not for the box", MTIME_MS + 60_000);
    agent.state.beforeCommand = (command) =>
      command === "tar"
        ? [
            "sh",
            "-c",
            `cd "$(mktemp -d)" && mkdir USA-1 && ln -s "$0" USA-1/many && tar --zstd -cf - USA-1`,
            NodePath.join(tmp, "mserv-only"),
          ]
        : undefined;
    expect(await pullBoth()).toMatchObject({
      ok: true,
      folders: [{ pulled: 200, inArchives: 0 }, {}],
    });
    expect(NodeFS.readFileSync(many(0), "utf8")).toBe("box 0");
  });

  it("drops an archive with an unreadable file and still copies the others, but is not done (AI-835)", async () => {
    writeMany();
    agent.state.failFsReadPaths.add("/home/max/private/USA-1/many/7.json");
    const result = await pullBoth();
    expect(result.ok).toBe(false);
    expect(result.folders[0]).toMatchObject({ pulled: 199, inArchives: 0 });
    expect(NodeFS.existsSync(many(7))).toBe(false);
  });

  it("copies what changed on the box after the list was made, and is done without what is gone (AI-835)", async () => {
    writeMany();
    agent.state.beforeCommand = (command) => {
      if (command !== "tar") return;
      agent.writePrivateFile("USA-1/many/3.json", "changed since", { mtimeMs: MTIME_MS + 60_000 });
    };
    expect(await pullBoth()).toMatchObject({ ok: true, folders: [{ inArchives: 200 }, {}] });
    expect(NodeFS.readFileSync(many(3), "utf8")).toBe("changed since");

    NodeFS.rmSync(onMserv("USA-1"), { recursive: true });
    agent.state.beforeCommand = (command) => {
      if (command === "tar")
        NodeFS.rmSync(NodePath.join(tmp, "box/home/max/private/USA-1/many/4.json"));
    };
    expect(await pull()).toEqual({ ok: true, pulled: 199 });
    expect(NodeFS.readdirSync(onMserv("USA-1/many"))).toHaveLength(199);
  });

  it("copies file by file from a box that refuses commands or cannot run them (AI-835)", async () => {
    writeMany();
    agent.state.bootstrapped = false;
    expect(await pullBoth()).toMatchObject({
      ok: true,
      folders: [{ pulled: 200, inArchives: 0 }, {}],
    });
    expect(commands("bash") + commands("tar")).toBe(0);

    NodeFS.rmSync(onMserv("USA-1"), { recursive: true });
    agent.state.bootstrapped = true;
    agent.state.beforeCommand = () => ["false"];
    expect(await pull()).toEqual({ ok: true, pulled: 200 });
  });

  it("gets a whole list when T3 starts to read late, and more than fits in the box's memory (AI-835)", async () => {
    writeMany();
    // 200 entries are 11,000 bytes, and under 2,000 compressed.
    agent.state.maxWaitingOutputBytes = 4_000;
    agent.state.attachDelayMs = 300;
    const result = await pullBoth();
    expect(result).toMatchObject({ ok: true, folders: [{ inArchives: 200 }, {}] });
    expect(result.folders[0]!.oneByOne.names).toEqual([]);
  });

  it.each([
    ["its end", "head -c 500; cat >/dev/null"],
    ["a part in the middle", "head -c 500; head -c 50 >/dev/null; cat"],
    ["everything", "cat >/dev/null"],
  ])(
    "asks folder by folder when the list lost %s and the command still ended well (AI-835)",
    async (_, lose) => {
      writeMany();
      agent.writePrivateFile("USA-1/many/.cache/x.json", "no");
      agent.state.beforeCommand = (command, args) =>
        command === "bash"
          ? ["bash", "-c", `"$@" | { ${lose}; }`, "-", command, ...args]
          : undefined;
      const result = await pullBoth();
      expect(result).toMatchObject({ ok: true, folders: [{ pulled: 200 }, {}] });
      expect(result.folders[0]!.oneByOne.names).toEqual([expect.stringMatching(/^list: /)]);
      expect(result.folders[0]!.leftOut.names).toEqual(["USA-1/many/.cache/"]);
      expect(agent.state.fsListCalls).toContain("/home/max/private/USA-1/many");
    },
  );

  // The list runs in bash, the archives in tar.
  it.each(["bash", "tar"])(
    "stops a %s that is under way for a waiting thread or a time limit, and leaves none behind (AI-835)",
    async (stuck) => {
      writeMany();
      agent.state.beforeCommand = (command) => (command === stuck ? ["sleep", "60"] : undefined);
      const ended = () => agent.state.commandsEnded.filter((line) => line.startsWith(stuck)).length;
      const yielded = await pullBoth({ shouldYield: () => commands(stuck) > 0 });
      expect(yielded).toMatchObject({ ok: false, yielded: true });
      expect(ended()).toBe(1);
      expect(await pullBoth({ maxMs: 1_500 })).toMatchObject({ ok: false, yielded: false });
      expect(ended()).toBe(2);
      expect(NodeFS.existsSync(many(0))).toBe(false);

      agent.state.beforeCommand = () => {};
      expect(await pull()).toEqual({ ok: true, pulled: 200 });
    },
  );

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

    const files = await collectSafeFiles(
      PRIVATE_FOLDER,
      NodePath.join(homeDir, "private"),
      "USA-1",
    );
    expect(await restorePrivateFiles({ target, homeDir, files, disk: "checked" })).toEqual({
      sent: 2,
      noRoom: 0,
      taken: { count: 0, names: [] },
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

  it("keeps a file with the same content in place, so a job can go on writing to it (AI-895)", async () => {
    writeOnMserv(onMserv("USA-1/job.log"), "line 1\n", MTIME_MS);
    const path = agent.writePrivateFile("USA-1/job.log", "line 1\n", {
      mtimeMs: MTIME_MS - 60_000,
    });
    const { ino } = NodeFS.statSync(path);
    const job = NodeFS.openSync(path, "a");
    try {
      const files = await collectSafeFiles(
        PRIVATE_FOLDER,
        NodePath.join(homeDir, "private"),
        "USA-1",
      );
      expect(await restorePrivateFiles({ target, homeDir, files, disk: "checked" })).toMatchObject({
        sent: 1,
      });
      expect(NodeFS.statSync(path)).toMatchObject({ ino, mtimeMs: MTIME_MS });
      NodeFS.writeSync(job, "line 2\n");
    } finally {
      NodeFS.closeSync(job);
    }
    expect(NodeFS.readFileSync(path, "utf8")).toBe("line 1\nline 2\n");
  });

  it("sends nothing to a place where the session has a link or a file now (AI-895)", async () => {
    const taken = ["dangling/a", "file/a", "folder", "link", "linked/sub/a"];
    const boxHome = NodePath.join(tmp, "box/home/max");
    const work = NodePath.join(boxHome, "work/base");
    NodeFS.mkdirSync(work, { recursive: true });
    for (const folder of [PRIVATE_FOLDER, ARTIFACTS_FOLDER]) {
      for (const rel of [...taken, "plain/a"]) {
        writeOnMserv(NodePath.join(homeDir, folder.name, "USA-1", rel), "mserv", MTIME_MS);
      }
      const onBox = (rel: string) => NodePath.join(boxHome, folder.name, "USA-1", rel);
      NodeFS.mkdirSync(onBox("folder"), { recursive: true });
      NodeFS.mkdirSync(onBox("plain"));
      NodeFS.symlinkSync(work, onBox("linked"));
      NodeFS.symlinkSync("gone", onBox("dangling"));
      NodeFS.symlinkSync("gone", onBox("link"));
      NodeFS.writeFileSync(onBox("file"), "box");
    }
    const filesOf = (folder: typeof PRIVATE_FOLDER) =>
      collectSafeFiles(folder, NodePath.join(homeDir, folder.name), "USA-1");
    const names = taken.map((rel) => `USA-1/${rel}`);
    const artifacts = await filesOf(ARTIFACTS_FOLDER);
    for (const disk of ["checked", "unchecked"] as const) {
      const found = await artifactsToUnpack({ target, files: artifacts, disk });
      expect(found.files.map(({ rel }) => rel)).toEqual(["USA-1/plain/a"]);
      expect(found.taken).toEqual({ count: 5, names });
    }

    expect(
      await restorePrivateFiles({
        target,
        homeDir,
        files: await filesOf(PRIVATE_FOLDER),
        disk: "checked",
      }),
    ).toEqual({ sent: 1, noRoom: 0, taken: { count: 5, names } });
    expect(
      await restoreArtifactFiles({
        target,
        homeDir,
        files: artifacts,
        maxBytes: MIB,
        maxFiles: 100,
        shouldStop: () => false,
      }),
    ).toMatchObject({ sent: 1, taken: { count: 5, names }, failed: { count: 0 } });
    for (const folder of ["private", "artifacts"]) {
      const onBox = (rel: string) => NodePath.join(boxHome, folder, "USA-1", rel);
      expect(NodeFS.readFileSync(onBox("plain/a"), "utf8")).toBe("mserv");
      expect(NodeFS.readlinkSync(onBox("linked"))).toBe(work);
      expect(NodeFS.readlinkSync(onBox("dangling"))).toBe("gone");
      expect(NodeFS.readlinkSync(onBox("link"))).toBe("gone");
      expect(NodeFS.readFileSync(onBox("file"), "utf8")).toBe("box");
      expect(NodeFS.readdirSync(onBox("folder"))).toEqual([]);
    }
    expect(NodeFS.readdirSync(work)).toEqual([]);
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
    const ended = agent.state.commandsEnded;
    let isDone = false;
    const count = () => {
      if (isDone) return;
      if (ended.includes("bash /home/max/artifacts")) turnsWhileComparing += 1;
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

    const writeListed = (rel: string): HomeFileEntry => {
      writeArtifact(rel, "", MTIME_MS);
      return { rel, size: 0, mtimeMs: MTIME_MS, isLast: true };
    };
    const restore = async (maxFiles = 100, listed: ReadonlyArray<HomeFileEntry> = []) =>
      restoreArtifactFiles({
        target,
        homeDir,
        files: [
          ...listed,
          ...(await collectSafeFiles(
            ARTIFACTS_FOLDER,
            NodePath.join(homeDir, "artifacts"),
            "USA-5727",
          )),
        ],
        maxBytes: 25 * MIB,
        maxFiles,
        shouldStop: () => false,
      });
    // A list's file goes after the others, however small (AI-944).
    const last = writeListed("plain/tiny.txt");
    expect(await restore(1, [last])).toMatchObject({ sent: 1, leftBehind: 4 });
    expect(await restore()).toEqual({
      sent: 2,
      sentBytes: 22 * MIB,
      leftBehind: 1,
      leftBehindBytes: 30 * MIB,
      failed: { count: 0, names: [] },
      taken: { count: 0, names: [] },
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

  it("writes the list t4's script writes too, and keeps what arrives while it is saved (AI-944)", async () => {
    const dir = NodePath.join(tmp, "home-files");
    const lists = makeHomeFileLists({ homeDir, dir }, () => undefined);
    const save = (instanceId: string, sentBytes: number, rels: ReadonlyArray<string>) =>
      lists.save({
        boxId: "box-818",
        instanceId,
        earlierBoxIds: [],
        sentBytes,
        folders: {
          private: null,
          artifacts: {
            held: packFiles(rels.map((rel) => ({ rel, size: 1, mtimeMs: MTIME_MS }))),
            notHeld: [],
          },
        },
      });
    const saved = () =>
      NodeZlib.gunzipSync(NodeFS.readFileSync(NodePath.join(dir, "box-818.json.gz"))).toString();
    await save("i-1", 0, ["plain/a.txt", "USA-1/b.txt"]);
    await lists.noteSent("box-818", [["artifacts", "plain/old.txt", 1, MTIME_MS]]);
    const sentBytes = await sentBytesOf(dir, "box-818");
    await lists.noteSent("box-818", [["private", "during.txt", 2, MTIME_MS + 1]]);
    await save("i-2", sentBytes, ["plain/a.txt"]);
    expect(saved()).toBe(
      `{"version":1,"instanceId":"i-2","private":[],` +
        `"artifacts":[["plain/a.txt",1,${MTIME_MS}],["USA-1/b.txt",1,${MTIME_MS},1]]}`,
    );
    expect(NodeFS.readFileSync(NodePath.join(dir, "box-818.sent"), "utf8")).toBe(
      `["private","during.txt",2,${MTIME_MS + 1}]\n`,
    );
    const modes = ["", "box-818.json.gz", "box-818.sent"].map(
      (name) => NodeFS.statSync(NodePath.join(dir, name)).mode & 0o777,
    );
    expect(modes).toEqual([0o700, 0o600, 0o600]);
    await expect(lists.noteSent("../box", [["private", "a", 1, 1]])).resolves.toBeUndefined();
    expect(NodeFS.readdirSync(tmp).some((name) => name.startsWith("box."))).toBe(false);

    // What the disk has, and what goes to it anyway, is not looked for on mserv (AI-893).
    writeArtifact("plain/a.txt", "a", MTIME_MS);
    writeArtifact("USA-1/b.txt", "b", MTIME_MS);
    using lookedAt = vi.spyOn(NodeFS.promises, "lstat");
    const find = (more: Partial<FindHomeFiles>) =>
      lists.find({
        boxId: "box-818",
        instanceId: "i-2",
        earlierBoxIds: ["box-earlier"],
        disk: "its own",
        artifactsUnfinished: false,
        covered: { private: [], artifacts: [] },
        ...more,
      });
    expect(await find({})).toEqual({ private: [], artifacts: [] });
    const covered = { private: [], artifacts: ["USA-1"] };
    expect(await find({ artifactsUnfinished: true, covered })).toEqual({
      private: [],
      artifacts: [],
    });
    expect(lookedAt).not.toHaveBeenCalled();
    expect(await find({ artifactsUnfinished: true })).toEqual({
      private: [],
      artifacts: [{ rel: "USA-1/b.txt", size: 1, mtimeMs: MTIME_MS }],
    });
  });
});

it("lists a big folder in name order with 32 looks at the disk at a time (AI-893)", async () => {
  const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-list-tree-"));
  const names = Array.from({ length: 40 }, (_, index) => `f${String(index).padStart(2, "0")}`);
  for (const name of names) {
    NodeFS.mkdirSync(NodePath.join(root, name));
    NodeFS.writeFileSync(NodePath.join(root, name, "in.txt"), name);
  }
  NodeFS.symlinkSync("f00", NodePath.join(root, "link"));
  const lstat = NodeFS.promises.lstat.bind(NodeFS.promises);
  const held: Array<() => void> = [];
  let waiting = 0;
  let most = 0;
  let released = false;
  // Nothing is answered before 32 wait together, and then the last one asked is answered first.
  using _lstat = vi.spyOn(NodeFS.promises, "lstat").mockImplementation((async (path: string) => {
    waiting += 1;
    most = Math.max(most, waiting);
    if (waiting === 32) {
      released = true;
      for (const answer of held.splice(0).toReversed()) answer();
    }
    if (!released) await new Promise<void>((answer) => held.push(answer));
    const stat = await lstat(path);
    waiting -= 1;
    if (path.endsWith(NodePath.join("f39", "in.txt"))) throw new Error("deleted meanwhile");
    return stat;
  }) as typeof NodeFS.promises.lstat);
  try {
    const entries = await listTree(root, {
      relPrefix: "top",
      skips: (entry) => entry.name === "f01",
      staysOutOf: (name, parent) => name === "f02" && parent === "top",
    });
    expect(entries.map(({ kind, rel }) => `${kind} ${rel}`)).toEqual([
      ...names.flatMap((name) => {
        if (name === "f01") return [];
        const folder = `folder top/${name}`;
        return name === "f02" || name === "f39" ? [folder] : [folder, `file top/${name}/in.txt`];
      }),
      "link top/link",
    ]);
    expect(most).toBe(32);
  } finally {
    NodeFS.rmSync(root, { recursive: true, force: true });
  }
});
