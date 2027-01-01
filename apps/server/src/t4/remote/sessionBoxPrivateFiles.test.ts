// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & files for ~/private copy tests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, beforeEach, describe, expect, it } from "@effect/vitest";

import type { SessionBoxTarget } from "./RemoteProcessTransport.ts";
import {
  startMockSessionAgent,
  type StartedMockSessionAgent,
} from "./SessionBoxMockAgent.testkit.ts";
import { pullPrivateTree, restorePrivateFiles } from "./sessionBoxPrivateFiles.ts";

const MTIME_MS = Date.parse("2026-12-31T12:00:00.000Z");
const MIB = 1024 * 1024;

describe("~/private copies between a Session Box and mserv (AI-818)", () => {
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

  const pull = (limits: { readonly noProgressMs?: number; readonly maxMs?: number } = {}) =>
    pullPrivateTree({ target, homeDir, noProgressMs: 20_000, maxMs: 60_000, ...limits });
  const onMserv = (rel: string) => NodePath.join(homeDir, "private", rel);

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
    agent.state.fsReadDelayMs = 60;
    const cutShort = await pull({ maxMs: 250 });
    expect(cutShort.ok).toBe(false);
    expect(NodeFS.existsSync(onMserv("USA-6373/trace.json"))).toBe(false);
    const part = NodeFS.readdirSync(onMserv("USA-6373"))[0]!;
    expect(part).toContain(".t4-part-");
    const kept = NodeFS.statSync(onMserv(`USA-6373/${part}`)).size;
    expect(kept).toBeGreaterThan(0);

    agent.state.fsReadDelayMs = 0;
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
    const boxDir = NodePath.join(tmp, "box/home/max/private");
    const onBox = (name: string) =>
      NodeFS.readFileSync(NodePath.join(boxDir, "USA-1", name), "utf8");
    expect(onBox("missing.bin")).toBe("from mserv");
    expect(onBox("older-on-box.bin")).toBe("from mserv");
    expect(onBox("newer-on-box.bin")).toBe("box");
    expect(NodeFS.statSync(NodePath.join(boxDir, "USA-1/missing.bin")).mode & 0o777).toBe(0o600);
    expect(NodeFS.readdirSync(boxDir)).toEqual(["USA-1"]);
  });
});
