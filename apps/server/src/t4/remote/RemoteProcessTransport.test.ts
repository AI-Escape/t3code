// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & Ed25519 keys for live mock agent tests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import { describe, expect, it } from "@effect/vitest";

import {
  agentFsRead,
  agentFsStat,
  agentFsWrite,
  agentHealth,
  encodeStdioFrame,
  runRemoteCommand,
  spawnRemoteEffectHandle,
  spawnRemoteNodeChildProcess,
  spawnRemotePtyProcess,
  STDIO_FRAME_TYPE,
  StdioFrameDecoder,
  type SessionBoxTarget,
} from "./RemoteProcessTransport.ts";
import { signSessionBoxToken, verifySessionBoxToken } from "./sessionBoxAuth.ts";
import { ensureSessionBoxKeyPair } from "./sessionBoxConfig.ts";
import {
  startMockRelayConnectProxy,
  startMockSessionAgent,
} from "./SessionBoxMockAgent.testkit.ts";

describe("t4 Session Box Auth & RemoteProcessTransport", () => {
  it("signs and verifies Ed25519 JWTs strictly per session-box-contract §1", () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-auth-"));
    try {
      const keyPath = NodePath.join(tmp, "session-box-ed25519.pem");
      const pair = ensureSessionBoxKeyPair(keyPath);
      expect(NodeFS.existsSync(pair.privateKeyPath)).toBe(true);
      expect(NodeFS.existsSync(pair.publicKeyPath)).toBe(true);
      expect(NodeFS.statSync(pair.privateKeyPath).mode & 0o777).toBe(0o600);

      const now = 1_800_000_000;
      const token = signSessionBoxToken({
        client: "usa-rs",
        boxId: "box-abc123",
        privateKey: pair.privateKey,
        nowSec: now,
      });

      const ok = verifySessionBoxToken(token, {
        client: "usa-rs",
        boxId: "box-abc123",
        publicKey: pair.publicKey,
        nowSec: now + 30,
      });
      expect(ok.ok).toBe(true);
      if (ok.ok) {
        expect(ok.payload.sub).toBe("usa-rs");
        expect(ok.payload.box).toBe("box-abc123");
        expect(ok.payload.exp - ok.payload.iat).toBe(60);
      }

      // Rejects wrong box, wrong client, expired token, and tampered signature.
      expect(
        verifySessionBoxToken(token, {
          client: "usa-rs",
          boxId: "box-other",
          publicKey: pair.publicKey,
          nowSec: now,
        }).ok,
      ).toBe(false);
      expect(
        verifySessionBoxToken(token, {
          client: "other-client",
          boxId: "box-abc123",
          publicKey: pair.publicKey,
          nowSec: now,
        }).ok,
      ).toBe(false);
      expect(
        verifySessionBoxToken(token, {
          client: "usa-rs",
          boxId: "box-abc123",
          publicKey: pair.publicKey,
          nowSec: now + 90,
        }).ok,
      ).toBe(false);
      const otherKey = NodeCrypto.generateKeyPairSync("ed25519");
      expect(
        verifySessionBoxToken(token, {
          client: "usa-rs",
          boxId: "box-abc123",
          publicKey: otherKey.publicKey,
          nowSec: now,
        }).ok,
      ).toBe(false);
    } finally {
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("decodes 5-byte t4-stdio/1 binary frames across arbitrary byte splits", () => {
    const f1 = encodeStdioFrame(STDIO_FRAME_TYPE.STDOUT, "hello ");
    const f2 = encodeStdioFrame(STDIO_FRAME_TYPE.STDERR, "warn");
    const f3 = encodeStdioFrame(STDIO_FRAME_TYPE.STDIN_EOF);
    const f4 = encodeStdioFrame(STDIO_FRAME_TYPE.EXIT, JSON.stringify({ code: 0, signal: null }));
    const combined = Buffer.concat([f1, f2, f3, f4]);

    const decoder = new StdioFrameDecoder();
    const out = [];
    // Feed 1 byte at a time to stress-test framing boundary handling.
    for (let i = 0; i < combined.byteLength; i++) {
      out.push(...decoder.push(combined.subarray(i, i + 1)));
    }
    expect(out.map((f) => f.type)).toEqual([
      STDIO_FRAME_TYPE.STDOUT,
      STDIO_FRAME_TYPE.STDERR,
      STDIO_FRAME_TYPE.STDIN_EOF,
      STDIO_FRAME_TYPE.EXIT,
    ]);
    expect(out[0]!.payload.toString("utf8")).toBe("hello ");
    expect(out[1]!.payload.toString("utf8")).toBe("warn");
    expect(out[2]!.payload.byteLength).toBe(0);
    expect(JSON.parse(out[3]!.payload.toString("utf8"))).toEqual({ code: 0, signal: null });
  });

  it("exercises direct & HTTP CONNECT relay health and scoped FS routes", async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-fs-"));
    const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
    const agent = await startMockSessionAgent({
      boxId: "box-tr1",
      client: "usa-rs",
      publicKey: pair.publicKey,
      fsRoot: NodePath.join(tmp, "box-root"),
      sendPingOnUpgrade: true,
    });
    const relay = await startMockRelayConnectProxy();
    try {
      const directTarget: SessionBoxTarget = {
        boxId: "box-tr1",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: agent.url,
        relayProxyUrl: null,
        privateKey: pair.privateKey,
      };
      const relayTarget: SessionBoxTarget = {
        boxId: "box-tr1",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: null,
        relayProxyUrl: relay.url,
        privateKey: pair.privateKey,
        agentPort: agent.port,
      };

      const h1 = await agentHealth(directTarget);
      expect(h1.ok).toBe(true);
      expect(h1.boxId).toBe("box-tr1");

      const h2 = await agentHealth(relayTarget);
      expect(h2.ok).toBe(true);
      expect(relay.connectCount()).toBeGreaterThanOrEqual(1);

      await agentFsWrite(relayTarget, { path: "/t3/worktrees/w1/hello.txt", content: "world-123" });
      const st = await agentFsStat(directTarget, "/t3/worktrees/w1/hello.txt");
      expect(st.exists).toBe(true);
      expect(st.type).toBe("file");
      const rd = await agentFsRead(directTarget, { path: "/t3/worktrees/w1/hello.txt" });
      expect(rd.bytes.toString("utf8")).toBe("world-123");
      await expect(
        agentFsRead(directTarget, { path: "/run/t4-secrets/auth.json" }),
      ).rejects.toThrow();
    } finally {
      await relay.close();
      await agent.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("runs runRemoteCommand and Node ChildProcess over Upgrade: t4-stdio/1 with ping/pong", async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-proc-"));
    const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
    const agent = await startMockSessionAgent({
      boxId: "box-tr2",
      client: "usa-rs",
      publicKey: pair.publicKey,
      fsRoot: NodePath.join(tmp, "box-root"),
      sendPingOnUpgrade: true,
    });
    const relay = await startMockRelayConnectProxy();
    try {
      const directTarget: SessionBoxTarget = {
        boxId: "box-tr2",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: agent.url,
        relayProxyUrl: null,
        privateKey: pair.privateKey,
      };
      const relayTarget: SessionBoxTarget = {
        boxId: "box-tr2",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: null,
        relayProxyUrl: relay.url,
        privateKey: pair.privateKey,
        agentPort: agent.port,
      };

      const cmdRes = await runRemoteCommand(relayTarget, {
        command: "sh",
        args: ["-c", "cat; echo err-line >&2"],
        cwd: "/t3/worktrees/w1",
        cgroup: "work",
        stdin: "piped-input-ok",
      });
      expect(cmdRes.code).toBe(0);
      expect(cmdRes.stdout).toBe("piped-input-ok");
      expect(cmdRes.stderr.trim()).toBe("err-line");
      expect(agent.state.pongReceived).toContain("hb-1");

      const nodeChild = spawnRemoteNodeChildProcess(directTarget, {
        command: "sh",
        args: ["-c", "read line; echo got:$line"],
        cwd: "/t3/worktrees/w1",
        cgroup: "ai-cli",
      });
      const nodeOut = await new Promise<{ readonly stdout: string; readonly code: number | null }>(
        (resolve, reject) => {
          let buf = "";
          nodeChild.stdout.on("data", (c: Buffer) => {
            buf += c.toString("utf8");
          });
          nodeChild.once("error", reject);
          nodeChild.once("exit", (code) => resolve({ stdout: buf.trim(), code }));
          nodeChild.stdin.end("claude-msg\n");
        },
      );
      expect(nodeOut).toEqual({ stdout: "got:claude-msg", code: 0 });
      expect(agent.state.spawns.some((s) => s.cgroup === "ai-cli")).toBe(true);
    } finally {
      await relay.close();
      await agent.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it.effect("wraps Upgrade: t4-stdio/1 as Effect ChildProcessHandle and PtyProcess", () =>
    Effect.gen(function* () {
      const tmp = yield* Effect.acquireRelease(
        Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-eff-"))),
        (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
      );
      const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
      const agent = yield* Effect.acquireRelease(
        Effect.promise(() =>
          startMockSessionAgent({
            boxId: "box-tr3",
            client: "usa-rs",
            publicKey: pair.publicKey,
            fsRoot: NodePath.join(tmp, "box-root"),
          }),
        ),
        (started) => Effect.promise(() => started.close()),
      );
      const relay = yield* Effect.acquireRelease(
        Effect.promise(() => startMockRelayConnectProxy()),
        (started) => Effect.promise(() => started.close()),
      );

      const directTarget: SessionBoxTarget = {
        boxId: "box-tr3",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: agent.url,
        relayProxyUrl: null,
        privateKey: pair.privateKey,
      };
      const relayTarget: SessionBoxTarget = {
        boxId: "box-tr3",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: null,
        relayProxyUrl: relay.url,
        privateKey: pair.privateKey,
        agentPort: agent.port,
      };

      const effectOut = yield* Effect.scoped(
        Effect.gen(function* () {
          const handle = yield* spawnRemoteEffectHandle(relayTarget, {
            command: "sh",
            args: ["-c", "cat"],
            cwd: "/t3/worktrees/w1",
            cgroup: "ai-cli",
          });
          yield* Stream.run(Stream.encodeText(Stream.make("effect-stream-ok")), handle.stdin);
          const chunks = yield* Stream.runCollect(handle.stdout);
          const code = yield* handle.exitCode;
          return {
            text: Buffer.concat([...chunks]).toString("utf8"),
            code,
          };
        }),
      );
      expect(effectOut.text).toBe("effect-stream-ok");
      expect(effectOut.code).toBe(0);

      const pty = yield* spawnRemotePtyProcess(directTarget, {
        shell: "sh",
        args: ["-c", "read x; echo pty:$x"],
        cwd: "/t3/worktrees/w1",
        cols: 120,
        rows: 40,
        env: {},
      });
      pty.resize(160, 50);
      const ptyResult = yield* Effect.promise(
        () =>
          new Promise<{ readonly out: string; readonly code: number }>((resolve) => {
            let out = "";
            pty.onData((chunk) => {
              out += chunk;
            });
            pty.onExit(({ exitCode }) => resolve({ out: out.trim(), code: exitCode }));
            pty.write("hello-pty\n");
          }),
      );
      expect(ptyResult).toEqual({ out: "pty:hello-pty", code: 0 });
      expect(agent.state.resizes.some((r) => r.cols === 160 && r.rows === 50)).toBe(true);
    }),
  );

  it.effect(
    "drops unsubscribed handle.all backlog when streaming 2 MiB stdout and still delivers stdout+stderr to direct handle.all subscribers",
    () =>
      Effect.gen(function* () {
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-all-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-tr-all",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-root"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const directTarget: SessionBoxTarget = {
          boxId: "box-tr-all",
          client: "usa-rs",
          privateIp: "127.0.0.1",
          directEndpoint: agent.url,
          relayProxyUrl: null,
          privateKey: pair.privateKey,
        };

        const expectedBytes = 2 * 1024 * 1024;
        const stdoutOnlyRes = yield* Effect.scoped(
          Effect.gen(function* () {
            const handle = yield* spawnRemoteEffectHandle(directTarget, {
              command: process.execPath,
              args: [
                "-e",
                "const chunk = Buffer.alloc(65536, 0x61); for (let i = 0; i < 32; i++) process.stdout.write(chunk);",
              ],
              cwd: "/t3/worktrees/w1",
              cgroup: "work",
            });
            const stdoutChunks = yield* Stream.runCollect(handle.stdout);
            const code = yield* handle.exitCode;
            const lateAllChunks = yield* Stream.runCollect(handle.all);
            const stdoutBuf = Buffer.concat([...stdoutChunks]);
            const lateAllBuf = Buffer.concat([...lateAllChunks]);
            return {
              code,
              stdoutByteLength: stdoutBuf.byteLength,
              firstByte: stdoutBuf[0],
              lastByte: stdoutBuf[stdoutBuf.byteLength - 1],
              lateAllByteLength: lateAllBuf.byteLength,
            };
          }),
        );
        expect(stdoutOnlyRes).toEqual({
          code: 0,
          stdoutByteLength: expectedBytes,
          firstByte: 0x61,
          lastByte: 0x61,
          lateAllByteLength: 0,
        });

        const directAllRes = yield* Effect.scoped(
          Effect.gen(function* () {
            const handle = yield* spawnRemoteEffectHandle(directTarget, {
              command: process.execPath,
              args: [
                "-e",
                "process.stdout.write('stdout-line\\n'); process.stderr.write('stderr-line\\n');",
              ],
              cwd: "/t3/worktrees/w1",
              cgroup: "work",
            });
            const allChunks = yield* Stream.runCollect(handle.all);
            const code = yield* handle.exitCode;
            return {
              code,
              text: Buffer.concat([...allChunks]).toString("utf8"),
            };
          }),
        );
        expect(directAllRes.code).toBe(0);
        expect(directAllRes.text).toContain("stdout-line\n");
        expect(directAllRes.text).toContain("stderr-line\n");
        expect(Buffer.byteLength(directAllRes.text, "utf8")).toBe(
          Buffer.byteLength("stdout-line\nstderr-line\n", "utf8"),
        );
      }),
  );

  it("routes requestRaw through the HTTP CONNECT tunnel instead of dialing host:port directly", async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-connect-"));
    const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
    const agent = await startMockSessionAgent({
      boxId: "box-tr-connect",
      client: "usa-rs",
      publicKey: pair.publicKey,
      fsRoot: NodePath.join(tmp, "box-root"),
    });

    const connectTargets: Array<string> = [];
    let bytesUp = 0;
    let bytesDown = 0;
    const responseChunks: Array<Buffer> = [];
    const openSockets = new Set<NodeNet.Socket>();
    const proxy = NodeHttp.createServer((_req, res) => {
      res.writeHead(405);
      res.end();
    });
    proxy.on("connect", (req, clientSocket: NodeNet.Socket, head) => {
      connectTargets.push(req.url ?? "");
      openSockets.add(clientSocket);
      clientSocket.on("close", () => openSockets.delete(clientSocket));
      const upstream = NodeNet.connect(agent.port, "127.0.0.1", () => {
        clientSocket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
        if (head.byteLength > 0) {
          bytesUp += head.byteLength;
          upstream.write(head);
        }
        clientSocket.on("data", (chunk: Buffer) => {
          bytesUp += chunk.byteLength;
        });
        upstream.on("data", (chunk: Buffer) => {
          bytesDown += chunk.byteLength;
          responseChunks.push(chunk);
        });
        upstream.pipe(clientSocket);
        clientSocket.pipe(upstream);
      });
      openSockets.add(upstream);
      upstream.on("close", () => {
        openSockets.delete(upstream);
        clientSocket.destroy();
      });
      clientSocket.on("close", () => upstream.destroy());
      upstream.on("error", () => clientSocket.destroy());
      clientSocket.on("error", () => upstream.destroy());
    });
    await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
    const proxyAddr = proxy.address() as NodeNet.AddressInfo;

    try {
      const unreachableRelayTarget: SessionBoxTarget = {
        boxId: "box-tr-connect",
        client: "usa-rs",
        // TEST-NET-2 (RFC 5737): directly unreachable so dialing host:port bypasses fail.
        privateIp: "198.51.100.1",
        directEndpoint: null,
        relayProxyUrl: `http://127.0.0.1:${proxyAddr.port}`,
        privateKey: pair.privateKey,
        agentPort: 7051,
      };

      const health = await agentHealth(unreachableRelayTarget, 2_000);
      expect(health.ok).toBe(true);
      expect(health.boxId).toBe("box-tr-connect");
      expect(connectTargets).toEqual(["198.51.100.1:7051"]);
      expect(bytesUp).toBeGreaterThan(0);
      expect(bytesDown).toBeGreaterThan(0);
      expect(Buffer.concat(responseChunks).toString("latin1")).toMatch(/^HTTP\/1\.1 200 /);
    } finally {
      for (const sock of openSockets) sock.destroy();
      openSockets.clear();
      proxy.closeAllConnections();
      await new Promise<void>((resolve) => proxy.close(() => resolve()));
      await agent.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
