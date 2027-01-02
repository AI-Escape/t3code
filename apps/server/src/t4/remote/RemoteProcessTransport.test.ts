// oxlint-disable effecttsgo/node-builtin-import -- temp dirs & Ed25519 keys for live mock agent tests.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as Effect from "effect/Effect";
import * as PlatformError from "effect/PlatformError";
import * as Stream from "effect/Stream";
import { describe, expect, it, vi } from "@effect/vitest";
import * as PtyAdapter from "@t3tools/shared/PtyAdapter";

import {
  agentBootstrap,
  agentFsRead,
  agentFsStat,
  agentFsWrite,
  agentFsWriteFile,
  agentHealth,
  agentSyncSecrets,
  encodeStdioFrame,
  isBoxNotBootstrappedError,
  isTransientRelayConnectError,
  RemoteSessionTransportError,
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
      initialBootstrapped: true,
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
            initialBootstrapped: true,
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
              initialBootstrapped: true,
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

  it("a command that must clean up has ended when its caller goes on (AI-823)", async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-stop-"));
    const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "session-box-ed25519.pem"));
    const agent = await startMockSessionAgent({
      boxId: "box-stop",
      client: "usa-rs",
      publicKey: pair.publicKey,
      fsRoot: tmp,
      initialBootstrapped: true,
    });
    // Forwards to the agent, so a test can cut the connection while the process lives on.
    const sockets = new Set<NodeNet.Socket>();
    const link = NodeNet.createServer((socket) => {
      const upstream = NodeNet.connect(agent.port, "127.0.0.1");
      for (const end of [socket, upstream]) {
        sockets.add(end);
        end.on("error", () => {});
        end.on("close", () => sockets.delete(end));
      }
      socket.pipe(upstream);
      upstream.pipe(socket);
    });
    await new Promise<void>((resolve) => link.listen(0, "127.0.0.1", resolve));
    const target: SessionBoxTarget = {
      boxId: "box-stop",
      client: "usa-rs",
      privateIp: "127.0.0.1",
      directEndpoint: `http://127.0.0.1:${(link.address() as NodeNet.AddressInfo).port}`,
      relayProxyUrl: null,
      privateKey: pair.privateKey,
    };
    const run = (name: string, onTerm: string, timeoutMs: number, graceMs: number) => {
      const cleaned = NodePath.join(tmp, name);
      const aborter = new AbortController();
      let started = () => {};
      const running = new Promise<void>((resolve) => {
        started = resolve;
      });
      const result = runRemoteCommand(target, {
        command: "sh",
        args: ["-c", `trap '${onTerm}' TERM; echo up; while :; do sleep 0.05; done`, "sh", cleaned],
        cwd: "/tmp",
        cgroup: "work",
        timeoutMs,
        stop: { signal: aborter.signal, graceMs },
        onStdoutChunk: () => started(),
      });
      return { cleaned, aborter, running, result };
    };
    const cleanUp = 'sleep 0.3; : > "$1"; exit 3';
    try {
      const aborted = run("aborted", cleanUp, 60_000, 20_000);
      await aborted.running;
      aborted.aborter.abort();
      expect(await aborted.result).toMatchObject({ code: 3, timedOut: false });
      expect(NodeFS.existsSync(aborted.cleaned)).toBe(true);

      const late = await run("late", cleanUp, 300, 20_000).result;
      expect(late).toMatchObject({ code: 3, timedOut: true });

      const stuck = await run("stuck", ":", 300, 200).result;
      expect(stuck).toMatchObject({ signal: "SIGKILL", timedOut: true });

      const cut = run("cut", cleanUp, 60_000, 20_000);
      await cut.running;
      for (const socket of sockets) socket.destroy();
      await expect(cut.result).rejects.toThrow();
      expect(NodeFS.existsSync(cut.cleaned)).toBe(true);
      const { procId } = agent.state.spawns.at(-1)!;
      expect(
        agent.state.signals.filter((sent) => sent.procId === procId && sent.signal === "SIGTERM"),
      ).toHaveLength(1);
    } finally {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => link.close(() => resolve()));
      await agent.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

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

  it("tells a box that holds the connection without an answer from a T3 that stood still (AI-960)", async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-held-"));
    const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
    let standStillMs = 0;
    // In this process, so its wait stops T3's side too.
    const server = NodeHttp.createServer(() => {
      if (standStillMs > 0) {
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, standStillMs);
      }
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as NodeNet.AddressInfo;
    const ask = () =>
      agentHealth(
        {
          boxId: "box-held",
          client: "usa-rs",
          privateIp: null,
          directEndpoint: `http://127.0.0.1:${port}`,
          relayProxyUrl: null,
          privateKey: pair.privateKey,
        },
        50,
      ).catch((error: unknown) => error as RemoteSessionTransportError);
    try {
      expect(await ask()).toMatchObject({ unansweredMs: 50 });
      standStillMs = 1_200;
      expect(await ask()).toMatchObject({ reason: "HTTP GET /health timed out after 50ms" });
      expect(await ask()).not.toHaveProperty("unansweredMs");
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
    expect(await ask()).not.toHaveProperty("unansweredMs");
    NodeFS.rmSync(tmp, { recursive: true, force: true });
  });

  it("streams files via agentFsWriteFile (direct, relay, empty, 413 early reject, idle timeout & abort)", async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-writefile-"));
    const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
    const agent = await startMockSessionAgent({
      boxId: "box-tr-wf",
      client: "usa-rs",
      publicKey: pair.publicKey,
      fsRoot: NodePath.join(tmp, "box-root"),
    });
    const relay = await startMockRelayConnectProxy();

    // Custom server that stalls by default (idle timeout & abort) and returns a mismatched size on "mismatch".
    const stallSockets = new Set<NodeNet.Socket>();
    const stallServer = NodeHttp.createServer((req, res) => {
      if ((req.url ?? "").includes("mismatch")) {
        req.resume();
        req.on("end", () => {
          const body = JSON.stringify({ ok: true, size: 1 });
          res.writeHead(200, {
            "Content-Type": "application/json",
            "Content-Length": Buffer.byteLength(body),
          });
          res.end(body);
        });
        return;
      }
      req.resume();
    });
    stallServer.on("connection", (sock) => {
      stallSockets.add(sock);
      sock.on("close", () => stallSockets.delete(sock));
    });
    await new Promise<void>((resolve) => stallServer.listen(0, "127.0.0.1", resolve));
    const stallAddr = stallServer.address() as NodeNet.AddressInfo;

    try {
      const directTarget: SessionBoxTarget = {
        boxId: "box-tr-wf",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: agent.url,
        relayProxyUrl: null,
        privateKey: pair.privateKey,
      };
      const relayTarget: SessionBoxTarget = {
        boxId: "box-tr-wf",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: null,
        relayProxyUrl: relay.url,
        privateKey: pair.privateKey,
        agentPort: agent.port,
      };
      const stallTarget: SessionBoxTarget = {
        boxId: "box-tr-wf",
        client: "usa-rs",
        privateIp: "127.0.0.1",
        directEndpoint: `http://127.0.0.1:${stallAddr.port}`,
        relayProxyUrl: null,
        privateKey: pair.privateKey,
      };

      // 1. Multi-chunk binary upload over HTTP CONNECT relay.
      const binaryPayload = NodeCrypto.randomBytes(512 * 1024 + 17);
      const localBin = NodePath.join(tmp, "payload.bin");
      NodeFS.writeFileSync(localBin, binaryPayload);

      const writeRes = await agentFsWriteFile(relayTarget, {
        path: "/home/max/artifacts/uploads/dir/payload.bin",
        localPath: localBin,
        mode: 0o644,
      });
      expect(writeRes).toEqual({ ok: true, size: binaryPayload.byteLength });
      expect(agent.state.fsWriteCalls.at(-1)).toEqual({
        path: "/home/max/artifacts/uploads/dir/payload.bin",
        size: binaryPayload.byteLength,
        mode: "644",
      });
      const readBack = await agentFsRead(directTarget, {
        path: "/home/max/artifacts/uploads/dir/payload.bin",
        maxBytes: binaryPayload.byteLength + 1024,
      });
      expect(readBack.bytes.equals(binaryPayload)).toBe(true);

      // 2. Zero-byte regular file upload.
      const localEmpty = NodePath.join(tmp, "empty.txt");
      NodeFS.writeFileSync(localEmpty, Buffer.alloc(0));
      const emptyRes = await agentFsWriteFile(directTarget, {
        path: "/home/max/artifacts/uploads/dir/empty.txt",
        localPath: localEmpty,
        mode: 0o600,
      });
      expect(emptyRes).toEqual({ ok: true, size: 0 });

      // 3. Early HTTP 413 rejection (older Session Box AMI >64 MiB guard) surfaces status: 413 cleanly.
      agent.state.maxFsWriteBytes = 64 * 1024;
      let err413: unknown = null;
      try {
        await agentFsWriteFile(directTarget, {
          path: "/home/max/artifacts/uploads/dir/too-big.bin",
          localPath: localBin,
          mode: 0o644,
        });
      } catch (err) {
        err413 = err;
      } finally {
        agent.state.maxFsWriteBytes = null;
      }
      expect(err413).toBeInstanceOf(RemoteSessionTransportError);
      expect((err413 as RemoteSessionTransportError).status).toBe(413);
      expect((err413 as RemoteSessionTransportError).message).toContain("HTTP 413");
      expect((err413 as RemoteSessionTransportError).reason).toContain("file_too_large");

      // 4. Activity-based idle timeout triggers cleanly when the remote stalls.
      const smallLocal = NodePath.join(tmp, "small.txt");
      NodeFS.writeFileSync(smallLocal, "hello-stall");
      let idleErr: unknown = null;
      try {
        await agentFsWriteFile(
          stallTarget,
          { path: "/home/max/artifacts/uploads/dir/small.txt", localPath: smallLocal },
          { idleTimeoutMs: 120 },
        );
      } catch (err) {
        idleErr = err;
      }
      expect(idleErr).toBeInstanceOf(RemoteSessionTransportError);
      expect((idleErr as RemoteSessionTransportError).reason).toContain("idle timeout");

      // 5. AbortSignal aborts an in-flight upload cleanly.
      const ac = new AbortController();
      const abortPromise = agentFsWriteFile(
        stallTarget,
        { path: "/home/max/artifacts/uploads/dir/small.txt", localPath: smallLocal },
        { idleTimeoutMs: 5_000, signal: ac.signal },
      );
      queueMicrotask(() => ac.abort(new Error("user-cancel")));
      await expect(abortPromise).rejects.toThrow(/aborted/i);

      // 6. Remote-reported byte count mismatch rejects instead of treating truncated upload as ok.
      let mismatchErr: unknown = null;
      try {
        await agentFsWriteFile(stallTarget, {
          path: "/home/max/artifacts/uploads/dir/mismatch.txt",
          localPath: smallLocal,
        });
      } catch (err) {
        mismatchErr = err;
      }
      expect(mismatchErr).toBeInstanceOf(RemoteSessionTransportError);
      expect((mismatchErr as RemoteSessionTransportError).reason).toContain(
        "remote wrote 1 bytes, expected 11",
      );
    } finally {
      for (const sock of stallSockets) sock.destroy();
      stallServer.closeAllConnections();
      await new Promise<void>((resolve) => stallServer.close(() => resolve()));
      await relay.close();
      await agent.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it.effect(
    "reports bootstrapped/bootId on /health, detects HTTP 412 box_not_bootstrapped across transport wrappers, and retries Node ChildProcess once via onNotBootstrapped",
    () =>
      Effect.gen(function* () {
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-412-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-tr-412",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-root"),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const target: SessionBoxTarget = {
          boxId: "box-tr-412",
          client: "usa-rs",
          privateIp: "127.0.0.1",
          directEndpoint: agent.url,
          relayProxyUrl: null,
          privateKey: pair.privateKey,
        };

        // 1. Fresh agent reports bootstrapped=false & bootId; /proc/spawn and /secrets/sync reject 412.
        const hBefore = yield* Effect.promise(() => agentHealth(target));
        expect(hBefore.bootstrapped).toBe(false);
        expect(typeof hBefore.bootId).toBe("string");
        expect(hBefore.codexLoginEqualAt).toBeNull();

        const cmdErr = yield* Effect.promise(() =>
          runRemoteCommand(target, {
            command: "sh",
            args: ["-c", "echo hi"],
            cwd: "/t3/worktrees/w1",
            cgroup: "work",
          }).then(
            () => null,
            (err: unknown) => err,
          ),
        );
        expect(cmdErr).toBeInstanceOf(RemoteSessionTransportError);
        expect((cmdErr as RemoteSessionTransportError).status).toBe(412);
        expect((cmdErr as RemoteSessionTransportError).isBoxNotBootstrapped).toBe(true);
        expect(isBoxNotBootstrappedError(cmdErr)).toBe(true);
        expect(
          isBoxNotBootstrappedError(
            new RemoteSessionTransportError({
              operation: "POST /proc/spawn",
              boxId: "box-tr-412",
              status: 500,
              reason: "internal",
            }),
          ),
        ).toBe(false);

        // Effect ChildProcessHandle and PtySpawnError preserve 412 detection through cause chains.
        const effExit = yield* Effect.exit(
          Effect.scoped(
            spawnRemoteEffectHandle(target, {
              command: "sh",
              args: ["-c", "echo hi"],
              cwd: "/t3/worktrees/w1",
              cgroup: "ai-cli",
            }),
          ),
        );
        expect(effExit._tag).toBe("Failure");
        if (effExit._tag === "Failure") {
          const failure = effExit.cause.reasons.find((r) => r._tag === "Fail");
          expect(failure?._tag).toBe("Fail");
          expect(isBoxNotBootstrappedError(failure?._tag === "Fail" ? failure.error : null)).toBe(
            true,
          );
        }

        const ptyExit = yield* Effect.exit(
          spawnRemotePtyProcess(target, {
            shell: "/bin/sh",
            args: ["-c", "echo hi"],
            cwd: "/t3/worktrees/w1",
            cols: 80,
            rows: 24,
            env: {},
          }),
        );
        expect(ptyExit._tag).toBe("Failure");
        if (ptyExit._tag === "Failure") {
          const failure = ptyExit.cause.reasons.find((r) => r._tag === "Fail");
          expect(isBoxNotBootstrappedError(failure?._tag === "Fail" ? failure.error : null)).toBe(
            true,
          );
        }

        agent.state.rejectWhenUnbootstrapped = true;
        const syncErr = yield* Effect.promise(() =>
          agentSyncSecrets(target, { antigravityToken: "tok" }).then(
            () => null,
            (err: unknown) => err,
          ),
        );
        expect(isBoxNotBootstrappedError(syncErr)).toBe(true);

        // 2. RemoteNodeChildProcess retries once via onNotBootstrapped and preserves buffered stdin.
        let retryCalls = 0;
        const child = spawnRemoteNodeChildProcess(
          target,
          {
            command: "sh",
            args: ["-c", "read line; echo retried:$line"],
            cwd: "/t3/worktrees/w1",
            cgroup: "ai-cli",
          },
          undefined,
          {
            onNotBootstrapped: async () => {
              retryCalls += 1;
              await agentBootstrap(target, { secrets: { "ai-proxy.token": "fresh-tok" } });
              return target;
            },
          },
        );
        child.stdin.end("hello-after-412\n");
        const childOut = yield* Effect.promise(
          () =>
            new Promise<{ readonly stdout: string; readonly code: number | null }>(
              (resolve, reject) => {
                let buf = "";
                child.stdout.on("data", (c: Buffer) => {
                  buf += c.toString("utf8");
                });
                child.once("error", reject);
                child.once("exit", (code) => resolve({ stdout: buf.trim(), code }));
              },
            ),
        );
        expect(retryCalls).toBe(1);
        expect(childOut).toEqual({ stdout: "retried:hello-after-412", code: 0 });

        const hAfter = yield* Effect.promise(() => agentHealth(target));
        expect(hAfter.bootstrapped).toBe(true);
        expect(hAfter.bootId).toBe(hBefore.bootId);
        expect(hAfter.codexLoginEqualAt).not.toBeNull();

        // 3. simulateReboot wipes bootstrap state, rotates bootId, and drops uptimeMs.
        agent.simulateReboot();
        const hRebooted = yield* Effect.promise(() => agentHealth(target));
        expect(hRebooted.bootstrapped).toBe(false);
        expect(hRebooted.bootId).not.toBe(hAfter.bootId);
        expect(hRebooted.uptimeMs).toBeLessThan(hAfter.uptimeMs);
        expect(hRebooted.codexLoginEqualAt).toBeNull();
      }),
  );

  it.effect(
    "detects transient pre-spawn relay/connect errors and retries strictly pre-spawn once across runRemoteCommand, spawnRemoteNodeChildProcess, spawnRemoteEffectHandle, and spawnRemotePtyProcess (AI-802)",
    () =>
      Effect.gen(function* () {
        // 1. Predicate matches direct and wrapped pre-spawn transient relay/connect failures only.
        const err502 = new RemoteSessionTransportError({
          operation: "POST /proc/spawn",
          boxId: "box-tr-502",
          reason: "Relay CONNECT rejected with 'HTTP/1.1 502 Bad Gateway'",
        });
        const err504 = new RemoteSessionTransportError({
          operation: "POST /proc/spawn",
          boxId: "box-tr-502",
          reason: "Relay CONNECT rejected with 'HTTP/1.1 504 Gateway Timeout'",
        });
        const errTimeout = new RemoteSessionTransportError({
          operation: "POST /proc/spawn",
          boxId: "box-tr-502",
          reason: "Relay CONNECT timeout via 127.0.0.1:7050 to 172.31.10.20:7051",
        });
        const connRefusedCause = Object.assign(new Error("socket hang up"), {
          code: "ECONNRESET",
        });
        const errConnReset = new RemoteSessionTransportError({
          operation: "POST /proc/spawn",
          boxId: "box-tr-502",
          reason: "socket hang up",
          cause: connRefusedCause,
        });
        const aggCause = new AggregateError(
          [Object.assign(new Error("refused"), { code: "ECONNREFUSED" })],
          "connect failed",
        );
        const errAggRefused = new RemoteSessionTransportError({
          operation: "POST /proc/spawn",
          boxId: "box-tr-502",
          reason: "connect failed",
          cause: aggCause,
        });
        expect(isTransientRelayConnectError(err502)).toBe(true);
        expect(isTransientRelayConnectError(err504)).toBe(true);
        expect(isTransientRelayConnectError(errTimeout)).toBe(true);
        expect(isTransientRelayConnectError(errConnReset)).toBe(true);
        expect(isTransientRelayConnectError(errAggRefused)).toBe(true);
        expect(
          isTransientRelayConnectError(
            PlatformError.systemError({
              _tag: "Unknown",
              module: "ChildProcess",
              method: "spawn",
              pathOrDescriptor: "codex",
              cause: err502,
            }),
          ),
        ).toBe(true);
        expect(
          isTransientRelayConnectError(
            new PtyAdapter.PtySpawnError({
              adapter: "t4-session-box",
              shell: "/bin/sh",
              cause: err504,
            }),
          ),
        ).toBe(true);

        // Rejects non-transient HTTP statuses, 403 relay rejects, post-connect HTTP timeouts, and raw non-transport errors.
        expect(
          isTransientRelayConnectError(
            new RemoteSessionTransportError({
              operation: "POST /proc/spawn",
              boxId: "box-tr-502",
              status: 412,
              reason: "box_not_bootstrapped",
            }),
          ),
        ).toBe(false);
        expect(
          isTransientRelayConnectError(
            new RemoteSessionTransportError({
              operation: "POST /proc/spawn",
              boxId: "box-tr-502",
              status: 500,
              reason: "internal error",
            }),
          ),
        ).toBe(false);
        expect(
          isTransientRelayConnectError(
            new RemoteSessionTransportError({
              operation: "POST /proc/spawn",
              boxId: "box-tr-502",
              reason: "Relay CONNECT rejected with 'HTTP/1.1 403 Forbidden'",
            }),
          ),
        ).toBe(false);
        expect(
          isTransientRelayConnectError(
            new RemoteSessionTransportError({
              operation: "POST /proc/spawn",
              boxId: "box-tr-502",
              reason: "HTTP POST /proc/spawn timed out after 30000ms",
            }),
          ),
        ).toBe(false);
        expect(isTransientRelayConnectError(new Error("connect ECONNREFUSED 127.0.0.1:7051"))).toBe(
          false,
        );

        // 2. Live mock relay returning 502 / 504 on first CONNECT retries strictly once across all 4 spawn paths.
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-tr-502-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "key.pem"));
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-tr-502",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "box-root"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentPort = Number.parseInt(new URL(agent.url).port, 10);
        const scriptedRejects: Array<string | null> = [];
        const relay = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockRelayConnectProxy({
              onConnect: () => {
                const next = scriptedRejects.shift();
                if (typeof next === "string") {
                  return { rejectStatusLine: next };
                }
                return { targetHost: "127.0.0.1", targetPort: agentPort };
              },
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const target: SessionBoxTarget = {
          boxId: "box-tr-502",
          client: "usa-rs",
          privateIp: "127.0.0.1",
          directEndpoint: null,
          relayProxyUrl: relay.url,
          privateKey: pair.privateKey,
          agentPort,
        };

        // 2a. runRemoteCommand recovers from 502 and preserves stdin.
        scriptedRejects.push("HTTP/1.1 502 Bad Gateway");
        let cmdRetries = 0;
        const cmdRes = yield* Effect.promise(() =>
          runRemoteCommand(
            target,
            {
              command: "sh",
              args: ["-c", "read line; echo cmd:$line"],
              cwd: "/t3/worktrees/w1",
              cgroup: "work",
              stdin: "via-502\n",
            },
            {
              onTransientConnectError: async () => {
                cmdRetries += 1;
                return target;
              },
            },
          ),
        );
        expect(cmdRetries).toBe(1);
        expect(cmdRes.code).toBe(0);
        expect(cmdRes.stdout.trim()).toBe("cmd:via-502");

        // 2b. spawnRemoteNodeChildProcess recovers from 504 and preserves buffered stdin.
        scriptedRejects.push("HTTP/1.1 504 Gateway Timeout");
        let nodeRetries = 0;
        const child = spawnRemoteNodeChildProcess(
          target,
          {
            command: "sh",
            args: ["-c", "read line; echo node:$line"],
            cwd: "/t3/worktrees/w1",
            cgroup: "ai-cli",
          },
          undefined,
          {
            onTransientConnectError: async () => {
              nodeRetries += 1;
              return target;
            },
          },
        );
        child.stdin.end("after-504\n");
        const nodeOut = yield* Effect.promise(
          () =>
            new Promise<{ readonly stdout: string; readonly code: number | null }>(
              (resolve, reject) => {
                let out = "";
                child.stdout.on("data", (c: Buffer) => {
                  out += c.toString("utf8");
                });
                child.once("error", reject);
                child.once("exit", (code) => resolve({ stdout: out.trim(), code }));
              },
            ),
        );
        expect(nodeRetries).toBe(1);
        expect(nodeOut).toEqual({ stdout: "node:after-504", code: 0 });

        // 2c. spawnRemoteEffectHandle recovers from 502.
        scriptedRejects.push("HTTP/1.1 502 Bad Gateway");
        let effRetries = 0;
        const effOut = yield* Effect.scoped(
          Effect.gen(function* () {
            const handle = yield* spawnRemoteEffectHandle(
              target,
              {
                command: "sh",
                args: ["-c", "echo eff-after-502"],
                cwd: "/t3/worktrees/w1",
                cgroup: "ai-cli",
              },
              {
                onTransientConnectError: async () => {
                  effRetries += 1;
                  return target;
                },
              },
            );
            const chunks = yield* Stream.runCollect(handle.stdout);
            const code = yield* handle.exitCode;
            return {
              text: Buffer.concat([...chunks])
                .toString("utf8")
                .trim(),
              code,
            };
          }),
        );
        expect(effRetries).toBe(1);
        expect(effOut).toEqual({ text: "eff-after-502", code: 0 });

        // 2d. spawnRemotePtyProcess recovers from 504.
        scriptedRejects.push("HTTP/1.1 504 Gateway Timeout");
        let ptyRetries = 0;
        const pty = yield* spawnRemotePtyProcess(
          target,
          {
            shell: "/bin/sh",
            args: ["-c", "echo pty-after-504"],
            cwd: "/t3/worktrees/w1",
            cols: 80,
            rows: 24,
            env: {},
          },
          {
            onTransientConnectError: async () => {
              ptyRetries += 1;
              return target;
            },
          },
        );
        const ptyOut = yield* Effect.promise(
          () =>
            new Promise<{ readonly out: string; readonly exitCode: number }>((resolve) => {
              let out = "";
              pty.onData((d) => {
                out += d;
              });
              pty.onExit((ev) => resolve({ out: out.trim(), exitCode: ev.exitCode }));
            }),
        );
        expect(ptyRetries).toBe(1);
        expect(ptyOut).toEqual({ out: "pty-after-504", exitCode: 0 });

        // 2e. Max 1 recovery retry (two consecutive 502s fail cleanly without looping).
        scriptedRejects.push("HTTP/1.1 502 Bad Gateway", "HTTP/1.1 502 Bad Gateway");
        let boundedRetries = 0;
        const boundedErr = yield* Effect.promise(() =>
          runRemoteCommand(
            target,
            {
              command: "sh",
              args: ["-c", "echo never"],
              cwd: "/t3/worktrees/w1",
              cgroup: "work",
            },
            {
              onTransientConnectError: async () => {
                boundedRetries += 1;
                return target;
              },
            },
          ).then(
            () => null,
            (err: unknown) => err,
          ),
        );
        expect(boundedRetries).toBe(1);
        expect(isTransientRelayConnectError(boundedErr)).toBe(true);

        // 2f. Pre-spawn signal/abort during recovery suppresses retry (never spawns after cancel).
        scriptedRejects.push("HTTP/1.1 502 Bad Gateway");
        const recoveryEntered = Promise.withResolvers<void>();
        const releaseRecovery = Promise.withResolvers<void>();
        const spawnsBeforeAbort = agent.state.spawns.length;
        const abortedChild = spawnRemoteNodeChildProcess(
          target,
          {
            command: "sh",
            args: ["-c", "echo must-not-spawn"],
            cwd: "/t3/worktrees/w1",
            cgroup: "ai-cli",
          },
          undefined,
          {
            onTransientConnectError: async () => {
              recoveryEntered.resolve();
              await releaseRecovery.promise;
              return target;
            },
          },
        );
        const abortedExit = new Promise<{
          readonly code: number | null;
          readonly signal: NodeJS.Signals | null;
        }>((resolve) => {
          abortedChild.once("exit", (code, signal) => resolve({ code, signal }));
        });
        yield* Effect.promise(() => recoveryEntered.promise);
        abortedChild.kill("SIGTERM");
        releaseRecovery.resolve();
        const abortResult = yield* Effect.promise(() => abortedExit);
        expect(abortResult.signal).toBe("SIGTERM");
        expect(agent.state.spawns.length).toBe(spawnsBeforeAbort);

        // Already-aborted AbortSignal exits without calling recovery or spawning.
        const alreadyAbortedChild = spawnRemoteNodeChildProcess(
          target,
          {
            command: "sh",
            args: ["-c", "echo never-aborted"],
            cwd: "/t3/worktrees/w1",
            cgroup: "ai-cli",
          },
          AbortSignal.abort(),
          {
            onTransientConnectError: async () => {
              throw new Error("should not invoke recovery on aborted signal");
            },
          },
        );
        const alreadyAbortedExit = yield* Effect.promise(
          () =>
            new Promise<{ readonly signal: NodeJS.Signals | null }>((resolve) => {
              alreadyAbortedChild.once("error", () => {});
              alreadyAbortedChild.once("exit", (_code, signal) => resolve({ signal }));
            }),
        );
        expect(alreadyAbortedExit.signal).toBe("SIGTERM");
        expect(agent.state.spawns.length).toBe(spawnsBeforeAbort);

        // 2g. Post-spawn upgrade 502 (after procId was already created) NEVER retries /proc/spawn.
        scriptedRejects.push(null, "HTTP/1.1 502 Bad Gateway");
        let postSpawnRetries = 0;
        const spawnsBeforePostFail = agent.state.spawns.length;
        const postSpawnErr = yield* Effect.promise(() =>
          runRemoteCommand(
            target,
            {
              command: "sh",
              args: ["-c", "echo once-only"],
              cwd: "/t3/worktrees/w1",
              cgroup: "work",
            },
            {
              onTransientConnectError: async () => {
                postSpawnRetries += 1;
                return target;
              },
            },
          ).then(
            () => null,
            (err: unknown) => err,
          ),
        );
        expect(postSpawnErr).toBeInstanceOf(Error);
        expect(postSpawnRetries).toBe(0);
        expect(agent.state.spawns.length).toBe(spawnsBeforePostFail + 1);

        // 2h. runRemoteCommand pauses timeoutMs during 412 and 502 recovery and restarts a fresh
        //     timer for the retried spawn (prevents slow re-bootstrap/EC2 start from triggering SIGKILL).
        yield* Effect.acquireRelease(
          Effect.sync(() => vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })),
          () => Effect.sync(() => vi.useRealTimers()),
        );

        // 412 recovery longer than timeoutMs=200 still succeeds with exit code 0.
        agent.simulateReboot();
        const rec412Entered = Promise.withResolvers<void>();
        const release412 = Promise.withResolvers<void>();
        const cmd412Promise = runRemoteCommand(
          target,
          {
            command: "sh",
            args: ["-c", "echo slow-412-ok"],
            cwd: "/t3/worktrees/w1",
            cgroup: "work",
            timeoutMs: 200,
          },
          {
            onNotBootstrapped: async () => {
              rec412Entered.resolve();
              await release412.promise;
              await agentBootstrap(target, { secrets: { "ai-proxy.token": "tok-412" } });
              return target;
            },
          },
        );
        yield* Effect.promise(() => rec412Entered.promise);
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(500));
        release412.resolve();
        const slow412Res = yield* Effect.promise(() => cmd412Promise);
        expect(slow412Res.timedOut).toBe(false);
        expect(slow412Res.code).toBe(0);
        expect(slow412Res.stdout.trim()).toBe("slow-412-ok");

        // 502 recovery longer than timeoutMs=200 still succeeds with exit code 0.
        scriptedRejects.push("HTTP/1.1 502 Bad Gateway");
        const rec502Entered = Promise.withResolvers<void>();
        const release502 = Promise.withResolvers<void>();
        const cmd502Promise = runRemoteCommand(
          target,
          {
            command: "sh",
            args: ["-c", "echo slow-502-ok"],
            cwd: "/t3/worktrees/w1",
            cgroup: "work",
            timeoutMs: 200,
          },
          {
            onTransientConnectError: async () => {
              rec502Entered.resolve();
              await release502.promise;
              return target;
            },
          },
        );
        yield* Effect.promise(() => rec502Entered.promise);
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(500));
        release502.resolve();
        const slow502Res = yield* Effect.promise(() => cmd502Promise);
        expect(slow502Res.timedOut).toBe(false);
        expect(slow502Res.code).toBe(0);
        expect(slow502Res.stdout.trim()).toBe("slow-502-ok");

        // Fresh restarted timer still enforces timeoutMs on a genuinely hung retried command.
        scriptedRejects.push("HTTP/1.1 502 Bad Gateway");
        const recHangEntered = Promise.withResolvers<void>();
        const releaseHang = Promise.withResolvers<void>();
        const retrySpawned = Promise.withResolvers<void>();
        const hangPromise = runRemoteCommand(
          target,
          {
            command: "sh",
            args: ["-c", "sleep 60"],
            cwd: "/t3/worktrees/w1",
            cgroup: "work",
            timeoutMs: 200,
            onSpawn: () => retrySpawned.resolve(),
          },
          {
            onTransientConnectError: async () => {
              recHangEntered.resolve();
              await releaseHang.promise;
              return target;
            },
          },
        );
        yield* Effect.promise(() => recHangEntered.promise);
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(500));
        releaseHang.resolve();
        yield* Effect.promise(() => retrySpawned.promise);
        yield* Effect.promise(() => vi.advanceTimersByTimeAsync(250));
        const hangRes = yield* Effect.promise(() => hangPromise);
        expect(hangRes.timedOut).toBe(true);
        expect(hangRes.signal).toBe("SIGKILL");
      }),
  );

  it.effect(
    "enables 15s TCP keepalive on direct and relay upgraded /proc/stdio sockets and recognizes ETIMEDOUT as a transient relay/connect error (AI-770)",
    () =>
      Effect.gen(function* () {
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-keepalive-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const pair = ensureSessionBoxKeyPair(NodePath.join(tmp, "ed25519.pem"));
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-keepalive",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: NodePath.join(tmp, "fs"),
              initialBootstrapped: true,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const agentPort = Number.parseInt(new URL(agent.url).port, 10);
        const relay = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockRelayConnectProxy({
              onConnect: () => ({ targetHost: "127.0.0.1", targetPort: agentPort }),
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );

        const keepAliveCalls: Array<{
          readonly enable: boolean | undefined;
          readonly initialDelay: number | undefined;
        }> = [];
        const origSetKeepAlive = NodeNet.Socket.prototype.setKeepAlive;
        const keepAliveSpy = vi
          .spyOn(NodeNet.Socket.prototype, "setKeepAlive")
          .mockImplementation(function (
            this: NodeNet.Socket,
            enable?: boolean,
            initialDelay?: number,
          ) {
            keepAliveCalls.push({ enable, initialDelay });
            return origSetKeepAlive.call(this, enable, initialDelay);
          });
        yield* Effect.addFinalizer(() => Effect.sync(() => keepAliveSpy.mockRestore()));

        // Direct upgraded /proc/stdio socket enables setKeepAlive(true, 15_000).
        const directTarget: SessionBoxTarget = {
          boxId: "box-keepalive",
          client: "usa-rs",
          privateIp: null,
          directEndpoint: agent.url,
          relayProxyUrl: null,
          privateKey: pair.privateKey,
        };
        keepAliveCalls.length = 0;
        const directRes = yield* Effect.promise(() =>
          runRemoteCommand(directTarget, {
            command: "sh",
            args: ["-c", "echo direct-keepalive"],
            cwd: "/t3/worktrees/w1",
            cgroup: "work",
          }),
        );
        expect(directRes.code).toBe(0);
        expect(directRes.stdout.trim()).toBe("direct-keepalive");
        // Both /proc/spawn and the upgraded /proc/stdio socket call setKeepAlive(true, 15_000).
        expect(
          keepAliveCalls.filter((c) => c.enable === true && c.initialDelay === 15_000).length,
        ).toBeGreaterThanOrEqual(2);

        // Relay-CONNECT upgraded /proc/stdio socket also enables setKeepAlive(true, 15_000).
        const relayTarget: SessionBoxTarget = {
          boxId: "box-keepalive",
          client: "usa-rs",
          privateIp: "172.31.10.99",
          directEndpoint: null,
          relayProxyUrl: relay.url,
          privateKey: pair.privateKey,
        };
        keepAliveCalls.length = 0;
        const relayRes = yield* Effect.promise(() =>
          runRemoteCommand(relayTarget, {
            command: "sh",
            args: ["-c", "echo relay-keepalive"],
            cwd: "/t3/worktrees/w1",
            cgroup: "work",
          }),
        );
        expect(relayRes.code).toBe(0);
        expect(relayRes.stdout.trim()).toBe("relay-keepalive");
        expect(
          keepAliveCalls.filter((c) => c.enable === true && c.initialDelay === 15_000).length,
        ).toBeGreaterThanOrEqual(2);

        // ETIMEDOUT is classified as transient relay/connect error (both message and cause.code).
        expect(
          isTransientRelayConnectError(
            new RemoteSessionTransportError({
              operation: "POST /secrets/sync",
              boxId: "box-keepalive",
              reason: "connect ETIMEDOUT 172.31.10.99:7051",
            }),
          ),
        ).toBe(true);
        const etimedoutCause = Object.assign(new Error("timed out"), { code: "ETIMEDOUT" });
        expect(
          isTransientRelayConnectError(
            new RemoteSessionTransportError({
              operation: "POST /secrets/sync",
              boxId: "box-keepalive",
              reason: "socket error",
              cause: etimedoutCause,
            }),
          ),
        ).toBe(true);
      }),
  );
});
