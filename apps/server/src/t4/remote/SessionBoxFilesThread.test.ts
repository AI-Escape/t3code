// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-fetch -- real files, a real port and threads.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import type * as NodeWorkerThreads from "node:worker_threads";

import { describe, expect, it } from "vite-plus/test";

import { SessionBoxFilesThread, type TokenRefusal } from "./SessionBoxFilesThread.ts";
import type { BoxFileRoute, SessionBoxFilesOptions } from "./sessionBoxFiles.ts";
import { fileSyncBody, untilInTurn } from "./sessionBoxFiles.testkit.ts";
import { inFileTurn, replaceFile, withCopySlot } from "./sessionBoxFileWrites.ts";
import { boxFile, withoutBytes } from "./SessionBoxMockAgent.testkit.ts";

const HOUR_MS = 3_600_000;
const NOW_MS = Date.parse("2026-12-29T12:00:00.000Z");
const signal = new AbortController().signal;

/** A file thread with its port open, on a home folder of its own. */
async function startThread(options: Omit<SessionBoxFilesOptions, "homeDir" | "listDir"> = {}) {
  const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-box-files-thread-"));
  const homeDir = NodePath.join(tmp, "home");
  const listDir = NodePath.join(tmp, "home-files");
  const logged: Array<string> = [];
  const keptLines: Array<unknown> = [];
  const asked: Array<string> = [];
  let refusal: TokenRefusal = null;
  let onLog = (_message: string) => {};
  const thread = new SessionBoxFilesThread(
    { ...options, homeDir, listDir },
    (_level, message, fields) => {
      logged.push(message);
      if (message.startsWith("t4 session box sent older files")) keptLines.push(fields);
      onLog(message);
    },
  );
  let current: NodeWorkerThreads.Worker;
  const keepCurrent = (worker: NodeWorkerThreads.Worker) => {
    current = worker;
  };
  process.on("worker", keepCurrent);
  const port = await thread.openPort({
    host: "127.0.0.1",
    port: 0,
    checkToken: async (token) => {
      asked.push(token);
      return refusal;
    },
  });
  const atHome = (path: string) => NodePath.join(homeDir, path);
  NodeFS.mkdirSync(listDir);
  return {
    thread,
    logged,
    keptLines,
    asked,
    atHome,
    /** Where T3 notes the files that this box sent. */
    sentList: (boxId: string) => NodePath.join(listDir, `${boxId}.sent`),
    readHome: (path: string) => NodeFS.readFileSync(atHome(path), "utf8"),
    setRefusal: (next: TokenRefusal) => {
      refusal = next;
    },
    /** As a request that came in on T3's own port. */
    take: (route: BoxFileRoute, body: Buffer) => thread.take(route, new Uint8Array(body), signal),
    post: async (route: BoxFileRoute, body: Buffer, token = "box", dropped = signal) => {
      const response = await fetch(`http://127.0.0.1:${port}/api/t4/internal/${route}`, {
        method: "POST",
        headers: { authorization: `Bearer ${token}` },
        body: new Uint8Array(body),
        signal: dropped,
      });
      return { status: response.status, body: await response.text() };
    },
    /** Resolves once the next thread has the port again. */
    killThread: async () => {
      const isBack = new Promise<void>((resolve) => {
        onLog = (message) => message === PORT_OPEN && resolve();
      });
      await current.terminate();
      return { isBack };
    },
    [Symbol.asyncDispose]: async () => {
      await thread.close();
      process.off("worker", keepCurrent);
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    },
  };
}
const PORT_OPEN = "t4 session box files come in on a port of their own";

const untilWriteBegins = (folder: string) =>
  new Promise<void>((resolve) => {
    const watcher = NodeFS.watch(folder, () => {
      watcher.close();
      resolve();
    });
  });
const LARGE = "a line of a log\n".repeat((24 * 1024 * 1024) / 16);

const artifact = (rel: string, text: string) =>
  fileSyncBody("box-1", [boxFile("artifacts", rel, text)]);
const answered = (...states: ReadonlyArray<string>) => ({
  status: 200,
  body: JSON.stringify({ ok: true, results: states.map((state) => ({ state })) }),
});

describe("the thread that takes files from Session Boxes (AI-923)", () => {
  it("writes one file in the order it was asked for and two files at most, whichever thread writes", async () => {
    await using box = await startThread();
    const report = box.atHome("artifacts/AI-1/report.txt");
    NodeFS.mkdirSync(NodePath.dirname(report), { recursive: true });
    const events: Array<string> = [];

    const pulled = Promise.withResolvers<void>();
    const older = inFileTurn(report, async () => {
      await pulled.promise;
      await replaceFile(report, "pulled before", 0o644);
      events.push("older");
    });
    const newer = box.post("file-sync", artifact("AI-1/report.txt", "newest")).then((answer) => {
      events.push("newer");
      return answer;
    });
    // The other slot is free, so another file does not wait for this one.
    expect(await box.post("file-sync", artifact("AI-1/other.txt", "other"))).toEqual(
      answered("ok"),
    );
    pulled.resolve();
    await older;
    expect(await newer).toEqual(answered("ok"));
    expect(box.readHome("artifacts/AI-1/report.txt")).toBe("newest");

    const copied = Promise.withResolvers<void>();
    const copies = [1, 2].map(() => withCopySlot(() => copied.promise));
    const third = box.take("file-sync", artifact("AI-1/third.txt", "third"));
    await untilInTurn(box.atHome("artifacts/AI-1/third.txt"));
    const after = inFileTurn(box.atHome("artifacts/AI-1/third.txt"), async () => {
      events.push(`after ${box.readHome("artifacts/AI-1/third.txt")}`);
    });
    expect((await box.post("file-sync", Buffer.from("no list"))).status).toBe(400);
    expect(NodeFS.existsSync(box.atHome("artifacts/AI-1/third.txt"))).toBe(false);
    copied.resolve();
    await Promise.all(copies);
    expect(await third).toEqual(answered("ok"));
    await after;
    expect(events).toEqual(["older", "newer", "after third"]);
  });

  it("stops once the write that began is done; one still in line never begins and is never ok (AI-834)", async () => {
    await using box = await startThread();
    const waiting = box.atHome("artifacts/AI-1/waiting.txt");
    NodeFS.mkdirSync(NodePath.dirname(waiting), { recursive: true });
    const isOver = Promise.withResolvers<void>();
    const held = inFileTurn(waiting, () => isOver.promise);
    const inLine = Promise.allSettled([
      box.take("file-sync", artifact("AI-1/waiting.txt", "never")),
      box.post("file-sync", artifact("AI-1/waiting.txt", "never")),
    ]);

    const began = untilWriteBegins(NodePath.dirname(waiting));
    const begun = box.take("file-sync", artifact("AI-1/large.log", LARGE));
    await began;
    const closed = box.thread.close();

    expect(await begun).toEqual(answered("ok"));
    for (const { status } of await inLine) expect(status).toBe("rejected");
    await closed;
    isOver.resolve();
    await held;
    expect(NodeFS.readdirSync(NodePath.dirname(waiting))).toEqual(["large.log"]);
    expect(box.readHome("artifacts/AI-1/large.log") === LARGE).toBe(true);
    await expect(box.take("file-sync", artifact("AI-1/late.txt", "late"))).rejects.toThrow();
  });

  it("notes the file of a dropped connection before it stops (AI-964)", async () => {
    await using box = await startThread();
    const folder = box.atHome("artifacts/AI-1");
    NodeFS.mkdirSync(folder, { recursive: true });
    const began = untilWriteBegins(folder);
    const dropped = new AbortController();
    const request = Promise.allSettled([
      box.post("file-sync", artifact("AI-1/large.log", LARGE), "box", dropped.signal),
    ]);
    await began;
    dropped.abort();
    await request;
    await box.thread.close();
    expect(NodeFS.readFileSync(box.sentList("box-1"), "utf8")).toContain("AI-1/large.log");
  });

  it("gives back a turn that comes just as the request is given up (AI-964)", async () => {
    await using box = await startThread();
    const report = box.atHome("artifacts/AI-1/report.txt");
    const copied = Promise.withResolvers<void>();
    const copies = [1, 2].map(() => withCopySlot(() => copied.promise));
    const gaveUp = new AbortController();
    const body = new Uint8Array(artifact("AI-1/report.txt", "given up"));
    const request = box.thread.take("file-sync", body, gaveUp.signal);
    await untilInTurn(report);
    // The turn comes in this thread before the other one can say that it is given up.
    copied.resolve();
    gaveUp.abort();
    await expect(request).rejects.toThrow();
    await Promise.all(copies);
    // Needs the file and both slots.
    await inFileTurn(report, () => withCopySlot(async () => undefined));
    expect(NodeFS.existsSync(report)).toBe(false);
  });

  it("starts again after it died: no false ok, the lines move on, the same port, the same box", async () => {
    await using box = await startThread();
    const onDisk = (name: string) => box.atHome(`private/AI-1/${name}`);
    NodeFS.mkdirSync(box.atHome("private/AI-1"), { recursive: true });
    for (const name of ["plan.md", "own.md", "placed.md"]) {
      NodeFS.writeFileSync(onDisk(name), "newer on mserv");
      NodeFS.utimesSync(onDisk(name), NOW_MS / 1000, NOW_MS / 1000);
    }
    const old = (name: string) =>
      boxFile("private", `AI-1/${name}`, "older", { mtimeMs: NOW_MS - HOUR_MS });
    await box.thread.boxStarts("box-old-disk", "its own");
    await box.thread.boxStarts("box-new-disk", "new");
    await box.thread.placing("box-new-disk", ["AI-1/placed.md"], "before");

    const copied = Promise.withResolvers<void>();
    const copy = withCopySlot(() => copied.promise);
    // Nobody reads this pipe yet, so the thread has the other slot and this turn when it dies.
    const held = box.sentList("box-held");
    NodeChildProcess.execFileSync("mkfifo", [held]);
    const holding = box.take(
      "file-sync",
      fileSyncBody("box-held", [boxFile("artifacts", "AI-1/held.txt", "held")]),
    );
    await untilInTurn(held);
    const report = box.atHome("artifacts/AI-1/report.txt");
    const cutOff = Promise.allSettled([
      holding,
      box.take("file-sync", artifact("AI-1/report.txt", "lost")),
      box.post("file-sync", artifact("AI-1/report.txt", "lost")),
    ]);
    await untilInTurn(report);
    const turnsCame = [held, report].map((path) => inFileTurn(path, async () => undefined));
    const killed = box.killThread();
    // The thread ends once the call that it is in does.
    const { O_RDONLY, O_NONBLOCK } = NodeFS.constants;
    const reader = await NodeFS.promises.open(held, O_RDONLY | O_NONBLOCK);
    const { isBack } = await killed;
    for (const { status } of await cutOff) expect(status).toBe("rejected");
    await Promise.all(turnsCame);
    await reader.close();
    copied.resolve();
    await copy;
    expect(NodeFS.existsSync(report)).toBe(false);

    await isBack;
    expect(box.logged).toEqual([
      PORT_OPEN,
      "t4 session box file thread stopped; T3 starts it again",
      PORT_OPEN,
    ]);
    expect(await box.post("file-sync", artifact("AI-1/report.txt", "sent again"))).toEqual(
      answered("ok"),
    );
    expect(await box.post("file-sync", fileSyncBody("box-old-disk", [old("plan.md")]))).toEqual(
      answered("kept"),
    );
    expect(
      await box.post("file-sync", fileSyncBody("box-new-disk", [old("placed.md"), old("own.md")])),
    ).toEqual(answered("kept", "ok"));
    expect(
      ["plan.md", "placed.md", "own.md"].map((name) => box.readHome(`private/AI-1/${name}`)),
    ).toEqual(["newer on mserv", "newer on mserv", "older"]);
  });

  it("leaves a newer file when a box marks what it sends as from before its start, in both folders (AI-905)", async () => {
    await using box = await startThread();
    const areas = ["artifacts", "private"] as const;
    // T3 heard of no start, as after a restart of its own while the box sends its files.
    for (const area of areas) {
      const at = (name: string) => box.atHome(`${area}/AI-1/${name}`);
      NodeFS.mkdirSync(box.atHome(`${area}/AI-1`), { recursive: true });
      for (const [name, atMs] of [
        ["newer.txt", NOW_MS + HOUR_MS],
        ["older.txt", NOW_MS - HOUR_MS],
      ] as const) {
        NodeFS.writeFileSync(at(name), "on mserv");
        NodeFS.utimesSync(at(name), atMs / 1000, atMs / 1000);
      }
      const marked = (name: string) =>
        boxFile(area, `AI-1/${name}`, "from before", { mtimeMs: NOW_MS, fromBefore: true });
      const send = (...files: Parameters<typeof fileSyncBody>[1]) =>
        box.post("file-sync", fileSyncBody("box-1", files));

      const [newer, older] = [marked("newer.txt"), marked("older.txt")];
      expect(await send(withoutBytes(newer), newer, withoutBytes(older), older)).toEqual(
        answered("kept", "kept", "send", "ok"),
      );
      const { bytes, ...sent } = newer;
      const single = await box.post(
        area === "private" ? "private-sync" : "artifact-sync",
        Buffer.from(
          JSON.stringify({ ...sent, boxId: "box-1", contentB64: bytes.toString("base64") }),
        ),
      );
      expect(single).toEqual({
        status: 200,
        body: JSON.stringify({ ok: true, path: at("newer.txt"), size: "on mserv".length }),
      });
      expect(box.readHome(`${area}/AI-1/newer.txt`)).toBe("on mserv");
      expect(box.readHome(`${area}/AI-1/older.txt`)).toBe("from before");
      // An artifact has the time it arrived here, a private file its own.
      expect(NodeFS.statSync(at("older.txt")).mtimeMs === NOW_MS).toBe(area === "private");

      const unpacked = boxFile(area, "AI-1/newer.txt", "unpacked", { mtimeMs: NOW_MS - HOUR_MS });
      expect(await send(withoutBytes(unpacked), unpacked)).toEqual(answered("send", "ok"));
      expect(box.readHome(`${area}/AI-1/newer.txt`)).toBe("unpacked");
      // A box from before the mark sends no time for an artifact either.
      expect(await send(boxFile(area, "AI-1/newer.txt", "older box"))).toEqual(answered("ok"));
    }

    // Only ~/private remembers the start: the first content of an artifact is no old copy by itself.
    await box.thread.boxStarts("box-1", "its own");
    const first = areas.map((area) =>
      boxFile(area, "AI-1/newer.txt", "first content", { mtimeMs: NOW_MS - HOUR_MS }),
    );
    expect(await box.post("file-sync", fileSyncBody("box-1", first))).toEqual(
      answered("ok", "kept"),
    );

    await box.thread.close();
    expect(box.keptLines).toEqual([
      {
        boxId: "box-1",
        count: 2,
        names: ["~/artifacts/AI-1/newer.txt", "~/private/AI-1/newer.txt"],
      },
    ]);
  });

  it("takes a session's own old-dated ~/private file after a start on its own disk, and none that T3 put there (AI-905)", async () => {
    await using box = await startThread();
    const names = ["listed.csv", "single.csv", "later.csv", "placed.md", "changed.md", "plan.md"];
    NodeFS.mkdirSync(box.atHome("private/AI-1"), { recursive: true });
    for (const name of names) {
      const path = box.atHome(`private/AI-1/${name}`);
      NodeFS.writeFileSync(path, "newer on mserv");
      NodeFS.utimesSync(path, NOW_MS / 1000, NOW_MS / 1000);
    }
    const old = (name: string, text: string, fromBefore?: boolean) =>
      boxFile("private", `AI-1/${name}`, text, {
        mtimeMs: NOW_MS - HOUR_MS,
        ...(fromBefore === undefined ? {} : { fromBefore }),
      });
    const send = (...files: Parameters<typeof fileSyncBody>[1]) =>
      box.post("file-sync", fileSyncBody("box-1", files));
    const onMserv = (name: string) => box.readHome(`private/AI-1/${name}`);
    await box.thread.boxStarts("box-1", "its own");
    for (const when of ["before", "after"] as const) {
      await box.thread.placing("box-1", ["AI-1/placed.md", "AI-1/changed.md"], when);
    }

    const listed = old("listed.csv", "unpacked", false);
    expect(await send(withoutBytes(listed), listed)).toEqual(answered("send", "ok"));
    expect(onMserv("listed.csv")).toBe("unpacked");
    const { bytes, ...sent } = old("single.csv", "unpacked", false);
    const single = { ...sent, boxId: "box-1", contentB64: bytes.toString("base64") };
    expect((await box.post("private-sync", Buffer.from(JSON.stringify(single)))).status).toBe(200);
    expect(onMserv("single.csv")).toBe("unpacked");

    // The box cannot tell T3's file from one the session made; only the next content is a change.
    const changed = old("changed.md", "placed by T3", false);
    expect(await send(withoutBytes(changed), changed)).toEqual(answered("kept", "kept"));
    expect(await send(old("changed.md", "put back", false))).toEqual(answered("ok"));
    // An older box does not say which files are new.
    expect(await send(old("plan.md", "first"))).toEqual(answered("kept"));
    expect(await send(old("plan.md", "second"))).toEqual(answered("ok"));

    const { isBack } = await box.killThread();
    await isBack;
    expect(
      await send(old("placed.md", "placed by T3", false), old("later.csv", "unpacked", false)),
    ).toEqual(answered("kept", "ok"));
    expect(names.map(onMserv)).toEqual([
      "unpacked",
      "unpacked",
      "unpacked",
      "newer on mserv",
      "put back",
      "second",
    ]);
  });

  it("asks about a good token once while it is remembered, and about a bad one every time", async () => {
    await using box = await startThread();
    const body = artifact("AI-1/a.txt", "a");
    const statuses = async (token: string) => {
      const both = await Promise.all([1, 2].map(() => box.post("file-sync", body, token)));
      return [...both, await box.post("file-sync", body, token)].map(({ status }) => status);
    };
    expect(await statuses("good")).toEqual([200, 200, 200]);
    expect(box.asked).toEqual(["good"]);
    box.setRefusal({ status: 401, error: "unauthorized" });
    for (let time = 0; time < 2; time += 1) {
      expect(await box.post("file-sync", body, "bad")).toEqual({
        status: 401,
        body: '{"error":"unauthorized"}',
      });
    }
    expect(box.asked).toEqual(["good", "bad", "bad"]);

    await using forgetful = await startThread({ tokenGoodForMs: 0 });
    expect((await forgetful.post("file-sync", body, "good")).status).toBe(200);
    forgetful.setRefusal({ status: 403, error: "needs orchestration:operate" });
    expect((await forgetful.post("file-sync", body, "good")).status).toBe(403);
  });
});
