// oxlint-disable effecttsgo/global-timers -- a thread that died starts again outside any Effect scope.
/**
 * t4 fork (AI-923): the thread that takes files from Session Boxes, as the main thread sees it. Not a
 * process: it ends with T3, and `t4-shield` would put a process among the agents.
 */
import * as NodeWorkerThreads from "node:worker_threads";

import type {
  BoxFileRoute,
  BoxFilesAnswer,
  BoxStart,
  FilesLog,
  SessionBoxFilesOptions,
} from "./sessionBoxFiles.ts";
import { takeTurn } from "./sessionBoxFileWrites.ts";
import type { FindHomeFiles, FoundHomeFiles, SaveHomeFileList } from "./sessionBoxHomeFileList.ts";

/** Why a token may not send files, as the HTTP answer. Null when it may. */
export type TokenRefusal = { readonly status: number; readonly error: string } | null;

export interface BoxFilesPort {
  readonly host: string | undefined;
  /** 0 takes any free port. */
  readonly port: number;
  readonly checkToken: (token: string) => Promise<TokenRefusal>;
}

export interface BoxFilesThreadData extends SessionBoxFilesOptions {
  readonly boxes: ReadonlyMap<string, BoxStart>;
}

export type BoxFilesThreadMessage =
  | {
      readonly type: "take";
      readonly id: number;
      readonly route: BoxFileRoute;
      readonly body: Uint8Array;
    }
  | { readonly type: "give-up"; readonly id: number }
  | {
      readonly type: "box-starts";
      readonly id: number;
      readonly boxId: string;
      readonly start: BoxStart;
    }
  | {
      readonly type: "placing";
      readonly id: number;
      readonly boxId: string;
      readonly rels: ReadonlyArray<string>;
    }
  | { readonly type: "box-gone"; readonly boxId: string }
  | { readonly type: "save-list"; readonly id: number; readonly input: SaveHomeFileList }
  | { readonly type: "find-files"; readonly id: number; readonly input: FindHomeFiles }
  | { readonly type: "listen"; readonly host: string | undefined; readonly port: number }
  | { readonly type: "token-checked"; readonly id: number; readonly refusal: TokenRefusal }
  | { readonly type: "turn"; readonly id: number }
  | { readonly type: "close" };

export type BoxFilesThreadReply =
  | { readonly type: "answer"; readonly id: number; readonly answer: BoxFilesAnswer | null }
  | {
      readonly type: "list-answer";
      readonly id: number;
      /** Null when a list was saved, or when it failed. */
      readonly found: FoundHomeFiles | null;
      readonly failure: string | null;
    }
  | { readonly type: "check-token"; readonly id: number; readonly token: string }
  | { readonly type: "take-turn"; readonly id: number; readonly filePath: string | undefined }
  | { readonly type: "end-turn"; readonly id: number }
  | { readonly type: "listening"; readonly port: number | null }
  | {
      readonly type: "log";
      readonly level: "info" | "warning";
      readonly message: string;
      readonly fields: Record<string, unknown>;
    };

// The build bundles this module into `dist/` itself and keeps the worker, an entry, in
// `dist/t4/remote/`.
const workerUrl = new URL(
  import.meta.url.endsWith(".ts")
    ? "./session-box-files-worker.ts"
    : "./t4/remote/session-box-files-worker.mjs",
  import.meta.url,
);

// The first one starts again at once. One that dies every time must not keep T3 busy.
const STEADY_MS = 60_000;
const RESTART_STEP_MS = 1_000;
const RESTART_MAX_MS = 60_000;

export class SessionBoxFilesThread {
  private readonly options: SessionBoxFilesOptions;
  private readonly log: FilesLog;
  /** What the next thread must know before it takes a file. */
  private readonly boxes = new Map<string, BoxStart & { readonly placed: Set<string> }>();
  private readonly waiting = new Map<number, PromiseWithResolvers<BoxFilesAnswer | null>>();
  private readonly waitingForList = new Map<number, PromiseWithResolvers<FoundHomeFiles | null>>();
  /** The thread's turns, held and waiting. */
  private readonly turns = new Map<number, ReturnType<typeof takeTurn>>();
  private nextId = 0;
  private worker: NodeWorkerThreads.Worker | null = null;
  private quickDeaths = 0;
  private restart: ReturnType<typeof setTimeout> | null = null;
  private port: BoxFilesPort | null = null;
  private opened = Promise.withResolvers<number | null>();
  private closed: Promise<void> | null = null;

  constructor(options: SessionBoxFilesOptions, log: FilesLog) {
    this.options = options;
    this.log = log;
  }

  private post(message: BoxFilesThreadMessage, transfer?: ReadonlyArray<ArrayBuffer>) {
    this.worker?.postMessage(message, transfer);
  }

  private start() {
    const startedAt = performance.now();
    const data: BoxFilesThreadData = { ...this.options, boxes: this.boxes };
    const worker = new NodeWorkerThreads.Worker(workerUrl, {
      workerData: data,
      name: "t4-box-files",
    });
    this.worker = worker;
    worker.unref();
    let reason = "";
    worker.on("error", (cause) => {
      reason = cause instanceof Error ? cause.message : String(cause);
    });
    worker.on("exit", (code) => {
      this.worker = null;
      for (const calls of [this.waiting, this.waitingForList]) {
        for (const call of calls.values()) call.reject(new Error("The file thread stopped."));
        calls.clear();
      }
      // Only now is the last thing it wrote on the disk.
      for (const turn of this.turns.values()) turn.end();
      this.turns.clear();
      if (this.closed !== null) return;
      if (performance.now() - startedAt >= STEADY_MS) this.quickDeaths = 0;
      this.log("warning", "t4 session box file thread stopped; T3 starts it again", {
        reason: reason || `exit code ${code}`,
      });
      this.restart = setTimeout(
        () => {
          this.restart = null;
          this.start();
        },
        Math.min(this.quickDeaths * RESTART_STEP_MS, RESTART_MAX_MS),
      );
      this.restart.unref();
      this.quickDeaths += 1;
    });
    worker.on("message", (reply: BoxFilesThreadReply) => this.receive(reply));
    if (this.port !== null) this.listen(this.port);
  }

  private receive(reply: BoxFilesThreadReply) {
    switch (reply.type) {
      case "answer": {
        this.waiting.get(reply.id)?.resolve(reply.answer);
        this.waiting.delete(reply.id);
        return;
      }
      case "list-answer": {
        const call = this.waitingForList.get(reply.id);
        this.waitingForList.delete(reply.id);
        if (reply.failure === null) call?.resolve(reply.found);
        else call?.reject(new Error(reply.failure));
        return;
      }
      case "check-token": {
        const tell = (refusal: TokenRefusal) =>
          this.post({ type: "token-checked", id: reply.id, refusal });
        this.port!.checkToken(reply.token).then(tell, () =>
          tell({ status: 500, error: "t4 api request failed" }),
        );
        return;
      }
      case "take-turn": {
        const { id } = reply;
        const turn = takeTurn(reply.filePath);
        this.turns.set(id, turn);
        void turn.came.then(() => this.post({ type: "turn", id }));
        return;
      }
      case "end-turn": {
        this.turns.get(reply.id)?.end();
        this.turns.delete(reply.id);
        return;
      }
      case "listening": {
        // The next thread takes the same port, also when this one got a free one.
        if (this.port !== null && reply.port !== null) {
          this.port = { ...this.port, port: reply.port };
        }
        this.opened.resolve(reply.port);
        return;
      }
      case "log":
        this.log(reply.level, reply.message, reply.fields);
    }
  }

  private listen({ host, port }: BoxFilesPort) {
    this.post({ type: "listen", host, port });
  }

  /** Resolves with the thread's answer, null for a message that only tells it something. */
  private ask(
    message: (id: number) => BoxFilesThreadMessage,
    transfer?: ReadonlyArray<ArrayBuffer>,
  ): { readonly id: number; readonly answer: Promise<BoxFilesAnswer | null> } {
    const id = this.nextId++;
    const answer = Promise.withResolvers<BoxFilesAnswer | null>();
    this.waiting.set(id, answer);
    this.post(message(id), transfer);
    return { id, answer: answer.promise };
  }

  /** Once it resolves, the thread knows. One that dies meanwhile does no harm: the next starts with it. */
  private async tell(message: (id: number) => BoxFilesThreadMessage) {
    if (this.worker !== null) await this.ask(message).answer.catch(() => undefined);
  }

  /** Takes the files boxes send on `port` from now on. Null when the port is not free. */
  openPort(port: BoxFilesPort): Promise<number | null> {
    this.port = port;
    if (this.worker !== null) this.listen(port);
    else if (this.restart === null && this.closed === null) this.start();
    return this.opened.promise;
  }

  private startIfNeeded() {
    if (this.closed !== null || this.restart !== null) throw new Error("The file thread is off.");
    if (this.worker === null) this.start();
  }

  private askAboutList(
    message: (id: number) => BoxFilesThreadMessage,
    transfer?: ReadonlyArray<ArrayBuffer>,
  ): Promise<FoundHomeFiles | null> {
    this.startIfNeeded();
    const id = this.nextId++;
    const answer = Promise.withResolvers<FoundHomeFiles | null>();
    this.waitingForList.set(id, answer);
    this.post(message(id), transfer);
    return answer.promise;
  }

  /** Rejects when the list is not saved. */
  async saveList(input: SaveHomeFileList): Promise<void> {
    const numbers = Object.values(input.folders).flatMap((folder) =>
      folder === null ? [] : [folder.held.numbers.buffer],
    );
    await this.askAboutList((id) => ({ type: "save-list", id, input }), numbers);
  }

  async findListed(input: FindHomeFiles): Promise<FoundHomeFiles> {
    const found = await this.askAboutList((id) => ({ type: "find-files", id, input }));
    return found ?? { private: [], artifacts: [] };
  }

  /**
   * Hands over a request that came in on T3's own port; `body` is empty afterwards. An aborted
   * `signal` ends only the wait for a turn: this settles once a write that began is done.
   */
  async take(route: BoxFileRoute, body: Uint8Array<ArrayBuffer>, signal: AbortSignal) {
    this.startIfNeeded();
    const { id, answer } = this.ask(
      (next) => ({ type: "take", id: next, route, body }),
      [body.buffer],
    );
    const giveUp = () => this.post({ type: "give-up", id });
    signal.addEventListener("abort", giveUp, { once: true });
    try {
      const given = await answer;
      if (given === null) throw new Error("The request was given up.");
      return given;
    } finally {
      signal.removeEventListener("abort", giveUp);
    }
  }

  /** Call before the box can send a file. */
  async boxStarts(boxId: string, disk: BoxStart["disk"]): Promise<void> {
    const start = { disk, placed: new Set<string>() };
    this.boxes.set(boxId, start);
    await this.tell((id) => ({ type: "box-starts", id, boxId, start }));
  }

  /** Call right before and after T3 puts files in the `~/private` of a running box. */
  async placing(boxId: string, rels: ReadonlyArray<string>, when: "before" | "after") {
    const start = this.boxes.get(boxId);
    if (start === undefined) return;
    // A new disk had nothing of its own there, so what came in between was T3's file or the session's
    // change to it, and the next content is no first one.
    if (start.disk === "new" && when === "after") return;
    for (const rel of rels) start.placed.add(rel);
    await this.tell((id) => ({ type: "placing", id, boxId, rels }));
  }

  boxGone(boxId: string) {
    this.boxes.delete(boxId);
    this.post({ type: "box-gone", boxId });
  }

  /** A write that began is done when this resolves. One still in line never begins. */
  close(): Promise<void> {
    this.closed ??= (async () => {
      if (this.restart !== null) clearTimeout(this.restart);
      this.opened.resolve(null);
      const { worker } = this;
      if (worker === null) return;
      const exited = new Promise<void>((resolve) => {
        worker.once("exit", () => resolve());
      });
      worker.ref();
      this.post({ type: "close" });
      await exited;
    })();
    return this.closed;
  }
}
