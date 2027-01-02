// oxlint-disable effecttsgo/node-builtin-import -- a plain HTTP listener; Effect's costs more than the files.
/** t4 fork (AI-923): the thread `SessionBoxFilesThread` starts. It takes the files of the boxes. */
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import * as NodeWorkerThreads from "node:worker_threads";

import { guardHttpResponseWriteErrors, keepIdleConnections } from "../../httpResponseErrorGuard.ts";
import type {
  BoxFilesThreadData,
  BoxFilesThreadMessage,
  BoxFilesThreadReply,
  TokenRefusal,
} from "./SessionBoxFilesThread.ts";
import {
  BOX_FILE_ROUTES,
  BOX_FILES_MAX_BODY_BYTES,
  boxFileRoutePath,
  boxFilesAnswer,
  failedAnswer,
  makeSessionBoxFiles,
  tooLargeAnswer,
  type BoxFileRoute,
  type BoxFilesAnswer,
} from "./sessionBoxFiles.ts";
import { askMainThreadForTurns } from "./sessionBoxFileWrites.ts";
import type { FoundHomeFiles } from "./sessionBoxHomeFileList.ts";

const main = NodeWorkerThreads.parentPort!;
const { boxes, ...options } = NodeWorkerThreads.workerData as BoxFilesThreadData;
const { tokenGoodForMs = 60_000 } = options;
const reply = (message: BoxFilesThreadReply) => {
  // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
  main.postMessage(message);
};

const turnsToCome = new Map<number, () => void>();
let nextTurnId = 0;
askMainThreadForTurns((filePath) => {
  const id = nextTurnId++;
  const { promise: came, resolve } = Promise.withResolvers<void>();
  turnsToCome.set(id, resolve);
  reply({ type: "take-turn", id, filePath });
  return {
    came,
    end: () => {
      turnsToCome.delete(id);
      reply({ type: "end-turn", id });
    },
  };
});

const files = makeSessionBoxFiles(options, (level, message, fields) =>
  reply({ type: "log", level, message, fields }),
);
for (const [boxId, start] of boxes) files.boxStarts(boxId, start);

const reasonOf = (cause: unknown) => (cause instanceof Error ? cause.message : String(cause));

/** Requests that wait for a turn or write; aborted, those that wait give up. */
const running = new Set<AbortController>();
let isStopping = false;
/** All that may still ask for a turn, which comes only while this thread hears the main thread. */
const underway = new Set<Promise<unknown>>();
const keepUnderway = <T>(work: Promise<T>): Promise<T> => {
  underway.add(work);
  const forget = () => underway.delete(work);
  work.then(forget, forget);
  return work;
};

/** Null when the request gave up, so nobody may be told that the file is here. */
const take = async (
  route: BoxFileRoute,
  body: Buffer,
  giveUp: AbortController,
): Promise<BoxFilesAnswer | null> => {
  if (isStopping) return null;
  running.add(giveUp);
  try {
    return await keepUnderway(files.take(route, body, giveUp.signal));
  } catch (cause) {
    if (giveUp.signal.aborted) return null;
    reply({
      type: "log",
      level: "warning",
      message: "t4 session box file request failed",
      fields: { route, reason: reasonOf(cause) },
    });
    return failedAnswer();
  } finally {
    running.delete(giveUp);
  }
};

const goodTokens = new Map<string, number>();
const tokenQuestions = new Map<string, Promise<TokenRefusal>>();
const tokenAnswers = new Map<number, (refusal: TokenRefusal) => void>();
let nextTokenId = 0;

const checkToken = (authorization: string | undefined): Promise<TokenRefusal> | TokenRefusal => {
  const token = /^Bearer (.+)$/i.exec(authorization ?? "")?.[1]?.trim();
  if (!token) return { status: 401, error: "unauthorized" };
  const key = NodeCrypto.createHash("sha256").update(token).digest("base64");
  const askedAt = performance.now();
  if (askedAt < (goodTokens.get(key) ?? 0)) return null;
  const asked = tokenQuestions.get(key);
  if (asked !== undefined) return asked;
  const question = new Promise<TokenRefusal>((resolve) => {
    const id = nextTokenId++;
    tokenAnswers.set(id, resolve);
    reply({ type: "check-token", id, token });
  }).then((refusal) => {
    tokenQuestions.delete(key);
    for (const [known, until] of goodTokens) if (until <= askedAt) goodTokens.delete(known);
    if (refusal === null) goodTokens.set(key, askedAt + tokenGoodForMs);
    return refusal;
  });
  tokenQuestions.set(key, question);
  return question;
};

/** Null when the body is too large. Rejects when the box did not send all of it. */
const readBody = async (request: NodeHttp.IncomingMessage): Promise<Buffer | null> => {
  const length = Number(request.headers["content-length"] ?? BOX_FILES_MAX_BODY_BYTES);
  if (length > BOX_FILES_MAX_BODY_BYTES) return null;
  // Each piece goes where it belongs as it arrives, so the body is never in memory twice.
  const body = Buffer.allocUnsafeSlow(length);
  let size = 0;
  // Left early, the iterator would close the connection before the answer is out.
  for await (const piece of request.iterator({ destroyOnReturn: false })) {
    if (size + (piece as Buffer).byteLength > length) return null;
    body.set(piece as Buffer, size);
    size += (piece as Buffer).byteLength;
  }
  return body.subarray(0, size);
};

const routes = new Map<string | undefined, BoxFileRoute>(
  BOX_FILE_ROUTES.map((route) => [boxFileRoutePath(route), route]),
);

const answerRequest = async (
  request: NodeHttp.IncomingMessage,
  giveUp: AbortController,
): Promise<BoxFilesAnswer | null> => {
  const route = request.method === "POST" ? routes.get(request.url?.split("?")[0]) : undefined;
  if (route === undefined) return boxFilesAnswer({ error: "not found" }, 404);
  const refusal = await checkToken(request.headers.authorization);
  if (refusal !== null) return boxFilesAnswer({ error: refusal.error }, refusal.status);
  const body = await readBody(request);
  return body === null ? tooLargeAnswer(route) : take(route, body, giveUp);
};

interface OpenRequest {
  readonly giveUp: AbortController;
  readonly closed: Promise<void>;
}
const openRequests = new Map<NodeHttp.ServerResponse, OpenRequest>();

const onRequest = (request: NodeHttp.IncomingMessage, response: NodeHttp.ServerResponse) => {
  const giveUp = new AbortController();
  const closed = new Promise<void>((resolve) => {
    response.once("close", () => {
      giveUp.abort();
      openRequests.delete(response);
      resolve();
    });
  });
  openRequests.set(response, { giveUp, closed });
  answerRequest(request, giveUp).then(
    (answer) => {
      // Without an answer the box sends its files again.
      if (answer === null) response.destroy();
      else {
        const headers = {
          "content-type": "application/json",
          "content-length": Buffer.byteLength(answer.body),
        };
        response.writeHead(answer.status, headers).end(answer.body);
      }
    },
    () => response.destroy(),
  );
};

let server: NodeHttp.Server | null = null;

const listen = (host: string | undefined, port: number) => {
  const started = keepIdleConnections(guardHttpResponseWriteErrors(NodeHttp.createServer()));
  server = started;
  started.on("request", onRequest);
  started.on("error", (cause) => {
    const fields = { port, reason: reasonOf(cause) };
    const message = "t4 session box file port did not open; files come in through T3's own port";
    reply({ type: "log", level: "warning", message, fields });
    reply({ type: "listening", port: null });
  });
  started.listen({ host, port }, () => {
    const address = started.address();
    const taken = typeof address === "object" && address !== null ? address.port : port;
    const message = "t4 session box files come in on a port of their own";
    reply({ type: "log", level: "info", message, fields: { port: taken } });
    reply({ type: "listening", port: taken });
  });
};

const handedOver = new Map<
  number,
  { readonly giveUp: AbortController; readonly ended: Promise<void> }
>();

const stop = async () => {
  isStopping = true;
  server?.close();
  for (const giveUp of running) giveUp.abort();
  for (const [response, { giveUp }] of openRequests) {
    // It waits for its token or the rest of its body, so nothing was written for it.
    if (!running.has(giveUp) && !response.writableEnded) response.destroy();
  }
  await Promise.allSettled([
    ...underway,
    ...Array.from(openRequests.values(), ({ closed }) => closed),
    ...Array.from(handedOver.values(), ({ ended }) => ended),
  ]);
  server?.closeAllConnections();
  files.logKept();
  main.close();
};

const answerAboutList = (id: number, work: Promise<FoundHomeFiles | null>) => {
  keepUnderway(work).then(
    (found) => reply({ type: "list-answer", id, found, failure: null }),
    (cause: unknown) => reply({ type: "list-answer", id, found: null, failure: reasonOf(cause) }),
  );
};

main.on("message", (message: BoxFilesThreadMessage) => {
  switch (message.type) {
    case "save-list":
      answerAboutList(
        message.id,
        files.lists.save(message.input).then(() => null),
      );
      return;
    case "find-files":
      answerAboutList(message.id, files.lists.find(message.input));
      return;
    case "take": {
      const { id, route, body } = message;
      const giveUp = new AbortController();
      const bytes = Buffer.from(body.buffer, body.byteOffset, body.byteLength);
      const ended = take(route, bytes, giveUp).then((answer) => {
        handedOver.delete(id);
        reply({ type: "answer", id, answer });
      });
      handedOver.set(id, { giveUp, ended });
      return;
    }
    case "give-up":
      handedOver.get(message.id)?.giveUp.abort();
      return;
    case "box-starts":
      files.boxStarts(message.boxId, message.start);
      reply({ type: "answer", id: message.id, answer: null });
      return;
    case "placing":
      files.placing(message.boxId, message.rels);
      reply({ type: "answer", id: message.id, answer: null });
      return;
    case "box-gone":
      files.boxGone(message.boxId);
      return;
    case "listen":
      listen(message.host, message.port);
      return;
    case "token-checked":
      tokenAnswers.get(message.id)?.(message.refusal);
      tokenAnswers.delete(message.id);
      return;
    case "turn":
      turnsToCome.get(message.id)?.();
      turnsToCome.delete(message.id);
      return;
    case "close":
      void stop();
  }
});
