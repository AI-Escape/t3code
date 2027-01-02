/**
 * t4 fork (AI-953): which helpers Antigravity started itself still work on a Session Box. The rules
 * of `AntigravityChildWork.ts` run there, next to the files they read.
 */
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { NATIVE_ID_RE } from "./antigravityRemoteProbe.ts";
import {
  AntigravityHelperQuestion,
  ChildrenAtWorkAnswer,
  DetachedChildrenAtWorkAnswer,
  PromptBackgroundActivityAnswer,
} from "./sessionBoxAntigravityQuestions.ts";
import { runSessionBoxWorker } from "./sessionBoxWorker.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

/** T3 asks two questions in a row under the lock that Stop needs, and Stop waits 15 seconds. */
const WORKER_TIMEOUT_MS = 7_000;
/** T3 polls each running helper on its own; one answer serves them all for this long. */
const REUSE_MS = 5_000;
/** A machine too busy to answer is most likely busy with the helper it last reported. */
const KEEP_WITHOUT_ANSWER_MS = 30_000;

interface SessionBox {
  readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly box: T4SessionBoxRow;
}

const encodeQuestion = Schema.encodeSync(Schema.fromJsonString(AntigravityHelperQuestion));
const decodeChildren = Schema.decodeUnknownEffect(ChildrenAtWorkAnswer);
const decodeDetached = Schema.decodeUnknownEffect(DetachedChildrenAtWorkAnswer);
const decodeActivity = Schema.decodeUnknownEffect(PromptBackgroundActivityAnswer);

/** Runs the worker, or gives `none` unasked when the session has no helper records. */
const ask = Effect.fn("SessionBoxAntigravityHelpers.ask")(
  function* <Answer>(
    { manager, box }: SessionBox,
    question: AntigravityHelperQuestion,
    decode: (text: string) => Effect.Effect<Answer, Schema.SchemaError>,
    none: Answer,
  ) {
    const fail = (reason: string) =>
      new T4SessionBoxManager.T4SessionBoxError({
        operation: "antigravity-helpers",
        boxId: box.boxId,
        reason,
      });
    const { profileDirectory, rootSessionId } = question;
    if (!NATIVE_ID_RE.test(rootSessionId)) return none;
    const system = ["antigravity-acp", "brain", rootSessionId, ".system_generated"];
    const records = yield* manager.antigravityProbe(box, {
      profileDirectory,
      paths: [
        { kind: "readFile", rel: [...system, "swarm", "members.json"], tailBytes: 1 },
        ...(question.ask === "promptBackgroundActivity"
          ? []
          : [{ kind: "readdir" as const, rel: [...system, "subagents"] }]),
      ],
    });
    if (records === null) return yield* fail("the session box is not running");
    if (!records.some((item) => item.ok && item.entries?.length !== 0)) return none;
    const result = yield* runSessionBoxWorker(manager, box, "antigravity", {
      stdin: encodeQuestion(question),
      timeoutMs: WORKER_TIMEOUT_MS,
      wakeIfStopped: false,
    });
    if (result === null) return yield* fail("the session box is not running");
    if (result.timedOut) return yield* fail(`no answer in ${WORKER_TIMEOUT_MS} ms`);
    if (result.code !== 0) {
      return yield* fail(result.stderr.trim().slice(-500) || `exit ${result.code}`);
    }
    return yield* decode(result.stdout);
  },
  (answer, { box }, question) =>
    answer.pipe(
      Effect.catch((cause) =>
        Effect.logWarning("could not ask a Session Box for its Antigravity helpers", {
          boxId: box.boxId,
          ask: question.ask,
          // An unreadable answer holds what the helpers were told.
          reason: cause._tag === "T4SessionBoxError" ? cause.reason : cause._tag,
        }).pipe(Effect.as(undefined)),
      ),
    ),
);

/**
 * Reuses an answer that keeps a turn open, never one that lets it end. Helpers wait for each other
 * to ask, so an answer that took long is reused for longer: otherwise it is old before the next
 * helper's turn, and each of them asks again.
 */
const reuseWhileAtWork = <Answer>(
  decode: (text: string) => Effect.Effect<Answer, Schema.SchemaError>,
  none: Answer,
  atWork: (answer: Answer) => number,
) => {
  const recent = new Map<
    string,
    { readonly answer: Answer; readonly heardAt: number; readonly reuseUntil: number }
  >();
  return Effect.fnUntraced(function* (remote: SessionBox, question: AntigravityHelperQuestion) {
    const startedAt = yield* Clock.currentTimeMillis;
    for (const [key, entry] of recent) {
      if (startedAt - entry.heardAt >= KEEP_WITHOUT_ANSWER_MS) recent.delete(key);
    }
    const key = `${remote.box.boxId} ${encodeQuestion(question)}`;
    const last = recent.get(key);
    if (last !== undefined && startedAt < last.reuseUntil) return last.answer;
    const heard = yield* ask(remote, question, decode, none);
    const endedAt = yield* Clock.currentTimeMillis;
    const answer = heard ?? last?.answer ?? none;
    if (atWork(answer) === 0) {
      recent.delete(key);
      return answer;
    }
    const took = Math.min(endedAt - startedAt, WORKER_TIMEOUT_MS);
    recent.set(key, {
      answer,
      heardAt: heard === undefined && last !== undefined ? last.heardAt : endedAt,
      reuseUntil: endedAt + Math.max(REUSE_MS, 2 * took),
    });
    return answer;
  });
};

interface Session {
  readonly profileDirectory: string;
  readonly rootSessionId: string;
}

/** `AntigravityChildWork.ts`'s readers for a Session Box. No answer counts as no helpers. */
export const makeSessionBoxAntigravityHelpers = () => {
  const askChildren = reuseWhileAtWork(
    decodeChildren,
    { atWork: [], ended: [] },
    ({ atWork }) => atWork.length,
  );
  const askDetached = reuseWhileAtWork(decodeDetached, [], (children) => children.length);
  return {
    readChildrenAtWork: (
      remote: SessionBox,
      {
        childSessionIds,
        ...input
      }: Session & {
        readonly toolCallIds: ReadonlyArray<string>;
        readonly childSessionIds?: ReadonlyMap<string, ReadonlyArray<string>> | undefined;
      },
    ) =>
      askChildren(remote, {
        ask: "childrenAtWork",
        ...input,
        childSessionIds: Object.fromEntries(childSessionIds ?? []),
      }).pipe(Effect.map((answer) => ({ ...answer, parked: [] }))),
    readDetachedChildrenAtWork: (remote: SessionBox, input: Session) =>
      askDetached(remote, { ask: "detachedChildrenAtWork", ...input }),
    readPromptBackgroundActivity: (
      remote: SessionBox,
      input: Session & { readonly agentStartedAt: number },
    ) =>
      ask(remote, { ask: "promptBackgroundActivity", ...input }, decodeActivity, null).pipe(
        Effect.map((activity) => activity ?? undefined),
      ),
  };
};
