/**
 * t4 fork (AI-953): what T3 asks a Session Box about the helpers Antigravity started itself. Both
 * ends come from one build: `sessionBoxAntigravityHelpers.ts` asks, the worker answers.
 */
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import {
  readAntigravityChildrenAtWork,
  readAntigravityDetachedChildrenAtWork,
  readAntigravityPromptBackgroundActivity,
} from "../../provider/acp/AntigravityChildWork.ts";

const Session = { profileDirectory: Schema.String, rootSessionId: Schema.String };

export const AntigravityHelperQuestion = Schema.Union([
  Schema.Struct({
    ask: Schema.Literal("childrenAtWork"),
    ...Session,
    toolCallIds: Schema.Array(Schema.String),
    childSessionIds: Schema.Record(Schema.String, Schema.Array(Schema.String)),
  }),
  Schema.Struct({ ask: Schema.Literal("detachedChildrenAtWork"), ...Session }),
  Schema.Struct({
    ask: Schema.Literal("promptBackgroundActivity"),
    ...Session,
    agentStartedAt: Schema.Number,
  }),
]);
export type AntigravityHelperQuestion = typeof AntigravityHelperQuestion.Type;

export const ChildrenAtWorkAnswer = Schema.fromJsonString(
  Schema.Struct({
    atWork: Schema.Array(Schema.String),
    ended: Schema.Array(Schema.String),
  }),
);
export const DetachedChildrenAtWorkAnswer = Schema.fromJsonString(
  Schema.Array(
    Schema.Struct({
      nativeTaskId: Schema.String,
      childSessionId: Schema.String,
      title: Schema.String,
      prompt: Schema.String,
    }),
  ),
);
export const PromptBackgroundActivityAnswer = Schema.fromJsonString(
  Schema.NullOr(
    Schema.Struct({
      holdsDeadline: Schema.Boolean,
      progressTokens: Schema.Array(Schema.String),
    }),
  ),
);

const decodeQuestion = Schema.decodeUnknownEffect(Schema.fromJsonString(AntigravityHelperQuestion));
const encodeChildren = Schema.encodeEffect(ChildrenAtWorkAnswer);
const encodeDetached = Schema.encodeEffect(DetachedChildrenAtWorkAnswer);
const encodeActivity = Schema.encodeEffect(PromptBackgroundActivityAnswer);

/**
 * Answers one question from the files on this disk. A swarm worker that waits for a message is left
 * out and so shows as idle: T3 would ask about it every three seconds for as long as it waits.
 */
export const answerAntigravityHelperQuestion = Effect.fn("answerAntigravityHelperQuestion")(
  function* (text: string) {
    const question = yield* decodeQuestion(text);
    switch (question.ask) {
      case "childrenAtWork": {
        const { atWork, ended } = yield* readAntigravityChildrenAtWork({
          ...question,
          childSessionIds: new Map(Object.entries(question.childSessionIds)),
        });
        return yield* encodeChildren({ atWork, ended });
      }
      case "detachedChildrenAtWork": {
        const children = yield* readAntigravityDetachedChildrenAtWork(question);
        return yield* encodeDetached(children.filter((child) => child.parked !== true));
      }
      case "promptBackgroundActivity":
        return yield* encodeActivity(
          (yield* readAntigravityPromptBackgroundActivity(question)) ?? null,
        );
    }
  },
);
