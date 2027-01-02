/**
 * t4 fork (AI-953): T3's own rules for which Antigravity helpers still work, run on the Session Box
 * that holds their files. They read a live SQLite database and every helper's conversation, which
 * cannot be copied safely and would cost megabytes per question.
 * Packed as one file (`scripts/session-box-worker-pack.ts`) for the Node 22 of the boxes.
 */
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";

import { answerAntigravityHelperQuestion } from "./sessionBoxAntigravityQuestions.ts";

const main = Effect.gen(function* () {
  const stdio = yield* Stdio.Stdio;
  const question = yield* stdio.stdin.pipe(Stream.decodeText, Stream.mkString);
  yield* Console.log(yield* answerAntigravityHelperQuestion(question));
});

// Stdout carries the answer alone, so a failure is logged here and not by `runMain`.
NodeRuntime.runMain(
  main.pipe(
    Effect.tapCause((cause) => Effect.logError(cause)),
    Effect.provide(
      Layer.mergeAll(
        NodeServices.layer,
        Logger.layer([Logger.withConsoleError(Logger.formatLogFmt)]),
      ),
    ),
  ),
  { disableErrorReporting: true },
);
