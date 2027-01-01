/**
 * t4 fork (AI-823): one checkpoint operation as JSON, asked on the worker's stdin and answered on
 * its stdout. Both ends come from one build, so there is no older form to read.
 */
import { CheckpointRef, VcsError } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

const ExcludePaths = Schema.optionalKey(Schema.Array(Schema.String));
const Target = { cwd: Schema.String, checkpointRef: CheckpointRef, excludePaths: ExcludePaths };

export const CheckpointRequest = Schema.Union([
  Schema.Struct({
    op: Schema.Literal("captureCheckpoint"),
    input: Schema.Struct({
      ...Target,
      previousCheckpointRef: Schema.optionalKey(CheckpointRef),
    }),
  }),
  Schema.Struct({
    op: Schema.Literal("prepareObjects"),
    input: Schema.Struct({ ...Target, prepareObjectsIn: Schema.String }),
  }),
  Schema.Struct({
    op: Schema.Literal("restoreCheckpoint"),
    input: Schema.Struct({ ...Target, fallbackToHead: Schema.optionalKey(Schema.Boolean) }),
  }),
  Schema.Struct({
    op: Schema.Literal("copyCheckpointRefIfUnchanged"),
    input: Schema.Struct({
      cwd: Schema.String,
      fromCheckpointRef: CheckpointRef,
      toCheckpointRef: CheckpointRef,
      excludePaths: ExcludePaths,
    }),
  }),
  Schema.Struct({
    op: Schema.Literal("resolveCleanHead"),
    input: Schema.Struct({ cwd: Schema.String }),
  }),
]);
export type CheckpointRequest = typeof CheckpointRequest.Type;

export const CheckpointRangeAnswer = Schema.NullOr(
  Schema.Struct({
    from: Schema.String,
    to: Schema.String,
    fromCapturedAt: Schema.String,
    startHead: Schema.String,
    endHead: Schema.String,
    unchanged: Schema.Boolean,
  }),
);

export const CheckpointAnswer = Schema.Union([
  CheckpointRangeAnswer,
  Schema.Boolean,
  Schema.String,
]);
export type CheckpointAnswer = typeof CheckpointAnswer.Type;

/** Fails with the driver's own error, so `CheckpointService` still tells its kinds apart. */
export const checkpointReply = <Value extends Schema.Constraint>(value: Value) =>
  Schema.Union([
    Schema.Struct({ ok: Schema.Literal(true), value }),
    Schema.Struct({
      ok: Schema.Literal(false),
      error: VcsError,
      /** Staging ran out of time: the object store a later `prepareObjects` may fill. */
      prepareObjectsIn: Schema.optionalKey(Schema.String),
    }),
  ]);
