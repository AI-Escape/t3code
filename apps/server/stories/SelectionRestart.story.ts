import { assert, describe, it } from "@effect/vitest";
import { ProviderInstanceId, TurnItemId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";

describe("Spec: Selection Restart & Account Switches", () => {
  const primaryId = ProviderInstanceId.make("codex_primary");
  const shadowId = ProviderInstanceId.make("codex_shadow");
  const modelA = { instanceId: primaryId, model: "restart-model-a" };
  const modelB = { instanceId: primaryId, model: "restart-model-b" };

  it.effect("retries a failed selection restart session open before completing", () => {
    const story = Story.make({
      name: "selection-restart-retry-open",
      defaultModel: modelA,
      providers: {
        codex_primary: {
          driver: "codex",
          scriptOpenSession: true,
          planSelectionTransition: ({ current, target }) =>
            Effect.succeed(
              current.model === target.model
                ? { type: "apply_on_next_turn" }
                : { type: "restart_session" },
            ),
        },
      },
    });
    const t1 = Thread.ref("retry-open");
    return story(
      Story.when(Thread.create(t1)),
      Story.when(Thread.send(t1, "first")),
      Story.call(Provider.openSession, { threadId: t1, model: modelA.model }),
      Story.succeed(Provider.openSession),
      Story.turnStarts(t1, "first", { model: modelA.model }),

      // Restart active turn on model B: old turn interrupts, first replacement open fails,
      // outbox retry opens the replacement session cleanly and completes the run.
      Story.when(Thread.restart(t1, "second", { modelSelection: modelB })),
      Story.turnInterrupts(t1),
      Story.call(Provider.openSession, { threadId: t1, model: modelB.model }),
      Story.fail(Provider.openSession, Provider.openSessionError("simulated open failure")),
      Story.advance("10 seconds"),
      Story.call(Provider.openSession, { threadId: t1, model: modelB.model }),
      Story.succeed(Provider.openSession),
      Story.turnStarts(t1, "second", { model: modelB.model }),
      Story.emit(Provider.turnCompleted(t1)),

      Story.runs(t1, ["completed"]),
      Story.projection(t1, (p) => {
        assert.deepEqual(
          p.attempts.map((attempt) => attempt.status),
          ["superseded", "completed"],
        );
        assert.deepEqual(
          p.providerTurns.map((turn) => turn.status),
          ["interrupted", "completed"],
        );
        assert.isFalse(
          p.turnItems.some(
            (item) => item.type === "run_interrupt_request" || item.type === "run_interrupt_result",
          ),
        );
        assert.equal(p.runs.at(-1)?.modelSelection.model, modelB.model);
        assert.deepEqual(
          p.turnItems.flatMap((item) =>
            item.type === "user_message" && item.modelSwitch !== undefined
              ? [item.modelSwitch]
              : [],
          ),
          [{ from: modelA, to: modelB }],
        );
        const replacement = p.providerSessions.find((session) => session.model === modelB.model);
        assert.isDefined(replacement);
        assert.equal(p.providerThreads[0]?.providerSessionId, replacement.id);
        assert.notEqual(p.providerSessions[0]?.id, replacement.id);
      }),
    );
  });

  const accountSwitchModes = ["active", "pooled", "separate-home"] as const;

  it.effect.each(accountSwitchModes)(
    "preserves native history only for compatible account switches (%s)",
    (mode) => {
      const active = mode === "active";
      const separateHome = mode === "separate-home";
      const pooled = mode === "pooled";
      const capabilities = pooled
        ? {}
        : {
            sessions: {
              supportsMultipleProviderThreadsPerSession: false,
              supportsModelSwitchInSession: false,
            },
          };
      const primarySelection = { instanceId: primaryId, model: "gpt-5.4" };
      const shadowSelection = { instanceId: shadowId, model: "gpt-5.4" };
      const story = Story.make({
        name: `account-switch-${mode}`,
        defaultModel: primarySelection,
        providers: {
          codex_primary: {
            driver: "codex",
            capabilities,
            scriptResumeThread: true,
            continuationKey: separateHome ? "codex:home:/primary" : "codex:home:/shared",
          },
          codex_shadow: {
            driver: "codex",
            capabilities,
            scriptResumeThread: true,
            continuationKey: separateHome ? "codex:home:/shadow" : "codex:home:/shared",
          },
        },
      });
      const { codex_primary: primary, codex_shadow: shadow } = story.providers;
      const t1 = Thread.ref(`switch-${mode}`);
      let originalProviderThreadId = "";
      let originalSessionId = "";

      return story(
        Story.when(Thread.create(t1)),
        Story.when(Thread.send(t1, "first")),
        Story.turnStarts(t1, "first", { provider: primary }),
        ...(active ? [] : [Story.emit(Provider.turnCompleted(t1))]),
        Story.projection(t1, (p) => {
          const current = p.providerThreads.find((pt) => pt.id === p.thread.activeProviderThreadId);
          assert.isDefined(current);
          originalProviderThreadId = current.id;
          originalSessionId = current.providerSessionId ?? "";
        }),

        Story.when(
          active
            ? Thread.restart(t1, "second", { modelSelection: shadowSelection })
            : Thread.send(t1, "second", { modelSelection: shadowSelection }),
        ),
        ...(active ? [Story.turnInterrupts(t1, { provider: primary })] : []),
        ...(pooled
          ? [
              Story.call(primary.unloadThread, { threadId: t1 }),
              Story.succeed(primary.unloadThread),
            ]
          : []),

        ...(separateHome
          ? [
              // Incompatible account home creates a fresh thread with handoff, never resumes.
              Story.turnStarts(t1, /first[\s\S]*second/, { provider: shadow }),
              Story.emit(Provider.turnCompleted(t1)),
              Story.projection(t1, (p) => {
                const target = p.providerThreads.find(
                  (pt) => pt.id === p.thread.activeProviderThreadId,
                );
                assert.isDefined(target);
                assert.notEqual(target.id, originalProviderThreadId);
                assert.lengthOf(p.contextHandoffs, 1);
                assert.lengthOf(p.contextTransfers, 1);
                assert.deepEqual(
                  p.turnItems.flatMap((item) =>
                    item.type === "handoff" ? [item.contextHandoffId] : [],
                  ),
                  [p.contextHandoffs[0]!.id],
                );
              }),
            ]
          : [
              // Compatible account home resumes the native thread directly with no handoff,
              // then round-trips back to the original instance just as cleanly.
              Story.call(shadow.resumeThread, { threadId: t1 }),
              Story.succeed(shadow.resumeThread),
              Story.turnStarts(t1, "second", { provider: shadow }),
              Story.emit(Provider.turnCompleted(t1)),
              Story.projection(t1, (p) => {
                const target = p.providerThreads.find(
                  (pt) => pt.id === p.thread.activeProviderThreadId,
                );
                assert.isDefined(target);
                assert.equal(target.id, originalProviderThreadId);
                assert.equal(target.providerInstanceId, shadowId);
                assert.notEqual(target.providerSessionId, originalSessionId);
                assert.isEmpty(p.contextHandoffs);
                assert.isEmpty(p.contextTransfers);
              }),

              Story.when(Thread.send(t1, "third", { modelSelection: primarySelection })),
              ...(pooled
                ? [
                    Story.call(shadow.unloadThread, { threadId: t1 }),
                    Story.succeed(shadow.unloadThread),
                  ]
                : []),
              Story.call(primary.resumeThread, { threadId: t1 }),
              Story.succeed(primary.resumeThread),
              Story.turnStarts(t1, "third", { provider: primary }),
              Story.emit(Provider.turnCompleted(t1)),
              Story.projection(t1, (p) => {
                const returned = p.providerThreads.find(
                  (pt) => pt.id === p.thread.activeProviderThreadId,
                );
                assert.equal(returned?.id, originalProviderThreadId);
                assert.equal(returned?.providerInstanceId, primaryId);
                assert.isEmpty(p.contextHandoffs);
              }),
            ]),
      );
    },
  );
});

describe("Regressions: Selection Restart & Workspace Handoff", () => {
  const codexModel = {
    instanceId: ProviderInstanceId.make("codex"),
    model: "restart-model-a",
  };

  it.effect.each([
    { mode: "pooled", continuationMode: "explicit prompt" },
    { mode: "exclusive", continuationMode: "explicit prompt" },
    { mode: "pooled", continuationMode: "automatic resume" },
    { mode: "exclusive", continuationMode: "automatic resume" },
  ] as const)(
    "[#22971] [#39410] a workspace handoff on a $mode session continues with $continuationMode",
    ({ mode, continuationMode }) =>
      Effect.gen(function* () {
        const cwd = yield* checkpointWorkspace(`story-handoff-${mode}`);
        const handoffCwd = yield* checkpointWorkspace(`story-handoff-${mode}-target`);
        const exclusive = mode === "exclusive";
        const automatic = continuationMode === "automatic resume";
        let nativeThreadId: string | undefined;
        const story = Story.make({
          name: `workspace-handoff-${mode}`,
          defaultModel: codexModel,
          providers: {
            codex: {
              driver: "codex",
              scriptResumeThread: automatic,
              capabilities: exclusive
                ? {
                    sessions: {
                      supportsMultipleProviderThreadsPerSession: false,
                      supportsModelSwitchInSession: false,
                    },
                  }
                : {},
            },
          },
        });
        const t1 = Thread.ref(`handoff-${mode}`);
        const handoffToolId = TurnItemId.make(`turn-item:handoff:${mode}:tool`);

        yield* story(
          Story.when(Thread.create(t1, { worktreePath: cwd })),
          Story.when(Thread.send(t1, "move to a worktree")),
          Story.call(Provider.startTurn, { threadId: t1, text: "move to a worktree", cwd }),
          Story.succeed(Provider.startTurn),
          Story.emit(Provider.turnRunning(t1)),
          Story.projection(t1, (p) => {
            nativeThreadId = p.providerThreads[0]?.nativeThreadRef?.nativeId ?? undefined;
            assert.isDefined(nativeThreadId);
          }),
          ...(exclusive
            ? [
                Story.emit(
                  Provider.turnItem(t1, {
                    id: handoffToolId,
                    type: "dynamic_tool",
                    status: "running",
                    toolName: "t3-code.t3_worktree_handoff",
                    input: {},
                    output: null,
                  }),
                ),
              ]
            : []),

          // Handoff rebinds the thread's worktree and commits a queued continuation in one command.
          Story.when(
            Thread.updateMetadata(t1, {
              branch: "repro-handoff",
              worktreePath: handoffCwd,
              continuation: automatic ? "resume" : { text: "continue in the worktree" },
            }),
          ),
          // Pooled sessions interrupt and unload the old turn; the server settles the handoff run as completed.
          ...(exclusive
            ? []
            : [
                Story.call(Provider.interruptTurn, { threadId: t1 }),
                Story.succeed(Provider.interruptTurn),
                Story.emit(Provider.noWait(Provider.turnInterrupted(t1))),
                Story.call(Provider.unloadThread, { threadId: t1 }),
                Story.succeed(Provider.unloadThread),
              ]),
          ...(automatic
            ? [
                Story.call(Provider.resumeThread, { threadId: t1, nativeThreadId: /^native:/ }),
                Story.succeed(Provider.resumeThread),
              ]
            : []),
          Story.call(Provider.startTurn, {
            threadId: t1,
            text: automatic
              ? /Handoff succeeded\..*If work remains, continue here\. Otherwise, confirm the move and stop\./
              : /continue in the worktree/,
            cwd: handoffCwd,
          }),
          Story.succeed(Provider.startTurn),
          Story.emit(Provider.turnRunning(t1)),
          Story.emit(Provider.turnCompleted(t1)),

          Story.runs(t1, ["completed", "completed"]),
          Story.projection(t1, (p) => {
            assert.equal(p.thread.worktreePath, handoffCwd);
            assert.deepEqual(
              p.turnItems.filter((item) => item.type === "user_message").map((item) => item.text),
              automatic
                ? ["move to a worktree"]
                : ["move to a worktree", "continue in the worktree"],
            );
            if (automatic) {
              assert.isTrue(
                p.turnItems.some(
                  (item) => item.type === "notification" && item.summary === "Resumed thread",
                ),
              );
              assert.equal(p.runs[1]?.providerThreadId, p.runs[0]?.providerThreadId);
              assert.equal(p.providerThreads[0]?.nativeThreadRef?.nativeId, nativeThreadId);
            }
            assert.isFalse(
              p.turnItems.some(
                (item) => item.type === "run_interrupt_result" || item.type === "error",
              ),
            );
            if (exclusive) {
              assert.equal(
                p.turnItems.find((item) => item.id === handoffToolId)?.status,
                "interrupted",
              );
            }
          }),
        );
      }),
  );

  const lateMove = Effect.fnUntraced(function* (mode: "pooled" | "exclusive") {
    const cwd = yield* checkpointWorkspace(`story-late-move-${mode}`);
    const handoffCwd = yield* checkpointWorkspace(`story-late-move-${mode}-target`);
    const t1 = Thread.ref(`late-move-${mode}`);
    const story = Story.make({
      name: `late-move-${mode}`,
      defaultModel: codexModel,
      providers: {
        codex: {
          driver: "codex",
          capabilities:
            mode === "exclusive"
              ? {
                  sessions: {
                    supportsMultipleProviderThreadsPerSession: false,
                    supportsModelSwitchInSession: false,
                  },
                }
              : {},
        },
      },
    });
    return {
      cwd,
      handoffCwd,
      t1,
      story,
      asks: [
        Story.when(Thread.create(t1, { worktreePath: cwd })),
        Story.when(Thread.send(t1, "move to a worktree")),
        Story.turnStarts(t1, "move to a worktree"),
      ].flat(),
      // The worktree is ready; the first run asked for it.
      move: Story.when(
        Thread.updateMetadata(t1, {
          branch: "late-move",
          worktreePath: handoffCwd,
          continuation: { text: "continue in the worktree", requestedByRun: 0 },
        }),
      ),
      // Only a pooled session outlives the thread it unloads.
      unloads:
        mode === "pooled"
          ? [
              Story.call(Provider.unloadThread, { threadId: t1 }),
              Story.succeed(Provider.unloadThread),
            ]
          : [],
      ends: (worktreePath: string, messages: ReadonlyArray<string>) =>
        Story.projection(t1, (p) => {
          assert.equal(p.thread.worktreePath, worktreePath);
          assert.deepEqual(
            p.messages.filter((message) => message.role === "user").map((message) => message.text),
            messages,
          );
        }),
    };
  });
  const sessionModes = ["pooled", "exclusive"] as const;

  it.effect.each(
    sessionModes.flatMap((mode) =>
      (["the asking run", "the thread after that run ended", "a later run"] as const).map(
        (stopped) => ({ mode, stopped }),
      ),
    ),
  )(
    "[AI-874] a worktree ready after Stop reached $stopped moves a $mode session and starts nothing",
    ({ mode, stopped }) =>
      Effect.gen(function* () {
        const { t1, story, asks, move, unloads, ends, handoffCwd } = yield* lateMove(mode);
        const later = stopped === "a later run";
        yield* story(
          asks,
          ...(stopped === "the asking run"
            ? [Story.when(Thread.stop(t1)), Story.turnInterrupts(t1)]
            : [Story.emit(Provider.turnCompleted(t1))]),
          ...(stopped === "the thread after that run ended" ? [Story.when(Thread.stop(t1))] : []),
          ...(later
            ? [
                Story.when(Thread.send(t1, "something else")),
                Story.turnStarts(t1, "something else"),
                Story.when(Thread.stop(t1)),
                Story.turnInterrupts(t1),
              ]
            : []),
          move,
          unloads,
          Story.runs(
            t1,
            later
              ? ["completed", "interrupted"]
              : [stopped === "the asking run" ? "interrupted" : "completed"],
          ),
          ends(handoffCwd, ["move to a worktree", ...(later ? ["something else"] : [])]),
        );
      }),
  );

  it.effect.each(
    sessionModes.flatMap((mode) =>
      (["stopped", "completed"] as const).map((asking) => ({ mode, asking })),
    ),
  )(
    "[AI-874] a worktree ready after a new run replaced the $asking one leaves that run on a $mode session alone",
    ({ mode, asking }) =>
      Effect.gen(function* () {
        const { t1, story, asks, move, ends, cwd } = yield* lateMove(mode);
        yield* story(
          asks,
          ...(asking === "stopped"
            ? [Story.when(Thread.stop(t1)), Story.turnInterrupts(t1)]
            : [Story.emit(Provider.turnCompleted(t1))]),
          Story.when(Thread.send(t1, "something else")),
          Story.turnStarts(t1, "something else"),
          move,
          Story.rejected("OrchestratorDispatchError", /Another run took over the thread/),
          Story.emit(Provider.turnCompleted(t1)),
          Story.runs(t1, [asking === "stopped" ? "interrupted" : "completed", "completed"]),
          ends(cwd, ["move to a worktree", "something else"]),
        );
      }),
  );

  it.effect.each(sessionModes)(
    "[AI-874] a worktree ready after its run ended delivers the prompt once on a %s session",
    (mode) =>
      Effect.gen(function* () {
        const { t1, story, asks, move, unloads, ends, handoffCwd } = yield* lateMove(mode);
        yield* story(
          asks,
          Story.emit(Provider.turnCompleted(t1)),
          move,
          unloads,
          Story.call(Provider.startTurn, {
            threadId: t1,
            text: /continue in the worktree/,
            cwd: handoffCwd,
          }),
          Story.succeed(Provider.startTurn),
          Story.emit(Provider.turnRunning(t1)),
          Story.emit(Provider.turnCompleted(t1)),
          Story.runs(t1, ["completed", "completed"]),
          ends(handoffCwd, ["move to a worktree", "continue in the worktree"]),
        );
      }),
  );

  it.effect.each(sessionModes)(
    "[AI-874] a message queued behind a stopping run is all that runs in the new worktree on a %s session",
    (mode) =>
      Effect.gen(function* () {
        const { t1, story, asks, move, unloads, ends, handoffCwd } = yield* lateMove(mode);
        yield* story(
          asks,
          Story.when(Thread.stop(t1)),
          Story.call(Provider.interruptTurn, { threadId: t1 }),
          Story.when(Thread.queue(t1, "something else")),
          move,
          Story.succeed(Provider.interruptTurn),
          Story.emit(Provider.noWait(Provider.turnInterrupted(t1))),
          unloads,
          Story.call(Provider.startTurn, {
            threadId: t1,
            text: /something else/,
            cwd: handoffCwd,
          }),
          Story.succeed(Provider.startTurn),
          Story.emit(Provider.turnRunning(t1)),
          Story.emit(Provider.turnCompleted(t1)),
          Story.runs(t1, ["interrupted", "completed"]),
          ends(handoffCwd, ["move to a worktree", "something else"]),
        );
      }),
  );

  it.effect(
    "[PR #27141] Stop during a restart interrupts the turn the restart could not stop",
    () => {
      const story = Story.make({ name: "stop-during-restart", defaultModel: codexModel });
      const t1 = Thread.ref("stop-during-restart");
      const softCancel = Story.tag("soft-cancel", Provider.interruptTurn);
      const hardStop = Story.tag("hard-stop", Provider.interruptTurn);

      return story(
        Story.runningTurn(t1, "first"),
        // Restart's soft interrupt hangs (wedged provider); user Stop sends requestRuntimeRestart=true.
        Story.when(Thread.restart(t1, "Are you still going?")),
        Story.call(softCancel, { threadId: t1 }),
        Story.when(Thread.interrupt(t1)),
        Story.call(hardStop, { threadId: t1, requestRuntimeRestart: true }),
        Story.succeed(hardStop),
        Story.emit(Provider.turnInterrupted(t1)),

        Story.runs(t1, ["interrupted"]),
        Story.projection(t1, (p) => {
          assert.deepEqual(
            p.providerTurns.map((turn) => turn.status),
            ["interrupted"],
          );
        }),
      );
    },
  );
});
