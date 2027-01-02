// oxlint-disable effecttsgo/node-builtin-import -- mock boxes with disks of their own, made with real git.
/** t4 fork (AI-862): T3's own commits and pull requests for a session on a Session Box. */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CodexSettings,
  DEFAULT_SERVER_SETTINGS,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
} from "@t3tools/contracts";
import type { ProviderInstance } from "@t3tools/provider-core/server/driver";
import * as Quiescence from "@t3tools/shared/Quiescence";
import * as HttpClient from "effect/http/HttpClient";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Calls from "../../../testkit/story/Calls.ts";
import * as StubAdapter from "../../../testkit/story/StubAdapter.ts";
import * as ProviderInstallationGate from "../../provider/ProviderInstallationGate.ts";
import * as ProviderInstanceRegistry from "../../provider/ProviderInstanceRegistry.ts";
import { makeCodexTextGeneration } from "../../textGeneration/CodexTextGeneration.ts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../../config.ts";
import * as GitManager from "../../git/GitManager.ts";
import * as GitWorkflowService from "../../git/GitWorkflowService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as TextGeneration from "../../textGeneration/TextGeneration.ts";
import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import { fileSystemOfFolder } from "./sessionBoxFileSystem.ts";
import {
  makeBoxes,
  makeForgeLayer,
  makeStatusLayer,
  NOW,
  writeProgram,
} from "./sessionBoxGit.testkit.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";

const decodeCodexSettings = Schema.decodeEffect(CodexSettings);

/** The server's own writer of messages, with the Codex in `directory`. */
const makeCodexLayer = (directory: string) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const instanceId = ProviderInstanceId.make("codex");
      const driver = ProviderDriverKind.make("codex");
      const snapshot: ServerProvider = {
        instanceId,
        driver,
        enabled: true,
        installed: true,
        status: "ready",
        auth: { status: "authenticated" },
        version: null,
        checkedAt: NOW,
        models: [],
        slashCommands: [],
        skills: [],
      };
      const instance: ProviderInstance = {
        instanceId,
        driverKind: driver,
        continuationIdentity: { driverKind: driver, continuationKey: instanceId },
        displayName: undefined,
        enabled: true,
        snapshot: {
          resolveMaintenance: () =>
            Effect.succeed({ provider: driver, packageName: null, update: null }),
          getSnapshot: Effect.succeed(snapshot),
          refresh: Effect.succeed(snapshot),
          streamChanges: Stream.empty,
          applyUsageLimits: () => Effect.void,
        },
        orchestrationAdapter: StubAdapter.make({
          key: instanceId,
          config: { driver },
          calls: Calls.make(Quiescence.makeController().tracker),
          turns: new Map(),
        }),
        textGeneration: yield* makeCodexTextGeneration(
          yield* decodeCodexSettings({ binaryPath: NodePath.join(directory, "codex") }),
        ),
      };
      const layerRegistry = Layer.effect(
        ProviderInstanceRegistry.ProviderInstanceRegistry,
        Effect.map(ProviderInstanceRegistry.ProviderInstanceRegistry, (empty) =>
          ProviderInstanceRegistry.ProviderInstanceRegistry.of({
            ...empty,
            listInstances: Effect.succeed([instance]),
            getInstance: () => Effect.succeed(instance),
          }),
        ),
      ).pipe(Layer.provide(ProviderInstanceRegistry.layerEmpty));
      return TextGeneration.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            layerRegistry,
            makeForgeLayer(),
            ProviderInstallationGate.layer,
            Layer.succeed(
              HttpClient.HttpClient,
              HttpClient.make(() => Effect.die("unexpected http request")),
            ),
          ),
        ),
        Layer.provide(ServerSettings.ServerSettingsService.layerTest()),
      );
    }),
  ).pipe(
    Layer.provide(ServerConfig.layerTest(directory, { prefix: "t4-commit-text-" })),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    Layer.orDie,
  );

it.live("T3's commit on a box does what it does on the folder's own disk", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    // A second worktree of the box's repository, read right on its own disk.
    const direct = NodePath.join(NodePath.dirname(box.onBox), "here");
    world.git(box.onBox, "worktree", "add", "-q", "-b", "feat/here", direct);
    const folders = [box.onBox, direct];
    const write = (name: string, text: string) => {
      for (const folder of folders) NodeFS.writeFileSync(NodePath.join(folder, name), text);
    };
    const git = (...args: ReadonlyArray<string>) => {
      for (const folder of folders) world.git(folder, ...args);
    };
    yield* Effect.gen(function* () {
      yield* world.register;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      const gitDir = (folder: string) => world.git(folder, "rev-parse", "--absolute-git-dir");
      const holds = (folder: string) => ({
        message: world.git(folder, "log", "-1", "--format=%B"),
        parents: world.git(folder, "log", "-1", "--format=%p").split(" ").length,
        files: world.git(folder, "ls-tree", "-r", "HEAD"),
        status: world.git(folder, "status", "--porcelain", "--untracked-files=all"),
        left: NodeFS.readdirSync(gitDir(folder)).filter((name) => name.includes("t3code")),
      });
      /** Commits in both folders. The draft, the outcome and what the folders hold must be equal. */
      const commit = Effect.fn("commit")(function* (subject: string, filePaths?: Array<string>) {
        const [onBox, here] = yield* Effect.forEach([box.cwd, direct], (cwd) =>
          Effect.gen(function* () {
            const detail = { onFailure: (error: { readonly detail: string }) => error.detail };
            const draft = yield* driver
              .prepareCommitContext(cwd, filePaths)
              .pipe(Effect.match({ ...detail, onSuccess: (context) => context }));
            const stage = { unverified: true, ...(filePaths ? { filePaths } : {}) };
            const outcome = yield* driver.commit(cwd, subject, "Why.", { stage }).pipe(
              Effect.match({
                ...detail,
                onSuccess: ({ indexSyncFailed }) => ({ indexSyncFailed }),
              }),
            );
            return { draft, outcome };
          }),
        );
        assert.deepEqual(onBox, here, subject);
        const held = holds(box.onBox);
        assert.deepEqual(held, holds(direct), subject);
        assert.deepEqual(held.left, [], subject);
        return { ...held, outcome: onBox!.outcome };
      });

      write("a.txt", "staged\n");
      write("new.txt", "two\n");
      git("add", "a.txt");
      write("a.txt", "staged and edited\n");
      assert.include(yield* commit("everything"), { message: "everything\n\nWhy.", status: "" });

      write("b.txt", "three\n");
      write("c.txt", "four\n");
      git("rm", "-q", "new.txt");
      assert.include((yield* commit("chosen files", ["b.txt", "new.txt"])).status, "c.txt");

      assert.include(String((yield* commit("nothing", ["a.txt"])).outcome), "no changes");

      // Staged, so a commit that is refused must leave it that way.
      git("add", "c.txt");
      write("d.txt", "five\n");
      const hook = NodePath.join(world.git(box.onBox, "rev-parse", "--git-common-dir"), "hooks");
      writeProgram(hook, "pre-commit", "exit 1");
      const refused = yield* commit("refused by a hook");
      assert.include(refused.status, "A  c.txt");
      assert.include(refused.status, "?? d.txt");
      // A hook that adds a file of its own makes T3 update the index under git's lock.
      writeProgram(hook, "pre-commit", "echo made > made.txt && git add made.txt");
      assert.include((yield* commit("a hook adds a file", ["d.txt"])).files, "made.txt");
      NodeFS.rmSync(NodePath.join(hook, "pre-commit"));

      for (const folder of folders) NodeFS.writeFileSync(`${gitDir(folder)}/index.lock`, "");
      const locked = yield* commit("locked by another git");
      assert.include(String(locked.outcome), "non-zero");
      assert.notInclude(locked.message, "locked");
      for (const folder of folders) NodeFS.rmSync(`${gitDir(folder)}/index.lock`);

      yield* commit("the rest");
      for (const folder of folders) {
        world.git(folder, "switch", "-q", "--detach");
        world.git(folder, "commit", "-q", "--allow-empty", "-m", "side");
        const side = world.git(folder, "rev-parse", "HEAD");
        world.git(folder, "switch", "-q", "-");
        world.git(folder, "merge", "-q", "--no-commit", "--no-ff", "-s", "ours", side);
      }
      const during = yield* commit("chosen files during a merge", ["a.txt"]);
      assert.include(String(during.outcome), "during a merge");
      assert.equal((yield* commit("a merge without changes")).parents, 2);
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

it.live("the Commit button of a session on a box writes the message and the pull request", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    // Starts only in a folder of this machine, as every program does.
    const asked = NodePath.join(world.tmp, "asked.txt");
    const answer = JSON.stringify({
      subject: "Written",
      title: "Written",
      body: "By the model",
      branch: "feat/written",
    });
    writeProgram(
      world.tmp,
      "codex",
      `case " $* " in
  *" --version "*) echo "codex-cli 0.174.0"; exit 0 ;;
  *" mcp "*) echo "[]"; exit 0 ;;
esac
printf '%s\\n' "$@" >>'${asked}'
cat >>'${asked}'
while [ $# -gt 0 ]; do
  [ "$1" = --output-last-message ] && printf '%s' '${answer}' >"$2"
  shift
done`,
    );
    const created: Array<{ readonly title: string; readonly body: string }> = [];
    yield* Effect.gen(function* () {
      yield* world.register;
      const workflow = yield* GitWorkflowService.GitWorkflowService;
      const press = (action: "commit" | "commit_push_pr", commitMessage?: string) =>
        workflow.runStackedAction({
          actionId: "action-1",
          cwd: box.cwd,
          action,
          ...(commitMessage === undefined ? {} : { commitMessage }),
        });
      const write = (name: string, text: string) =>
        NodeFS.writeFileSync(NodePath.join(box.onBox, name), text);
      const last = () => world.git(box.onBox, "log", "-1", "--format=%B");

      write("typed.txt", "one\n");
      yield* press("commit", "Typed by hand");
      assert.equal(last(), "Typed by hand");
      assert.isFalse(NodeFS.existsSync(asked));

      write("AGENTS.md", "Say why in every message.\n");
      yield* press("commit");
      assert.equal(last(), "Written\n\nBy the model");
      const prompt = NodeFS.readFileSync(asked, "utf8");
      for (const part of ["Say why in every message.", "Typed by hand", "AGENTS.md"]) {
        assert.include(prompt, part);
      }

      write("more.txt", "two\n");
      yield* press("commit_push_pr", "More");
      assert.deepEqual(created, [{ title: "Written", body: "By the model" }]);

      const writer = yield* TextGeneration.TextGeneration;
      const { textGenerationModelSelection: modelSelection } = DEFAULT_SERVER_SETTINGS;
      const named = yield* writer.generateBranchName({
        cwd: box.cwd,
        message: "Write it",
        modelSelection,
      });
      assert.include(named.branch, "written");
    }).pipe(
      Effect.scoped,
      Effect.provide(
        makeStatusLayer(world.tmp, {
          layerTextGeneration: makeCodexLayer(world.tmp),
          created,
        }).pipe(Layer.provideMerge(makeCodexLayer(world.tmp)), Layer.provideMerge(world.layer)),
      ),
    );
  }).pipe(Effect.scoped),
);

it.live("a pull request of a branch on a box never comes from the server's clone", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    const created: Array<{ readonly title: string; readonly body: string }> = [];
    yield* Effect.gen(function* () {
      yield* world.register;
      const manager = yield* GitManager.GitManager;
      const open = (headBranch: string) =>
        manager.createPullRequest({
          cwd: box.cwd,
          headBranch,
          projectId: ProjectId.make("p-1"),
          title: headBranch,
          body: "Body",
        });
      world.git(box.onBox, "commit", "-q", "--allow-empty", "-m", "work");
      // The box has `main` in its own clone, which has the same path as the server's clone.
      const refused = yield* open("main").pipe(Effect.flip);
      assert.include(String(refused.message), "not a worktree of this repository");
      assert.include(String(refused.message), "Check main out in a worktree, then try again.");
      assert.deepEqual(created, []);
      yield* open(box.branch);
      assert.deepEqual(created, [{ title: box.branch, body: "Body" }]);
    }).pipe(
      Effect.scoped,
      Effect.provide(
        makeStatusLayer(world.tmp, {
          layerTextGeneration: makeCodexLayer(world.tmp),
          created,
        }).pipe(Layer.provideMerge(world.layer)),
      ),
    );
  }).pipe(Effect.scoped),
);

it.live("a pull request opens from a second worktree on the session's box", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy", "healthy"]);
    const box = world.boxes[0]!;
    const otherBox = world.boxes[1]!;
    const created: Array<{ readonly title: string; readonly body: string }> = [];
    yield* Effect.gen(function* () {
      yield* world.register;
      const manager = yield* GitManager.GitManager;
      const store = yield* T4SessionBoxStore.T4SessionBoxStore;
      const open = (headBranch: string, options?: { readonly draft: true }) =>
        manager.createPullRequest({
          cwd: box.cwd,
          headBranch,
          projectId: ProjectId.make("p-1"),
          title: headBranch,
          body: "Body",
          ...options,
        });
      /** A worktree in the box's home folder; `here` is where that path is on the box's disk. */
      const second = (branch: string) => {
        const here = NodePath.join(box.onBox, "../../work", branch);
        world.git(box.onBox, "worktree", "add", "-q", "-b", branch, here);
        NodeFS.writeFileSync(NodePath.join(here, `${branch}.txt`), "two\n");
        world.git(here, "add", ".");
        world.git(here, "commit", "-q", "-m", branch);
        return here;
      };
      const pushed = (branch: string) =>
        world.git(NodePath.join(world.tmp, "origin"), "rev-parse", branch);
      const ownStatus = Effect.map(store.getByBoxId(box.boxId), (row) => ({
        branch: row?.branch,
        status: row?.cachedGitStatusJson,
      }));

      yield* (yield* GitVcsDriver.GitVcsDriver).statusDetailsLocal(box.cwd);
      const before = yield* ownStatus;
      assert.equal(before.branch, box.branch);
      assert.isString(before.status);

      // The server and another box have a worktree at the same path, with other commits on the branch.
      const plain = second("plain");
      for (const repo of [world.serverRepo, otherBox.onBox]) {
        const samePath = NodePath.join(repo, "../../work/plain");
        world.git(repo, "worktree", "add", "-q", "-b", "plain", samePath);
        world.git(samePath, "commit", "-q", "--allow-empty", "-m", "elsewhere");
      }
      yield* open("plain");
      assert.equal(pushed("plain"), world.git(plain, "rev-parse", "HEAD"));
      assert.deepEqual(created.splice(0), [{ title: "plain", body: "Body" }]);

      const draft = second("draft");
      const opened = yield* open("draft", { draft: true });
      assert.isUndefined(opened.notDrafted);
      assert.equal(pushed("draft"), world.git(draft, "rev-parse", "HEAD"));
      assert.deepEqual(created, [{ title: "draft", body: "Body" }]);

      // The box's record still tells of the session's own folder.
      assert.deepEqual(yield* ownStatus, before);

      NodeFS.rmSync(second("gone"), { recursive: true });
      const refused = yield* open("gone").pipe(Effect.flip);
      assert.include(String(refused.message), "is not a worktree of this repository now");
      assert.throws(() => pushed("gone"));
    }).pipe(
      Effect.scoped,
      Effect.provide(
        makeStatusLayer(world.tmp, {
          layerTextGeneration: makeCodexLayer(world.tmp),
          created,
        }).pipe(Layer.provideMerge(world.layer)),
      ),
    );
  }).pipe(Effect.scoped),
);

it.live("a box that does not answer fails a commit and never looks like an empty folder", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    yield* Effect.gen(function* () {
      yield* world.register;
      const files = yield* fileSystemOfFolder(box.cwd, yield* FileSystem.FileSystem);
      const name = NodePath.join(box.cwd, "AGENTS.md");
      const missing = yield* files.readFileString(name).pipe(Effect.flip);
      assert.equal(missing.reason._tag, "NotFound");
      assert.isFalse(yield* files.exists(name));
      yield* Effect.promise(() => box.agent.close());
      const silent = yield* files.readFileString(name).pipe(Effect.flip);
      assert.notEqual(silent.reason._tag, "NotFound");
      yield* files.exists(name).pipe(Effect.flip);
      assert.deepEqual(world.starts, []);

      const driver = yield* GitVcsDriver.GitVcsDriver;
      NodeFS.writeFileSync(NodePath.join(box.onBox, "new.txt"), "one\n");
      const stage = { unverified: true, filePaths: ["new.txt"] };
      const refused = yield* driver.commit(box.cwd, "Lost", "", { stage }).pipe(Effect.flip);
      assert.notInclude(refused.detail, "no changes");
      assert.equal(world.git(box.onBox, "log", "-1", "--format=%s"), "initial");
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);

it.live("a commit on a box that is stopped halfway leaves no lock behind", () =>
  Effect.gen(function* () {
    const world = yield* makeBoxes(["healthy"]);
    const box = world.boxes[0]!;
    yield* Effect.gen(function* () {
      yield* world.register;
      const driver = yield* GitVcsDriver.GitVcsDriver;
      const gitDir = world.git(box.onBox, "rev-parse", "--absolute-git-dir");
      const lock = NodePath.join(gitDir, "index.lock");
      // Without `bin` in front it is the real git. It hangs where T3 itself holds git's lock.
      const held = NodePath.join(world.tmp, "held");
      NodeChildProcess.execFileSync("mkfifo", [held]);
      writeProgram(
        box.bin,
        "git",
        `PATH=\${PATH#*:}
case "$GIT_INDEX_FILE" in *t3code-commit-index*)
  if [ -e '${lock}' ]; then echo held >'${held}'; exec sleep 600; fi ;;
esac
exec git "$@"`,
      );
      // A hook that adds a file of its own makes T3 update the index under the lock.
      const hooks = NodePath.join(world.git(box.onBox, "rev-parse", "--git-common-dir"), "hooks");
      writeProgram(hooks, "pre-commit", "echo made > made.txt && git add made.txt");
      NodeFS.writeFileSync(NodePath.join(box.onBox, "new.txt"), "one\n");
      const stage = { unverified: true, filePaths: ["new.txt"] };
      const commit = yield* driver
        .commit(box.cwd, "Stopped", "", { stage })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Effect.promise(() => NodeFS.promises.readFile(held));
      assert.isTrue(NodeFS.existsSync(lock));
      yield* Fiber.interrupt(commit);
      const left = NodeFS.readdirSync(gitDir).filter((name) => /lock|t3code/.test(name));
      assert.deepEqual(left, []);
    }).pipe(Effect.scoped, Effect.provide(world.layer));
  }).pipe(Effect.scoped),
);
