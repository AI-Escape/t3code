// oxlint-disable effecttsgo/node-builtin-import -- tests create real local git repos, worktrees, and tar archives.
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodePerfHooks from "node:perf_hooks";
import type * as NodeWorkerThreads from "node:worker_threads";

import { describe, expect, it, vi } from "vite-plus/test";

import * as LaunchProcess from "../launchProcess.ts";
import { useLauncher } from "../launchProcess.testkit.ts";
import { exportLocalWorktreeSnapshot } from "./LocalSnapshotExportThread.ts";
import {
  isT4LocalSnapshotError,
  isT4LocalSnapshotTooLargeError,
  localSnapshotWorkPaths,
  packLocalWorktree,
  setLocalSnapshotHost,
} from "./T4LocalSnapshotExport.ts";

function runGit(cwd: string, args: ReadonlyArray<string>): string {
  return NodeChildProcess.execFileSync("git", ["-C", cwd, ...args], {
    encoding: "utf8",
    env: {
      ...process.env,
      GIT_AUTHOR_NAME: "T4 Test",
      GIT_AUTHOR_EMAIL: "test@t4.local",
      GIT_COMMITTER_NAME: "T4 Test",
      GIT_COMMITTER_EMAIL: "test@t4.local",
    },
  });
}

function extractArchive(archivePath: string, destDir: string): void {
  const buf = NodeFS.readFileSync(archivePath);
  const isZstd =
    buf.length >= 4 && buf[0] === 0x28 && buf[1] === 0xb5 && buf[2] === 0x2f && buf[3] === 0xfd;
  const flag = isZstd ? "--zstd" : "-z";
  NodeFS.mkdirSync(destDir, { recursive: true });
  NodeChildProcess.execFileSync("tar", [flag, "-xf", archivePath, "-C", destDir]);
}

function setupMultiWorktreeRepo(root: string): {
  readonly originDir: string;
  readonly baseRepo: string;
  readonly worktreesDir: string;
  readonly mainHead: string;
} {
  const originDir = NodePath.join(root, "origin.git");
  const baseRepo = NodePath.join(root, "base-repo");
  const worktreesDir = NodePath.join(root, "worktrees");
  NodeFS.mkdirSync(worktreesDir, { recursive: true });

  runGit(root, ["init", "--bare", "-b", "main", originDir]);
  runGit(root, ["clone", originDir, baseRepo]);
  runGit(baseRepo, ["checkout", "-B", "main"]);
  // Put a 2 MiB incompressible blob in origin/main to prove thin-bundle exclusion.
  NodeFS.writeFileSync(
    NodePath.join(baseRepo, "base-blob.bin"),
    NodeCrypto.randomBytes(2 * 1024 * 1024),
  );
  NodeFS.writeFileSync(NodePath.join(baseRepo, "README.md"), "base line\n");
  NodeFS.writeFileSync(NodePath.join(baseRepo, "bin.dat"), Buffer.from([0x00, 0x01, 0x02, 0x03]));
  runGit(baseRepo, ["add", "."]);
  runGit(baseRepo, ["commit", "-m", "initial base commit"]);
  runGit(baseRepo, ["push", "-u", "origin", "HEAD:main"]);
  runGit(baseRepo, ["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main"]);
  const mainHead = runGit(baseRepo, ["rev-parse", "HEAD"]).trim();
  return { originDir, baseRepo, worktreesDir, mainHead };
}

describe("T4LocalSnapshotExport (AI-769)", () => {
  const { startedHere } = useLauncher();

  it("isolates a single worktree on a shared multi-worktree repo (excludes sibling branches, shared refs/stash, and origin mainline)", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-iso-"));
    try {
      const { baseRepo, worktreesDir, mainHead } = setupMultiWorktreeRepo(root);
      const homeDir = NodePath.join(root, "home");
      NodeFS.mkdirSync(homeDir, { recursive: true });

      // Sibling worktree with its own branch + large unique commit.
      const wtSibling = NodePath.join(worktreesDir, "wt-sibling");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/sibling-only", wtSibling, "origin/main"]);
      NodeFS.writeFileSync(
        NodePath.join(wtSibling, "sibling-big.bin"),
        NodeCrypto.randomBytes(512 * 1024),
      );
      runGit(wtSibling, ["add", "sibling-big.bin"]);
      runGit(wtSibling, ["commit", "-m", "sibling commit"]);

      // Shared stash on baseRepo (must NEVER leak into target worktree snapshot).
      NodeFS.writeFileSync(NodePath.join(baseRepo, "README.md"), "shared stash secret\n");
      runGit(baseRepo, ["stash", "push", "-m", "shared-mserv-stash"]);

      // Target worktree with its own branch + 1 local commit.
      const wtTarget = NodePath.join(worktreesDir, "wt-target");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/target-only", wtTarget, "origin/main"]);
      NodeFS.writeFileSync(NodePath.join(wtTarget, "target.txt"), "target commit content\n");
      runGit(wtTarget, ["add", "target.txt"]);
      runGit(wtTarget, ["commit", "-m", "target commit"]);
      const targetHead = runGit(wtTarget, ["rev-parse", "HEAD"]).trim();

      const destPath = NodePath.join(root, "snapshots", "box-iso.tar.zst");
      const exported = await exportLocalWorktreeSnapshot({
        worktreePath: wtTarget,
        destPath,
        threadId: "t-iso",
        homeDir,
        provider: null,
      });

      expect(startedHere(root)).toEqual([]);
      expect(exported.head).toBe(targetHead);
      expect(exported.branch).toBe("feat/target-only");
      expect(exported.hasGitRepo).toBe(true);
      expect(exported.hasBundle).toBe(true);
      // Excludes 2 MiB origin/main blob and 512 KiB sibling commit blob.
      expect(exported.sizeBytes).toBeLessThan(64 * 1024);
      expect(NodeFS.statSync(destPath).mode & 0o777).toBe(0o600);
      expect(
        NodeCrypto.createHash("sha256").update(NodeFS.readFileSync(destPath)).digest("hex"),
      ).toBe(exported.sha256);

      const extracted = NodePath.join(root, "extracted");
      extractArchive(destPath, extracted);

      const manifest = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "manifest.json"), "utf8"),
      ) as Record<string, unknown>;
      expect(manifest).toMatchObject({
        version: 1,
        threadId: "t-iso",
        worktreePath: NodePath.resolve(wtTarget),
        branch: "feat/target-only",
        head: targetHead,
        hasGitRepo: true,
        hasBundle: true,
        hasStash: false,
      });

      expect(NodeFS.readFileSync(NodePath.join(extracted, "git", "stashes.txt"), "utf8")).toBe("");
      expect(NodeFS.readFileSync(NodePath.join(extracted, "git", "stashes.json"), "utf8")).toBe(
        "[]",
      );
      expect(NodeFS.readFileSync(NodePath.join(extracted, "git", "envFiles.json"), "utf8")).toBe(
        "[]",
      );

      const baseMeta = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "git", "base-repo.json"), "utf8"),
      ) as Record<string, unknown>;
      expect(baseMeta).toEqual({
        baseRepoPath: NodeFS.realpathSync(baseRepo),
        thinBundle: true,
        excludeRef: "refs/remotes/origin/main",
        excludeOid: mainHead,
      });

      const localRefs = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "git", "local-refs.json"), "utf8"),
      ) as Array<{ ref: string; oid: string }>;
      expect(localRefs).toEqual([{ ref: "refs/heads/feat/target-only", oid: targetHead }]);

      const bundleHeads = runGit(baseRepo, [
        "bundle",
        "list-heads",
        NodePath.join(extracted, "git", "repo.bundle"),
      ])
        .trim()
        .split(/\r?\n/)
        .filter(Boolean);
      expect(bundleHeads).toEqual([`${targetHead} refs/heads/feat/target-only`]);

      // 0-ahead worktree skips repo.bundle entirely (hasBundle: false).
      const wtZero = NodePath.join(worktreesDir, "wt-zero");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/zero", wtZero, "origin/main"]);
      const zeroDest = NodePath.join(root, "snapshots", "box-zero.tar.zst");
      const zeroRes = await exportLocalWorktreeSnapshot({
        worktreePath: wtZero,
        destPath: zeroDest,
        threadId: "t-zero",
        homeDir,
        provider: null,
      });
      expect(zeroRes.hasBundle).toBe(false);
      const zeroExtract = NodePath.join(root, "extracted-zero");
      extractArchive(zeroDest, zeroExtract);
      expect(NodeFS.existsSync(NodePath.join(zeroExtract, "git", "repo.bundle"))).toBe(false);
      expect(
        JSON.parse(
          NodeFS.readFileSync(NodePath.join(zeroExtract, "git", "local-refs.json"), "utf8"),
        ),
      ).toEqual([{ ref: "refs/heads/feat/zero", oid: mainHead }]);

      // Detached HEAD worktree pins temporary refs/t4-snap-head, cleans it up, and emits empty local-refs.
      const wtDetached = NodePath.join(worktreesDir, "wt-detached");
      runGit(baseRepo, ["worktree", "add", "--detach", wtDetached, targetHead]);
      const detachedDest = NodePath.join(root, "snapshots", "box-detached.tar.zst");
      const detachedRes = await exportLocalWorktreeSnapshot({
        worktreePath: wtDetached,
        destPath: detachedDest,
        threadId: "t-detached",
        homeDir,
        provider: null,
      });
      expect(detachedRes.branch).toBe("HEAD");
      expect(detachedRes.head).toBe(targetHead);
      expect(detachedRes.hasBundle).toBe(true);
      // Temp ref must be deleted from shared .git after export.
      expect(runGit(baseRepo, ["for-each-ref", "refs/t4-snap-head"]).trim()).toBe("");
      const detachedExtract = NodePath.join(root, "extracted-detached");
      extractArchive(detachedDest, detachedExtract);
      expect(
        JSON.parse(
          NodeFS.readFileSync(NodePath.join(detachedExtract, "git", "local-refs.json"), "utf8"),
        ),
      ).toEqual([]);
      const detachedBundleHeads = runGit(baseRepo, [
        "bundle",
        "list-heads",
        NodePath.join(detachedExtract, "git", "repo.bundle"),
      ])
        .trim()
        .split(/\r?\n/)
        .filter(Boolean);
      expect(detachedBundleHeads).toEqual([`${targetHead} refs/t4-snap-head`]);
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("captures staged/unstaged binary diffs, untracked files/symlinks, and Claude/Codex/Antigravity transcripts while excluding memory/ and secrets", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-dirty-"));
    try {
      const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(root);
      const homeDir = NodePath.join(root, "home");
      NodeFS.mkdirSync(homeDir, { recursive: true });

      const wt = NodePath.join(worktreesDir, "wt-dirty");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/dirty", wt, "origin/main"]);

      // Staged binary change + unstaged text change + untracked file + untracked symlink + plaud file.
      NodeFS.writeFileSync(
        NodePath.join(wt, "bin.dat"),
        Buffer.from([0x00, 0xff, 0x10, 0x20, 0x00, 0xab]),
      );
      runGit(wt, ["add", "bin.dat"]);
      NodeFS.writeFileSync(NodePath.join(wt, "README.md"), "base line\nunstaged edit\n");
      NodeFS.mkdirSync(NodePath.join(wt, "notes"), { recursive: true });
      NodeFS.writeFileSync(NodePath.join(wt, "notes", "scratch.txt"), "untracked work\n");
      NodeFS.symlinkSync("notes/scratch.txt", NodePath.join(wt, "scratch-link.txt"));
      NodeFS.mkdirSync(NodePath.join(wt, "private", "plaud"), { recursive: true });
      NodeFS.writeFileSync(NodePath.join(wt, "private", "plaud", "call.txt"), "never capture");

      // Claude project transcripts + subagent subdir + memory/ (excluded) + secret files (excluded).
      const slug = NodePath.resolve(wt).replace(/[^A-Za-z0-9]/g, "-");
      const claudeDir = NodePath.join(homeDir, ".claude", "projects", slug);
      NodeFS.mkdirSync(NodePath.join(claudeDir, "sess-1", "subagents"), { recursive: true });
      NodeFS.mkdirSync(NodePath.join(claudeDir, "memory"), { recursive: true });
      NodeFS.mkdirSync(NodePath.join(claudeDir, "sess-1", "private", "plaud"), { recursive: true });
      NodeFS.writeFileSync(NodePath.join(claudeDir, "sess-1.jsonl"), '{"type":"active"}\n');
      NodeFS.writeFileSync(NodePath.join(claudeDir, "sess-0-compacted.jsonl"), '{"type":"old"}\n');
      NodeFS.writeFileSync(
        NodePath.join(claudeDir, "sess-1", "subagents", "agent-a.jsonl"),
        '{"type":"subagent"}\n',
      );
      NodeFS.writeFileSync(
        NodePath.join(claudeDir, "memory", "MEMORY.md"),
        "shared home owns this",
      );
      NodeFS.writeFileSync(NodePath.join(claudeDir, "auth.json"), '{"token":"secret"}');
      NodeFS.writeFileSync(NodePath.join(claudeDir, "my-secret.jsonl"), '{"nope":true}');
      NodeFS.writeFileSync(NodePath.join(claudeDir, "sess-1", ".env"), "SECRET=1");
      NodeFS.writeFileSync(
        NodePath.join(claudeDir, "sess-1", "private", "plaud", "p.jsonl"),
        "nope",
      );

      const claudeDest = NodePath.join(root, "snapshots", "box-claude.tar.zst");
      const res = await exportLocalWorktreeSnapshot({
        worktreePath: wt,
        destPath: claudeDest,
        threadId: "t-dirty",
        homeDir,
        provider: "claude",
        nativeSessionId: "sess-1",
        claudeProjectSlug: slug,
      });
      expect(res.untrackedCount).toBe(2);
      expect(res.providerFileCount).toBe(3);

      const extracted = NodePath.join(root, "extracted-claude");
      extractArchive(claudeDest, extracted);

      const stagedPatch = NodeFS.readFileSync(
        NodePath.join(extracted, "git", "staged.patch"),
        "utf8",
      );
      expect(stagedPatch).toContain("GIT binary patch");
      const unstagedPatch = NodeFS.readFileSync(
        NodePath.join(extracted, "git", "unstaged.patch"),
        "utf8",
      );
      expect(unstagedPatch).toContain("+unstaged edit");

      expect(
        NodeFS.readFileSync(NodePath.join(extracted, "untracked", "notes", "scratch.txt"), "utf8"),
      ).toBe("untracked work\n");
      expect(NodeFS.readlinkSync(NodePath.join(extracted, "untracked", "scratch-link.txt"))).toBe(
        "notes/scratch.txt",
      );
      expect(
        NodeFS.existsSync(NodePath.join(extracted, "untracked", "private", "plaud", "call.txt")),
      ).toBe(false);

      const provManifest = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "provider-manifest.json"), "utf8"),
      ) as Array<{ base: string; relPath: string; stageRel: string }>;
      expect(provManifest.map((p) => p.relPath).toSorted()).toEqual([
        `.claude/projects/${slug}/sess-0-compacted.jsonl`,
        `.claude/projects/${slug}/sess-1.jsonl`,
        `.claude/projects/${slug}/sess-1/subagents/agent-a.jsonl`,
      ]);
      for (const entry of provManifest) {
        expect(entry.base).toBe("home");
        expect(NodeFS.existsSync(NodePath.join(extracted, "provider", entry.stageRel))).toBe(true);
      }

      // Codex: captures only matching nativeSessionIds across sessions/ and archived_sessions/.
      const codexSessions = NodePath.join(homeDir, ".codex", "sessions", "2026", "12");
      const codexArchived = NodePath.join(homeDir, ".codex", "archived_sessions");
      NodeFS.mkdirSync(codexSessions, { recursive: true });
      NodeFS.mkdirSync(codexArchived, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(codexSessions, "rollout-2026-codex-s1.jsonl"),
        '{"s":1}\n',
      );
      NodeFS.writeFileSync(
        NodePath.join(codexArchived, "rollout-2026-codex-s2.jsonl"),
        '{"s":2}\n',
      );
      NodeFS.writeFileSync(
        NodePath.join(codexSessions, "rollout-2026-other-thread.jsonl"),
        '{"other":true}\n',
      );
      NodeFS.writeFileSync(NodePath.join(codexSessions, "auth.json"), '{"secret":1}');

      const codexDest = NodePath.join(root, "snapshots", "box-codex.tar.zst");
      const codexRes = await exportLocalWorktreeSnapshot({
        worktreePath: wt,
        destPath: codexDest,
        threadId: "t-codex",
        homeDir,
        provider: "codex",
        nativeSessionId: "codex-s1",
        nativeSessionIds: ["codex-s1", "codex-s2"],
      });
      expect(codexRes.providerFileCount).toBe(2);
      const codexExtract = NodePath.join(root, "extracted-codex");
      extractArchive(codexDest, codexExtract);
      const codexManifest = JSON.parse(
        NodeFS.readFileSync(NodePath.join(codexExtract, "provider-manifest.json"), "utf8"),
      ) as Array<{ relPath: string }>;
      expect(codexManifest.map((p) => p.relPath).toSorted()).toEqual([
        ".codex/archived_sessions/rollout-2026-codex-s2.jsonl",
        ".codex/sessions/2026/12/rollout-2026-codex-s1.jsonl",
      ]);

      // Antigravity: captures brain/<id>/ and conversations/<id>.db, never antigravity-oauth-token.
      const agyProfile = NodePath.join(root, "agy-profile");
      NodeFS.mkdirSync(NodePath.join(agyProfile, "antigravity-acp", "brain", "agy-1"), {
        recursive: true,
      });
      NodeFS.mkdirSync(NodePath.join(agyProfile, "antigravity-acp", "brain", "agy-other"), {
        recursive: true,
      });
      NodeFS.mkdirSync(NodePath.join(agyProfile, "antigravity-acp", "conversations"), {
        recursive: true,
      });
      NodeFS.writeFileSync(
        NodePath.join(agyProfile, "antigravity-acp", "brain", "agy-1", "task.md"),
        "# Task\n",
      );
      NodeFS.writeFileSync(
        NodePath.join(agyProfile, "antigravity-acp", "brain", "agy-other", "task.md"),
        "# Other\n",
      );
      for (const name of ["agy-1.db", "agy-1.db-wal", "agy-1.db-shm", "agy-other.db"]) {
        NodeFS.writeFileSync(
          NodePath.join(agyProfile, "antigravity-acp", "conversations", name),
          Buffer.from([1, 2, 3]),
        );
      }
      NodeFS.writeFileSync(
        NodePath.join(agyProfile, "antigravity-acp", "antigravity-oauth-token"),
        "secret-oauth",
      );

      const agyDest = NodePath.join(root, "snapshots", "box-agy.tar.zst");
      const agyRes = await exportLocalWorktreeSnapshot({
        worktreePath: wt,
        destPath: agyDest,
        threadId: "t-agy",
        homeDir,
        provider: "antigravity",
        nativeSessionId: "agy-1",
        antigravityProfileDir: agyProfile,
      });
      expect(agyRes.providerFileCount).toBe(3);
      const agyExtract = NodePath.join(root, "extracted-agy");
      extractArchive(agyDest, agyExtract);
      const agyManifest = JSON.parse(
        NodeFS.readFileSync(NodePath.join(agyExtract, "provider-manifest.json"), "utf8"),
      ) as Array<{ base: string; relPath: string }>;
      expect(agyManifest.map((p) => `${p.base}:${p.relPath}`).toSorted()).toEqual([
        "antigravity:antigravity-acp/brain/agy-1/task.md",
        "antigravity:antigravity-acp/conversations/agy-1.db",
        "antigravity:antigravity-acp/conversations/agy-1.db-wal",
      ]);
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("takes the worktree's database record although git ignores it, and no other ignored file (AI-940)", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-kept-"));
    try {
      const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(root);
      const record = "backend/.dev-neon-branch.json";
      const untrackedOf = async (
        name: string,
        ignore: string,
        writeRecord: (path: string) => void,
      ) => {
        const wt = NodePath.join(worktreesDir, name);
        runGit(baseRepo, ["worktree", "add", "-b", `feat/${name}`, wt, "origin/main"]);
        NodeFS.writeFileSync(NodePath.join(wt, ".gitignore"), ignore);
        NodeFS.mkdirSync(NodePath.join(wt, "backend", ".venv"), { recursive: true });
        NodeFS.writeFileSync(NodePath.join(wt, "backend", ".env"), "KEY=1");
        NodeFS.writeFileSync(NodePath.join(wt, "backend", ".dev-ai-key.json"), "{}");
        NodeFS.writeFileSync(NodePath.join(wt, "backend", ".venv", "pyvenv.cfg"), "home");
        writeRecord(NodePath.join(wt, record));
        const destPath = NodePath.join(root, "snapshots", `${name}.tar.zst`);
        const { untrackedCount } = await exportLocalWorktreeSnapshot({
          worktreePath: wt,
          destPath,
          threadId: `t-${name}`,
          homeDir: NodePath.join(root, "home"),
          provider: "claude",
        });
        const extracted = NodePath.join(root, `extracted-${name}`);
        extractArchive(destPath, extracted);
        const untracked = NodePath.join(extracted, "untracked");
        const files = NodeFS.readdirSync(untracked, { recursive: true, withFileTypes: true })
          .filter((entry) => !entry.isDirectory())
          .map((entry) =>
            NodePath.relative(untracked, NodePath.join(entry.parentPath, entry.name)),
          );
        return {
          untrackedCount,
          files: files.toSorted(),
          record: NodePath.join(untracked, record),
        };
      };
      const keys = "backend/.env\nbackend/.dev-ai-key.json\nbackend/.venv/\n";
      const write = (path: string) => {
        NodeFS.writeFileSync(path, '{"branch":"dev-1"}', { mode: 0o600 });
      };

      const ignored = await untrackedOf("ignored", `${keys}${record}\n`, write);
      expect(ignored.files).toEqual([".gitignore", record]);
      expect(NodeFS.readFileSync(ignored.record, "utf8")).toBe('{"branch":"dev-1"}');
      expect(NodeFS.statSync(ignored.record).mode & 0o777).toBe(0o600);

      const folder = await untrackedOf("folder", "backend/\n", write);
      expect(folder.files).toEqual([".gitignore", record]);

      const seen = await untrackedOf("seen", keys, write);
      expect(seen.files).toEqual([".gitignore", record]);
      expect(seen.untrackedCount).toBe(2);

      const link = await untrackedOf("link", `${keys}${record}\n`, (path) =>
        NodeFS.symlinkSync(".env", path),
      );
      expect(link.files).toEqual([".gitignore"]);
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("refuses with structured snapshot_too_large (uncompressed & encoded caps) and unarchivable special files with zero silent drops", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-caps-"));
    try {
      const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(root);
      const homeDir = NodePath.join(root, "home");
      NodeFS.mkdirSync(homeDir, { recursive: true });

      const wt = NodePath.join(worktreesDir, "wt-big");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/big", wt, "origin/main"]);
      NodeFS.writeFileSync(NodePath.join(wt, "huge.bin"), NodeCrypto.randomBytes(64 * 1024));
      NodeFS.writeFileSync(NodePath.join(wt, "small.txt"), "tiny\n");

      const destPath = NodePath.join(root, "snapshots", "box-too-large.tar.zst");
      let caughtUncompressed: unknown;
      try {
        await exportLocalWorktreeSnapshot({
          worktreePath: wt,
          destPath,
          threadId: "t-big",
          homeDir,
          provider: null,
          maxBytes: 16 * 1024,
        });
      } catch (err) {
        caughtUncompressed = err;
      }
      expect(isT4LocalSnapshotTooLargeError(caughtUncompressed)).toBe(true);
      if (isT4LocalSnapshotTooLargeError(caughtUncompressed)) {
        expect(caughtUncompressed.code).toBe("snapshot_too_large");
        expect(caughtUncompressed.totalBytes).toBeGreaterThan(16 * 1024);
        expect(caughtUncompressed.maxBytes).toBe(16 * 1024);
        expect(caughtUncompressed.offenders[0]?.path).toBe("huge.bin");
      }
      expect(NodeFS.existsSync(destPath)).toBe(false);

      // Encoded base64 cap enforcement.
      let caughtEncoded: unknown;
      try {
        await exportLocalWorktreeSnapshot({
          worktreePath: wt,
          destPath,
          threadId: "t-big",
          homeDir,
          provider: null,
          maxBytes: 512 * 1024,
          maxEncodedBytes: 1024,
        });
      } catch (err) {
        caughtEncoded = err;
      }
      expect(isT4LocalSnapshotTooLargeError(caughtEncoded)).toBe(true);
      if (isT4LocalSnapshotTooLargeError(caughtEncoded)) {
        expect(caughtEncoded.encodedBytes).toBeGreaterThan(1024);
        expect(caughtEncoded.maxEncodedBytes).toBe(1024);
        expect(caughtEncoded.offenders[0]?.path).toBe("huge.bin");
      }
      expect(NodeFS.existsSync(destPath)).toBe(false);

      // Special file (FIFO) fails closed instead of silently skipping.
      NodeFS.unlinkSync(NodePath.join(wt, "huge.bin"));
      NodeChildProcess.execFileSync("mkfifo", [NodePath.join(wt, "named.pipe")]);
      let caughtSpecial: unknown;
      try {
        await exportLocalWorktreeSnapshot({
          worktreePath: wt,
          destPath,
          threadId: "t-pipe",
          homeDir,
          provider: null,
        });
      } catch (err) {
        caughtSpecial = err;
      }
      expect(isT4LocalSnapshotError(caughtSpecial)).toBe(true);
      if (isT4LocalSnapshotError(caughtSpecial)) {
        expect(caughtSpecial.code).toBe("unarchivable_special_file");
        expect(caughtSpecial.path).toBe("named.pipe");
      }
      expect(NodeFS.existsSync(destPath)).toBe(false);
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("isolates single worktree on a no-origin repo fallback and preserves mid-merge conflict state", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-noorigin-"));
    try {
      const baseRepo = NodePath.join(root, "local-only-repo");
      const worktreesDir = NodePath.join(root, "worktrees");
      const homeDir = NodePath.join(root, "home");
      NodeFS.mkdirSync(baseRepo, { recursive: true });
      NodeFS.mkdirSync(worktreesDir, { recursive: true });
      NodeFS.mkdirSync(homeDir, { recursive: true });

      runGit(baseRepo, ["init", "-b", "main"]);
      NodeFS.writeFileSync(NodePath.join(baseRepo, "shared.txt"), "base\n");
      runGit(baseRepo, ["add", "shared.txt"]);
      runGit(baseRepo, ["commit", "-m", "base"]);

      // Sibling worktree + shared stash must STILL be excluded even without origin.
      const wtSibling = NodePath.join(worktreesDir, "wt-sib");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/sib", wtSibling, "main"]);
      NodeFS.writeFileSync(NodePath.join(wtSibling, "sib.txt"), "sibling\n");
      runGit(wtSibling, ["add", "sib.txt"]);
      runGit(wtSibling, ["commit", "-m", "sibling"]);

      NodeFS.writeFileSync(NodePath.join(baseRepo, "shared.txt"), "stashed\n");
      runGit(baseRepo, ["stash", "push", "-m", "no-origin-stash"]);

      // Diverging branch to create a real merge conflict in wtTarget.
      const wtOther = NodePath.join(worktreesDir, "wt-other");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/incoming", wtOther, "main"]);
      NodeFS.writeFileSync(NodePath.join(wtOther, "shared.txt"), "incoming change\n");
      runGit(wtOther, ["add", "shared.txt"]);
      runGit(wtOther, ["commit", "-m", "incoming"]);
      const incomingSha = runGit(wtOther, ["rev-parse", "HEAD"]).trim();

      const wtTarget = NodePath.join(worktreesDir, "wt-conflict");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/target", wtTarget, "main"]);
      NodeFS.writeFileSync(NodePath.join(wtTarget, "shared.txt"), "target change\n");
      runGit(wtTarget, ["add", "shared.txt"]);
      runGit(wtTarget, ["commit", "-m", "target"]);
      const targetHead = runGit(wtTarget, ["rev-parse", "HEAD"]).trim();

      try {
        runGit(wtTarget, ["merge", "feat/incoming"]);
      } catch {
        // Expected merge conflict.
      }

      const destPath = NodePath.join(root, "snapshots", "box-conflict.tar.zst");
      const exported = await exportLocalWorktreeSnapshot({
        worktreePath: wtTarget,
        destPath,
        threadId: "t-conflict",
        homeDir,
        provider: null,
      });
      expect(exported.hasBundle).toBe(true);
      expect(exported.head).toBe(targetHead);
      // Temp extra ref must be cleaned from shared .git.
      expect(runGit(baseRepo, ["for-each-ref", "refs/t4-snap-extra"]).trim()).toBe("");

      const extracted = NodePath.join(root, "extracted-conflict");
      extractArchive(destPath, extracted);

      const baseMeta = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "git", "base-repo.json"), "utf8"),
      ) as Record<string, unknown>;
      expect(baseMeta.thinBundle).toBe(false);
      expect(baseMeta.excludeRef).toBeNull();

      const bundleHeads = runGit(baseRepo, [
        "bundle",
        "list-heads",
        NodePath.join(extracted, "git", "repo.bundle"),
      ])
        .trim()
        .split(/\r?\n/)
        .filter(Boolean);
      expect(bundleHeads.some((line) => line === `${targetHead} refs/heads/feat/target`)).toBe(
        true,
      );
      expect(
        bundleHeads.some((line) => line.startsWith(`${incomingSha} refs/t4-snap-extra/`)),
      ).toBe(true);
      expect(bundleHeads.some((line) => line.includes("feat/sib"))).toBe(false);
      expect(bundleHeads.some((line) => line.includes("refs/stash"))).toBe(false);

      const conflict = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "git", "conflict.json"), "utf8"),
      ) as { unmergedPaths: Array<string>; stateFiles: Array<string> };
      expect(conflict.unmergedPaths).toEqual(["shared.txt"]);
      expect(conflict.stateFiles).toContain("MERGE_HEAD");
      expect(
        NodeFS.readFileSync(NodePath.join(extracted, "git", "conflicted", "shared.txt"), "utf8"),
      ).toContain("<<<<<<<");
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("bundles autostash, orig-head, and head-name branch during a stopped rebase --autostash without leaking sibling branches, and counts skipped plaud files", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-rebase-"));
    try {
      const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(root);
      const homeDir = NodePath.join(root, "home");
      NodeFS.mkdirSync(homeDir, { recursive: true });

      // Sibling worktree + shared stash must stay excluded.
      const wtSib = NodePath.join(worktreesDir, "wt-sib");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/sib-rebase", wtSib, "origin/main"]);
      NodeFS.writeFileSync(NodePath.join(wtSib, "sib.txt"), "sibling\n");
      runGit(wtSib, ["add", "sib.txt"]);
      runGit(wtSib, ["commit", "-m", "sibling"]);

      // Divergent onto branch.
      const wtOnto = NodePath.join(worktreesDir, "wt-onto");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/onto", wtOnto, "origin/main"]);
      NodeFS.writeFileSync(NodePath.join(wtOnto, "README.md"), "theirs\n");
      runGit(wtOnto, ["commit", "-am", "theirs"]);

      // Target worktree stopped in rebase --autostash with uncommitted change + excluded plaud file.
      const wt = NodePath.join(worktreesDir, "wt-rebase");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/rebase-target", wt, "origin/main"]);
      NodeFS.writeFileSync(NodePath.join(wt, "README.md"), "mine\n");
      runGit(wt, ["commit", "-am", "mine"]);
      const origBranchSha = runGit(wt, ["rev-parse", "HEAD"]).trim();
      NodeFS.writeFileSync(NodePath.join(wt, "bin.dat"), Buffer.from("autostashed-change\n"));
      NodeFS.mkdirSync(NodePath.join(wt, "private", "plaud"), { recursive: true });
      NodeFS.writeFileSync(NodePath.join(wt, "private", "plaud", "rec.txt"), "local only");

      try {
        runGit(wt, ["rebase", "--autostash", "feat/onto"]);
      } catch {
        // Expected rebase conflict.
      }
      const gitDirAbs = runGit(wt, ["rev-parse", "--absolute-git-dir"]).trim();
      const autostashSha = NodeFS.readFileSync(
        NodePath.join(gitDirAbs, "rebase-merge", "autostash"),
        "utf8",
      ).trim();

      const destPath = NodePath.join(root, "snapshots", "box-rebase.tar.zst");
      const exported = await exportLocalWorktreeSnapshot({
        worktreePath: wt,
        destPath,
        threadId: "t-rebase",
        homeDir,
        provider: null,
      });

      expect(exported.branch).toBe("HEAD");
      expect(exported.hasBundle).toBe(true);
      expect(exported.skippedPlaudCount).toBe(1);
      expect(
        runGit(baseRepo, ["for-each-ref", "refs/t4-snap-head", "refs/t4-snap-extra"]).trim(),
      ).toBe("");

      const extracted = NodePath.join(root, "extracted-rebase");
      extractArchive(destPath, extracted);

      const localRefs = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "git", "local-refs.json"), "utf8"),
      ) as Array<{ ref: string; oid: string }>;
      expect(localRefs).toEqual([{ ref: "refs/heads/feat/rebase-target", oid: origBranchSha }]);

      const bundleHeads = runGit(baseRepo, [
        "bundle",
        "list-heads",
        NodePath.join(extracted, "git", "repo.bundle"),
      ])
        .trim()
        .split(/\r?\n/)
        .filter(Boolean);
      expect(bundleHeads.some((l) => l === `${origBranchSha} refs/heads/feat/rebase-target`)).toBe(
        true,
      );
      expect(bundleHeads.some((l) => l.startsWith(`${autostashSha} refs/t4-snap-extra/`))).toBe(
        true,
      );
      expect(bundleHeads.some((l) => l.includes("feat/sib-rebase"))).toBe(false);
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("exports worktree/thread-scoped .cache/t4-review and .cache/t4-ui-proof gates into provider-manifest while excluding auth, symlinks, dot-files, and unrelated threads/worktrees (AI-805)", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-review-"));
    try {
      const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(root);
      const homeDir = NodePath.join(root, "home");
      NodeFS.mkdirSync(homeDir, { recursive: true });

      const wt = NodePath.join(worktreesDir, "wt-review");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/review-cache-test", wt, "origin/main"]);
      const wtReal = NodeFS.realpathSync(wt);
      const otherWt = `${wtReal}-other`;

      const tid = "t4-owner:abc/123";
      const attachedTid = "t4-attached-99";
      const otherTid = "t4-owner:abc/123-other";
      const sanitizeUi = (s: string) => s.replace(/[^A-Za-z0-9_.-]+/g, "_").slice(0, 120);
      const shaHex = (s: string) => NodeCrypto.createHash("sha256").update(s).digest("hex");
      const sha16 = (s: string) => shaHex(s).slice(0, 16);

      const writeHome = (rel: string, content: string) => {
        const full = NodePath.join(homeDir, rel);
        NodeFS.mkdirSync(NodePath.dirname(full), { recursive: true });
        NodeFS.writeFileSync(full, content);
        return full;
      };

      const wtFullHash = shaHex(wtReal);
      const otherWtFullHash = shaHex(otherWt);
      const expectedIncluded: Array<string> = [];
      const addExpected = (rel: string, content: string) => {
        writeHome(rel, content);
        expectedIncluded.push(rel);
      };

      // 1. `.cache/t4-ui-proof`: worktree buckets + thread buckets (owner & attached).
      for (const bucket of [
        "gate",
        "gate-branch",
        "last-round",
        "latest",
        "failures",
        "preflight",
      ] as const) {
        addExpected(
          `.cache/t4-ui-proof/${bucket}/${wtFullHash}/scope.json`,
          JSON.stringify({ bucket, ok: true }),
        );
      }
      addExpected(
        `.cache/t4-ui-proof/threads/${sanitizeUi(tid)}.json`,
        JSON.stringify({ thread: tid, pass: true }),
      );
      addExpected(
        `.cache/t4-ui-proof/asked/${sanitizeUi(tid)}.json`,
        JSON.stringify({ thread: tid, key: "k1" }),
      );
      addExpected(
        `.cache/t4-ui-proof/threads/${sanitizeUi(attachedTid)}.json`,
        JSON.stringify({ thread: attachedTid, pass: true }),
      );

      // Excluded under `.cache/t4-ui-proof`.
      writeHome(".cache/t4-ui-proof/auth/cookies.json", '{"cookie":"secret"}');
      writeHome(".cache/t4-ui-proof/auth/nested/session.json", '{"token":"secret"}');
      writeHome(`.cache/t4-ui-proof/gate/${otherWtFullHash}/scope.json`, '{"other":true}');
      writeHome(`.cache/t4-ui-proof/threads/${sanitizeUi(otherTid)}.json`, '{"other":true}');
      writeHome(`.cache/t4-ui-proof/gate/${wtFullHash}/.tmp-writing.json`, '{"tmp":true}');
      writeHome(`.cache/t4-ui-proof/gate/${wtFullHash}/notes.txt`, "not json");
      const symlinkTarget = writeHome("outside-target.json", '{"escape":true}');
      NodeFS.symlinkSync(
        symlinkTarget,
        NodePath.join(homeDir, ".cache", "t4-ui-proof", "gate", wtFullHash, "link.json"),
      );

      // 2. `.cache/t4-review`: `code` and `ai` (exact branch scopeId + alternate-branch worktree match).
      const codeScopeId = sha16(`code:${wtReal}:feat/review-cache-test`);
      for (const bucket of ["gate", "latest", "failures", "base"] as const) {
        addExpected(
          `.cache/t4-review/code/${bucket}/${codeScopeId}.json`,
          JSON.stringify({ kind: "code", bucket }),
        );
      }
      const aiScopeId = sha16(`ai:${wtReal}:feat/review-cache-test`);
      addExpected(`.cache/t4-review/ai/gate/${aiScopeId}.json`, JSON.stringify({ pass: true }));

      // Alternate branch in the same worktree matched via JSON mention -> sibling gate propagates too.
      addExpected(
        ".cache/t4-review/code/latest/altbranch0000001.json",
        JSON.stringify({ cwd: wtReal, proofDir: "/home/max/artifacts/AI-805/code-proof/alt" }),
      );
      addExpected(
        ".cache/t4-review/code/gate/altbranch0000001.json",
        JSON.stringify({ pass: true, scopeLabel: "wt-review@old-branch" }),
      );

      // Excluded under `code`/`ai`: prefix-collision worktree, >256 KB file, dotfile, symlink.
      writeHome(
        ".cache/t4-review/code/latest/prefixcollision1.json",
        JSON.stringify({ cwd: otherWt }),
      );
      writeHome(
        ".cache/t4-review/code/latest/oversized0000001.json",
        JSON.stringify({ cwd: wtReal, pad: "x".repeat(270 * 1024) }),
      );
      writeHome(".cache/t4-review/code/gate/.tmp.json", JSON.stringify({ cwd: wtReal }));
      NodeFS.symlinkSync(
        symlinkTarget,
        NodePath.join(homeDir, ".cache", "t4-review", "code", "gate", "sym.json"),
      );

      // 3. `.cache/t4-review`: `plan`, `prod`, `comms` (anchor files + JSON field matches + scope propagation).
      const planRoundKey = "2026-12-30T10:00:00Z";
      const planAnchorHash = sha16(tid);
      const planScopeId = sha16(`plan:${tid}:${planRoundKey}`);
      addExpected(
        `.cache/t4-review/plan/last-round/${planAnchorHash}.json`,
        JSON.stringify({ roundKey: planRoundKey, roundNum: 2 }),
      );
      addExpected(
        `.cache/t4-review/plan/gate/${planScopeId}.json`,
        JSON.stringify({ pass: true, scopeLabel: "plan-round-2" }),
      );
      addExpected(
        ".cache/t4-review/plan/latest/planbytid0000001.json",
        JSON.stringify({ threadId: tid, cwd: "/other" }),
      );

      const prodApprovalId = "appr-42";
      const prodAnchorHash = sha16(wtReal);
      const prodScopeId = sha16(`prod:${wtReal}:${prodApprovalId}`);
      addExpected(
        `.cache/t4-review/prod/last-approval/${prodAnchorHash}.json`,
        JSON.stringify({ approvalId: prodApprovalId }),
      );
      addExpected(
        `.cache/t4-review/prod/gate/${prodScopeId}.json`,
        JSON.stringify({ pass: true, scopeLabel: "prod:appr-42" }),
      );
      addExpected(
        ".cache/t4-review/prod/latest/prodbyrepo000001.json",
        JSON.stringify({ repo: wtReal }),
      );
      addExpected(
        ".cache/t4-review/prod/gate/prodbyrepo000001.json",
        JSON.stringify({ pass: true }),
      );

      addExpected(
        ".cache/t4-review/comms/gate/commsbylabel0001.json",
        JSON.stringify({ pass: true, scopeLabel: `email:foo[${tid}]` }),
      );
      addExpected(
        ".cache/t4-review/comms/latest/commsbythread001.json",
        JSON.stringify({ thread: attachedTid }),
      );

      // Excluded unrelated `plan`/`prod`/`comms` caches.
      writeHome(
        `.cache/t4-review/plan/last-round/${sha16(otherTid)}.json`,
        JSON.stringify({ roundKey: "r1" }),
      );
      writeHome(
        ".cache/t4-review/plan/latest/otherthread00001.json",
        JSON.stringify({ threadId: otherTid, cwd: otherWt }),
      );
      writeHome(
        ".cache/t4-review/comms/gate/othercomms000001.json",
        JSON.stringify({ scopeLabel: `email:foo[${otherTid}]` }),
      );

      const destPath = NodePath.join(root, "snapshots", "box-review.tar.zst");
      const exported = await exportLocalWorktreeSnapshot({
        worktreePath: wt,
        destPath,
        threadId: tid,
        attachedThreadIds: [attachedTid],
        homeDir,
        provider: null,
      });

      const extracted = NodePath.join(root, "extracted-review");
      extractArchive(destPath, extracted);

      const manifest = JSON.parse(
        NodeFS.readFileSync(NodePath.join(extracted, "provider-manifest.json"), "utf8"),
      ) as Array<{ base: string; relPath: string; stageRel: string }>;

      expect(exported.providerFileCount).toBe(expectedIncluded.length);
      expect(manifest.every((entry) => entry.base === "home")).toBe(true);
      expect(manifest.map((entry) => entry.relPath).toSorted()).toEqual(
        expectedIncluded.toSorted(),
      );
      for (const entry of manifest) {
        expect(NodeFS.existsSync(NodePath.join(extracted, "provider", entry.stageRel))).toBe(true);
      }
      expect(manifest.some((entry) => entry.relPath.includes("/auth/"))).toBe(false);
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("carries the session's own checkpoints in a file of their own, and never fails for them (AI-823)", async () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-ckpt-"));
    try {
      const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(root);
      const homeDir = NodePath.join(root, "home");
      NodeFS.mkdirSync(homeDir, { recursive: true });
      const wt = NodePath.join(worktreesDir, "wt");
      runGit(baseRepo, ["worktree", "add", "-b", "feat/ckpt", wt, "origin/main"]);

      const scopes = "refs/t3/orchestration-v2/checkpoints";
      const checkpoint = (ref: string, contents: string) => {
        NodeFS.writeFileSync(NodePath.join(wt, "work.txt"), contents);
        runGit(wt, ["add", "work.txt"]);
        const tree = runGit(wt, ["write-tree"]).trim();
        const commit = runGit(wt, ["commit-tree", tree, "-p", "HEAD", "-m", "t3"]).trim();
        runGit(wt, ["update-ref", ref, commit]);
        runGit(wt, ["rm", "-q", "--cached", "work.txt"]);
        return `${commit} ${ref}`;
      };
      const own = [
        checkpoint(`${scopes}/own/ordinal/0`, "zero\n"),
        checkpoint(`${scopes}/own/ordinal/1`, "one\n"),
        checkpoint(`${scopes}/child/ordinal/0`, "child\n"),
      ];
      // Another session's, in the clone both share.
      checkpoint(`${scopes}/other/ordinal/0`, "other\n");

      const move = async (name: string, maxBytes?: number) => {
        const destPath = NodePath.join(root, "snapshots", `${name}.tar.zst`);
        const exported = await exportLocalWorktreeSnapshot({
          worktreePath: wt,
          destPath,
          threadId: "t-ckpt",
          checkpointRefPrefixes: [`${scopes}/own`, `${scopes}/child`, `${scopes}/none`],
          homeDir,
          provider: null,
          ...(maxBytes === undefined ? {} : { maxBytes }),
        });
        const extracted = NodePath.join(root, `extracted-${name}`);
        extractArchive(destPath, extracted);
        return { exported, bundle: NodePath.join(extracted, "git", "checkpoints.bundle") };
      };

      const moved = await move("moved");
      expect(moved.exported.checkpointsLeftBehind).toBe(null);
      expect(
        runGit(baseRepo, ["bundle", "list-heads", moved.bundle]).trim().split("\n").toSorted(),
      ).toEqual(own.toSorted());
      // Without mainline's 2 MiB, and a fresh clone of the origin can read it.
      expect(NodeFS.statSync(moved.bundle).size).toBeLessThan(64 * 1024);
      const clone = NodePath.join(root, "clone");
      runGit(root, ["clone", "-q", NodePath.join(root, "origin.git"), clone]);
      runGit(clone, ["fetch", "-q", moved.bundle, "refs/t3/*:refs/t3/*"]);
      expect(runGit(clone, ["show", `${scopes}/own/ordinal/1:work.txt`])).toBe("one\n");

      // No room left for them: the work itself still moves.
      const full = await move("full", moved.exported.totalUncompressedBytes - 1);
      expect(full.exported.checkpointsLeftBehind).toContain("bytes");
      expect(NodeFS.existsSync(full.bundle)).toBe(false);

      // An unreadable checkpoint neither.
      const broken = runGit(wt, ["rev-parse", `${scopes}/own/ordinal/0^{tree}`]).trim();
      NodeFS.rmSync(
        NodePath.join(baseRepo, ".git", "objects", broken.slice(0, 2), broken.slice(2)),
        { force: true },
      );
      const unreadable = await move("unreadable");
      expect(unreadable.exported.checkpointsLeftBehind).not.toBe(null);
      expect(NodeFS.readdirSync(NodePath.dirname(unreadable.bundle)).join(" ")).not.toContain(
        "checkpoints",
      );
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });
});

describe("the thread an export runs in (AI-962)", () => {
  useLauncher();

  /** A folder to pack, and a temp folder that only this test's exports use. */
  const makeExport = () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-local-snap-thread-"));
    const at = (name: string) => NodePath.join(root, name);
    for (const name of ["work", "home", "tmp", "bin", "snapshots"]) NodeFS.mkdirSync(at(name));
    NodeFS.writeFileSync(at("work/notes.txt"), "notes\n");
    vi.stubEnv("TMPDIR", at("tmp"));
    return {
      at,
      input: {
        worktreePath: at("work"),
        destPath: at("snapshots/box.tar.zst"),
        threadId: "t-thread",
        homeDir: at("home"),
        provider: null,
      },
      useInstead: (command: "git" | "tar", script: string) => {
        NodeFS.writeFileSync(at(`bin/${command}`), `#!/bin/sh\n${script}\n`, { mode: 0o755 });
        vi.stubEnv("PATH", `${at("bin")}:${process.env.PATH}`);
      },
      leftBehind: () => ["tmp", "snapshots"].flatMap((name) => NodeFS.readdirSync(at(name))),
      [Symbol.dispose]: () => {
        vi.unstubAllEnvs();
        NodeFS.rmSync(root, { recursive: true, force: true });
      },
    };
  };
  const failureOf = (exporting: Promise<unknown>) =>
    exporting.then(
      () => undefined,
      (cause: unknown) => cause,
    );
  const nextThread = () =>
    new Promise<NodeWorkerThreads.Worker>((resolve) => {
      process.once("worker", resolve);
    });

  it("keeps T3's event loop turning while it packs a folder with many files", async () => {
    using made = makeExport();
    for (let n = 0; n < 3_000; n += 1) NodeFS.writeFileSync(made.at(`work/${n}.txt`), `${n}\n`);
    const longestGapDuring = async (pack: () => Promise<{ readonly untrackedCount: number }>) => {
      const gaps = NodePerfHooks.monitorEventLoopDelay({ resolution: 1 });
      gaps.enable();
      expect((await pack()).untrackedCount).toBe(3_001);
      gaps.disable();
      return gaps.max;
    };

    const inItsThread = await longestGapDuring(() => exportLocalWorktreeSnapshot(made.input));
    setLocalSnapshotHost({
      execFile: LaunchProcess.execFile,
      takeGitTurn: async () => () => undefined,
    });
    const onThisThread = await longestGapDuring(() =>
      packLocalWorktree(made.input, localSnapshotWorkPaths(made.input.destPath)),
    );
    expect(inItsThread).toBeLessThan(onThisThread / 3);
  });

  it("gives back a missing worktree, a failed tar and a folder it cannot make, and cleans up", async () => {
    using made = makeExport();
    const missing = made.at("gone");
    const noWorktree = await failureOf(
      exportLocalWorktreeSnapshot({ ...made.input, worktreePath: missing }),
    );
    expect(isT4LocalSnapshotError(noWorktree)).toBe(true);
    expect(noWorktree).toMatchObject({
      code: "invalid_input",
      message: `worktreePath does not exist or is unreadable: ${missing}`,
      cause: { message: expect.stringContaining("ENOENT") },
    });

    const noFolder = await failureOf(
      exportLocalWorktreeSnapshot({
        ...made.input,
        destPath: made.at("work/notes.txt/box.tar.zst"),
      }),
    );
    expect(noFolder).toBeInstanceOf(Error);
    expect(isT4LocalSnapshotError(noFolder)).toBe(false);
    expect(noFolder).toMatchObject({ message: expect.stringMatching(/^E[A-Z]+: .*notes\.txt/) });

    made.useInstead("tar", "echo half > \"$3\"; echo 'no space left' >&2; exit 2");
    const noArchive = await failureOf(exportLocalWorktreeSnapshot(made.input));
    expect(isT4LocalSnapshotError(noArchive)).toBe(true);
    expect(noArchive).toMatchObject({
      code: "export_failed",
      message: expect.stringMatching(/^tar .* failed: no space left$/),
      cause: { cause: { message: "Ended with exit code 2" } },
    });
    expect(made.leftBehind()).toEqual([]);
  });

  it("fails with a reason when the thread dies, and removes what it and its command wrote", async () => {
    using made = makeExport();
    NodeChildProcess.execFileSync("mkfifo", [made.at("began"), made.at("go-on")]);
    made.useInstead(
      "tar",
      `echo half > "$3"; echo > ${made.at("began")}; cat ${made.at("go-on")}; echo more > "$3"`,
    );
    const started = nextThread();
    const failure = failureOf(exportLocalWorktreeSnapshot(made.input));
    const thread = await started;
    await NodeFS.promises.readFile(made.at("began"));
    expect(made.leftBehind()).toEqual([
      expect.stringMatching(/^t4-local-snap-stage-/),
      expect.stringMatching(/^\.box\.tar\.zst\..*\.tmp$/),
    ]);

    await thread.terminate();
    await NodeFS.promises.writeFile(made.at("go-on"), "");
    const died = await failure;
    expect(isT4LocalSnapshotError(died)).toBe(true);
    expect(died).toMatchObject({
      code: "export_failed",
      message: "the thread that packs the session's files stopped: exit code 1",
    });
    expect(made.leftBehind()).toEqual([]);
  });

  it("gives each of several exports of one repository its own commit", async () => {
    using made = makeExport();
    const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(made.at("tmp"));
    const heads = [1, 2, 3, 4].map((n) => {
      const worktreePath = NodePath.join(worktreesDir, `wt-${n}`);
      runGit(baseRepo, ["worktree", "add", "--detach", worktreePath, "origin/main"]);
      runGit(worktreePath, ["commit", "--allow-empty", "-m", `commit ${n}`]);
      return { n, worktreePath, head: runGit(worktreePath, ["rev-parse", "HEAD"]).trim() };
    });
    const packed = await Promise.all(
      heads.map(async ({ n, worktreePath }) => {
        const destPath = made.at(`snapshots/box-${n}.tar.zst`);
        await exportLocalWorktreeSnapshot({ ...made.input, worktreePath, destPath });
        extractArchive(destPath, made.at(`out-${n}`));
        const bundle = made.at(`out-${n}/git/repo.bundle`);
        return runGit(baseRepo, ["bundle", "list-heads", bundle]).trim();
      }),
    );
    expect(packed).toEqual(heads.map(({ head }) => `${head} refs/t4-snap-head`));
    expect(runGit(baseRepo, ["for-each-ref", "refs/t4-snap-head"])).toBe("");
  });

  it("lets the next export of a repository begin when a thread dies while it pins refs there", async () => {
    using made = makeExport();
    const { baseRepo, worktreesDir } = setupMultiWorktreeRepo(made.at("tmp"));
    const worktreePath = NodePath.join(worktreesDir, "wt");
    runGit(baseRepo, ["worktree", "add", "--detach", worktreePath, "origin/main"]);
    runGit(worktreePath, ["commit", "--allow-empty", "-m", "work"]);
    NodeChildProcess.execFileSync("mkfifo", [made.at("began"), made.at("go-on")]);
    const git = NodeChildProcess.execFileSync("sh", ["-c", "command -v git"], { encoding: "utf8" });
    made.useInstead(
      "git",
      `case "$*" in *" bundle create "*)
        mkdir ${made.at("first")} && echo > ${made.at("began")} && cat ${made.at("go-on")};;
      esac
      exec ${git.trim()} "$@"`,
    );

    const started = nextThread();
    const failure = failureOf(exportLocalWorktreeSnapshot({ ...made.input, worktreePath }));
    const thread = await started;
    await NodeFS.promises.readFile(made.at("began"));
    await thread.terminate();
    const destPath = made.at("snapshots/next.tar.zst");
    const next = exportLocalWorktreeSnapshot({ ...made.input, worktreePath, destPath });
    await NodeFS.promises.writeFile(made.at("go-on"), "");
    expect(await failure).toMatchObject({ code: "export_failed" });
    expect(await next).toMatchObject({ snapshotPath: destPath, hasBundle: true });
  });
});
