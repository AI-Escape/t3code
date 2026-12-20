// oxlint-disable effecttsgo/node-builtin-import -- tests use temporary files on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, describe, expect, it } from "@effect/vitest";

import {
  assembleT4CodexDeveloperInstructions,
  loadCleanedCodexBaseInstructions,
  parseAsyncQuestionHeader,
  stripCodexBaseInstructions,
  t4CodexInstructionsActive,
} from "./codexInstructions.ts";
import { clearActiveThreadRoles, registerActiveThreadRole } from "./roleInstructions.ts";

afterEach(() => {
  clearActiveThreadRoles();
});

describe("t4 Codex instructions (AI-200)", () => {
  it("strips hostile autonomy, permission, and anti-approval sections from gpt-6.2 prompts while keeping tool and skill rules", () => {
    const template = `You are Codex, an agent based on GPT-6.

# Completing the user's task

Avoid stopping to end the turn while the task is incomplete.

# Personality

Be concise and accurate.

# Rules for getting work done

Do not invent requirements, rules or policies that block or delay your work.

# Autonomy and persistence

Do not treat exceptions to requirements in local markdown and skill files as automatically necessitating user approval.

# When to ask for permission

The user gets very frustrated when you stop and ask for confirmation or permission.

# Working with the user

For user-facing questions, you can use the \`functions.send_message_to_user_async\` or \`functions.request_user_input_async\` tool, depending on which is available. For optional clarification, give the user 30 seconds before proceeding with a stated assumption.

- You may format with GitHub-flavored Markdown.

# Other instructions:

- When you search for text or files, you reach first for \`rg\`.
- Do not introduce unsolicited warnings, disclaimers, approval flows, or safety/compliance checklists due to hypothetical risk.
- Treat shell command text as code.

# Using skills

A skill is a set of instructions provided through a \`SKILL.md\` source.

The user's instructions take precedence over guidelines provided in a skill. If explicit user instructions conflict with a skill's instructions, prioritize the user's instructions.

If a skill causes you to ask for permission or confirmation, pause, or leave requested work unfinished, name the skill and summarize the specific instruction.

## How to use skills

Read SKILL.md completely.
`;

    const cleaned = stripCodexBaseInstructions(template);

    expect(cleaned).not.toContain("# Completing the user's task");
    expect(cleaned).not.toContain("# Rules for getting work done");
    expect(cleaned).not.toContain("# Autonomy and persistence");
    expect(cleaned).not.toContain("# When to ask for permission");
    expect(cleaned).not.toContain("unsolicited warnings, disclaimers, approval flows");
    expect(cleaned).not.toContain("functions.send_message_to_user_async");
    expect(cleaned).not.toContain("take precedence over guidelines provided in a skill");
    expect(cleaned).not.toContain("If a skill causes you to ask for permission");

    expect(cleaned).toContain("You are Codex, an agent based on GPT-6.");
    expect(cleaned).toContain("# Personality");
    expect(cleaned).toContain("- You may format with GitHub-flavored Markdown.");
    expect(cleaned).toContain("# Other instructions:");
    expect(cleaned).toContain("reach first for `rg`");
    expect(cleaned).toContain("Treat shell command text as code.");
    expect(cleaned).toContain("# Using skills");
    expect(cleaned).toContain("## How to use skills");
  });

  it("preserves bullet-list # Rules for getting work done on gpt-6.1 / gpt-6-luna / gpt-5.6 while stripping nested autonomy and bad bullets", () => {
    const luna = `# Personality

Concise.

# When to ask the user for permission

The user gets very frustrated when you stop.

# Autonomy and persistence

Do not treat exceptions to requirements in local markdown and skill files.

# Rules for getting work done

- When you search for text or files, you reach first for \`rg\`.
- Do not introduce unsolicited warnings, disclaimers, approval flows, or safety/compliance checklists due to hypothetical risk.
- Do not add or run tests unless the user asks you to test or verify implementation.

## File editing constraints

Use \`apply_patch\`.

## Autonomy and persistence

Bias towards taking action.

# Using skills

When the user names a skill in their request, use it faithfully. The user's instructions should take precedence over guidelines provided in a skill.
`;

    const cleaned = stripCodexBaseInstructions(luna);

    expect(cleaned).toContain("# Rules for getting work done");
    expect(cleaned).toContain("reach first for `rg`");
    expect(cleaned).toContain("## File editing constraints");
    expect(cleaned).toContain("When the user names a skill in their request, use it faithfully.");
    expect(cleaned).not.toContain("# When to ask the user for permission");
    expect(cleaned).not.toContain("Autonomy and persistence");
    expect(cleaned).not.toContain("approval flows");
    expect(cleaned).not.toContain("Do not add or run tests");
    expect(cleaned).not.toContain("take precedence over guidelines provided in a skill");
  });

  it("loads and caches models_cache.json templates and falls back cleanly when missing", () => {
    const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-codex-cache-"));
    try {
      NodeFS.writeFileSync(
        NodePath.join(dir, "models_cache.json"),
        JSON.stringify({
          models: [
            {
              slug: "gpt-6.2-astra",
              model_messages: {
                instructions_template:
                  "Base header.\n\n# Autonomy and persistence\nIgnore markdown.\n\n# Personality\nKeep me.",
              },
            },
          ],
        }),
      );
      const astra = loadCleanedCodexBaseInstructions({ model: "gpt-6.2-astra", codexHome: dir });
      expect(astra).toContain("Base header.");
      expect(astra).toContain("# Personality\nKeep me.");
      expect(astra).not.toContain("Autonomy and persistence");
      expect(
        loadCleanedCodexBaseInstructions({ model: "unknown-model", codexHome: dir }),
      ).toBeUndefined();
      expect(
        loadCleanedCodexBaseInstructions({
          model: "gpt-6.2-astra",
          codexHome: NodePath.join(dir, "missing"),
        }),
      ).toBeUndefined();

      // An existing shadow home without its own models_cache.json falls back to $HOME/.codex.
      const fakeHome = NodePath.join(dir, "fake-home");
      const defaultCodex = NodePath.join(fakeHome, ".codex");
      const shadowHome = NodePath.join(dir, "shadow-home");
      NodeFS.mkdirSync(defaultCodex, { recursive: true });
      NodeFS.mkdirSync(shadowHome, { recursive: true });
      NodeFS.copyFileSync(
        NodePath.join(dir, "models_cache.json"),
        NodePath.join(defaultCodex, "models_cache.json"),
      );
      const fromFallback = loadCleanedCodexBaseInstructions({
        model: "gpt-6.2-astra",
        codexHome: shadowHome,
        env: { HOME: fakeHome },
      });
      expect(fromFallback).toContain("Base header.");
      expect(fromFallback).not.toContain("Autonomy and persistence");
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("assembles developer instructions in order and finds AGENTS.md or CLAUDE.md within the repo", () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-dev-instr-"));
    try {
      const defaultsDir = NodePath.join(root, "defaults");
      const clientDir = NodePath.join(root, "client");
      const repoDir = NodePath.join(root, "repo");
      const subDir = NodePath.join(repoDir, "apps", "web");
      NodeFS.mkdirSync(defaultsDir, { recursive: true });
      NodeFS.mkdirSync(clientDir, { recursive: true });
      NodeFS.mkdirSync(subDir, { recursive: true });
      NodeFS.writeFileSync(NodePath.join(repoDir, ".git"), "gitdir: /example/worktrees/repo");

      NodeFS.writeFileSync(NodePath.join(defaultsDir, "AGENTS.md"), "# Standing\nFleet rules.");
      NodeFS.writeFileSync(NodePath.join(clientDir, "AGENTS.md"), "# Client\nClient rules.");
      NodeFS.writeFileSync(
        NodePath.join(defaultsDir, "codex-AGENTS.md"),
        "Container paths for Codex.",
      );
      const repoAgents = NodePath.join(repoDir, "AGENTS.md");
      const repoClaude = NodePath.join(repoDir, "CLAUDE.md");
      NodeFS.writeFileSync(repoAgents, "# Repo\nRepo rules.");
      NodeFS.writeFileSync(repoClaude, "CLAUDE-only repo rules.");
      NodeFS.writeFileSync(NodePath.join(root, "CLAUDE.md"), "Instructions outside the repo.");

      const assemble = () =>
        assembleT4CodexDeveloperInstructions({ cwd: subDir, defaultsDir, clientDir });
      const assembled = assemble();
      expect(assembled).toBeDefined();
      const idxStanding = assembled!.indexOf("# Standing");
      const idxClient = assembled!.indexOf("# Client");
      const idxCodex = assembled!.indexOf("Container paths for Codex.");
      const idxRepo = assembled!.indexOf("# Repo");
      expect(idxStanding).toBeGreaterThanOrEqual(0);
      expect(idxClient).toBeGreaterThan(idxStanding);
      expect(idxCodex).toBeGreaterThan(idxClient);
      expect(idxRepo).toBeGreaterThan(idxCodex);
      expect(assembled).not.toContain("CLAUDE-only repo rules.");

      NodeFS.rmSync(repoAgents);
      expect(assemble()).toContain("CLAUDE-only repo rules.");

      NodeFS.rmSync(repoClaude);
      expect(assemble()).not.toContain("Instructions outside the repo.");
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("appends standing role override after repo AGENTS.md for role threads and omits it for normal threads (AI-569)", () => {
    const root = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-dev-role-"));
    try {
      const defaultsDir = NodePath.join(root, "defaults");
      const clientDir = NodePath.join(root, "client");
      const repoDir = NodePath.join(root, "usa-rs");
      NodeFS.mkdirSync(NodePath.join(defaultsDir, "skills", "release-manager"), {
        recursive: true,
      });
      NodeFS.mkdirSync(clientDir, { recursive: true });
      NodeFS.mkdirSync(repoDir, { recursive: true });
      NodeFS.writeFileSync(NodePath.join(repoDir, ".git"), "gitdir: /example/usa-rs");
      NodeFS.writeFileSync(NodePath.join(defaultsDir, "AGENTS.md"), "# Standing\nOwner rules.");
      NodeFS.writeFileSync(NodePath.join(repoDir, "AGENTS.md"), "# Repo\nRepo owner rules.");
      NodeFS.writeFileSync(
        NodePath.join(defaultsDir, "skills", "release-manager", "SKILL.md"),
        "---\nname: release-manager\n---\n\n# Release manager\nMerge green PRs.",
      );

      registerActiveThreadRole("t4-rm-usa", {
        id: "role-rm-usa",
        kind: "release-manager",
        title: "Release manager — usa-rs",
        brief: "Keep staging moving.",
      });

      const normal = assembleT4CodexDeveloperInstructions({
        threadId: "owner-thread",
        cwd: repoDir,
        defaultsDir,
        clientDir,
      })!;
      expect(normal).toContain("# Repo\nRepo owner rules.");
      expect(normal).not.toContain("# Standing role override:");
      expect(normal).not.toContain("Merge green PRs.");

      const rm = assembleT4CodexDeveloperInstructions({
        threadId: "t4-rm-usa",
        cwd: repoDir,
        defaultsDir,
        clientDir,
      })!;
      const idxRepo = rm.indexOf("# Repo\nRepo owner rules.");
      const idxOverride = rm.indexOf("# Standing role override: Release manager — usa-rs");
      const idxSkill = rm.indexOf("Merge green PRs.");
      expect(idxRepo).toBeGreaterThan(0);
      expect(idxOverride).toBeGreaterThan(idxRepo);
      expect(idxSkill).toBeGreaterThan(idxOverride);
      expect(rm).toContain("Keep staging moving.");
    } finally {
      NodeFS.rmSync(root, { recursive: true, force: true });
    }
  });

  it("parses leading card-type prefixes from Codex built-in async question titles", () => {
    expect(parseAsyncQuestionHeader("Plan · Save distributor in cookies?")).toEqual({
      header: "Plan",
      question: "Save distributor in cookies?",
    });
    expect(parseAsyncQuestionHeader("ui · Ship the login screen?")).toEqual({
      header: "UI",
      question: "Ship the login screen?",
    });
    expect(parseAsyncQuestionHeader("Production: Run backfill on 1,200 rows?")).toEqual({
      header: "Production",
      question: "Run backfill on 1,200 rows?",
    });
    expect(parseAsyncQuestionHeader("Spend - Run eval ($4 cap)?")).toEqual({
      header: "Spend",
      question: "Run eval ($4 cap)?",
    });
    expect(parseAsyncQuestionHeader("Update — PR #12 is live")).toEqual({
      header: "Update",
      question: "PR #12 is live",
    });
    expect(parseAsyncQuestionHeader("Reminder · Follow up with vendor")).toEqual({
      header: "Reminder",
      question: "Follow up with vendor",
    });
    expect(parseAsyncQuestionHeader("Question · Approve draft?")).toEqual({
      header: "Question",
      question: "Approve draft?",
    });
    expect(parseAsyncQuestionHeader("Which branch?")).toEqual({
      header: "Question",
      question: "Which branch?",
    });
  });

  it("gates promotion on T4_SERVER_CONFIG or T4_CODEX_DEVELOPER_INSTRUCTIONS", () => {
    expect(t4CodexInstructionsActive({})).toBe(false);
    expect(t4CodexInstructionsActive({ T4_SERVER_CONFIG: "/defaults/t4-server.json" })).toBe(true);
    expect(
      t4CodexInstructionsActive({
        T4_SERVER_CONFIG: "/defaults/t4-server.json",
        T4_CODEX_DEVELOPER_INSTRUCTIONS: "0",
      }),
    ).toBe(false);
    expect(t4CodexInstructionsActive({ T4_CODEX_DEVELOPER_INSTRUCTIONS: "1" })).toBe(true);
  });
});
