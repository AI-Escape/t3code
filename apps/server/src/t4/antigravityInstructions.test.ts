// oxlint-disable effecttsgo/node-builtin-import -- tests use temporary files on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { afterEach, describe, expect, it } from "@effect/vitest";

import {
  assembleT4AntigravitySystemInstructions,
  buildT4AntigravitySystemPromptAppend,
  t4AntigravitySystemInstructionsActive,
} from "./antigravityInstructions.ts";
import { clearActiveThreadRoles, registerActiveThreadRole } from "./roleInstructions.ts";

const tempDirs: Array<string> = [];
const makeTempDir = () => {
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-agy-instructions-"));
  tempDirs.push(dir);
  return dir;
};

afterEach(() => {
  clearActiveThreadRoles();
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir !== undefined) NodeFS.rmSync(dir, { recursive: true, force: true });
  }
});

describe("antigravityInstructions", () => {
  it("enables automatically when T4_SERVER_CONFIG is set and honors explicit overrides", () => {
    expect(t4AntigravitySystemInstructionsActive({})).toBe(false);
    expect(t4AntigravitySystemInstructionsActive({ T4_SERVER_CONFIG: "/defaults/t4.json" })).toBe(
      true,
    );
    expect(
      t4AntigravitySystemInstructionsActive({
        T4_SERVER_CONFIG: "/defaults/t4.json",
        T4_ANTIGRAVITY_SYSTEM_INSTRUCTIONS: "0",
      }),
    ).toBe(false);
    expect(t4AntigravitySystemInstructionsActive({ T4_ANTIGRAVITY_SYSTEM_INSTRUCTIONS: "1" })).toBe(
      true,
    );
  });

  it("wraps fleet and client instructions in order and deduplicates symlinks", () => {
    const root = makeTempDir();
    const defaultsDir = NodePath.join(root, "defaults");
    const clientDir = NodePath.join(root, "client");
    NodeFS.mkdirSync(defaultsDir);
    NodeFS.mkdirSync(clientDir);
    NodeFS.writeFileSync(NodePath.join(defaultsDir, "AGENTS.md"), "fleet rule\n");
    NodeFS.writeFileSync(NodePath.join(clientDir, "AGENTS.md"), "client rule\n");

    expect(assembleT4AntigravitySystemInstructions({ defaultsDir, clientDir })).toBe(
      "<t4_fleet_instructions>\nfleet rule\n</t4_fleet_instructions>\n\n<t4_client_instructions>\nclient rule\n</t4_client_instructions>",
    );

    const dupClientDir = NodePath.join(root, "dup-client");
    NodeFS.mkdirSync(dupClientDir);
    NodeFS.symlinkSync(
      NodePath.join(defaultsDir, "AGENTS.md"),
      NodePath.join(dupClientDir, "AGENTS.md"),
    );
    expect(assembleT4AntigravitySystemInstructions({ defaultsDir, clientDir: dupClientDir })).toBe(
      "<t4_fleet_instructions>\nfleet rule\n</t4_fleet_instructions>",
    );
  });

  it("returns base unchanged when inactive or files are absent, and prepends when active", () => {
    const root = makeTempDir();
    const defaultsDir = NodePath.join(root, "defaults");
    const clientDir = NodePath.join(root, "client");
    NodeFS.mkdirSync(defaultsDir);
    NodeFS.mkdirSync(clientDir);
    expect(
      buildT4AntigravitySystemPromptAppend("<base/>", {
        T4_SERVER_CONFIG: "/defaults/t4-server.json",
        T4_DEFAULTS_DIR: defaultsDir,
        T4_CLIENT_DIR: clientDir,
      }),
    ).toBe("<base/>");

    NodeFS.writeFileSync(NodePath.join(defaultsDir, "AGENTS.md"), "fleet");
    expect(
      buildT4AntigravitySystemPromptAppend("<base/>", {
        T4_DEFAULTS_DIR: defaultsDir,
        T4_CLIENT_DIR: clientDir,
      }),
    ).toBe("<base/>");
    expect(
      buildT4AntigravitySystemPromptAppend("<base/>", {
        T4_SERVER_CONFIG: "/defaults/t4-server.json",
        T4_DEFAULTS_DIR: defaultsDir,
        T4_CLIENT_DIR: clientDir,
      }),
    ).toBe("<t4_fleet_instructions>\nfleet\n</t4_fleet_instructions>\n\n<base/>");
  });

  it("appends <t4_role_instructions> for active standing role threads and omits it for normal threads (AI-569)", () => {
    const root = makeTempDir();
    const defaultsDir = NodePath.join(root, "defaults");
    const clientDir = NodePath.join(root, "client");
    const repoDir = NodePath.join(root, "app");
    NodeFS.mkdirSync(NodePath.join(defaultsDir, "skills", "standing-role"), { recursive: true });
    NodeFS.mkdirSync(NodePath.join(defaultsDir, "skills", "role-sentry-watch"), {
      recursive: true,
    });
    NodeFS.mkdirSync(clientDir, { recursive: true });
    NodeFS.mkdirSync(repoDir, { recursive: true });
    NodeFS.writeFileSync(NodePath.join(defaultsDir, "AGENTS.md"), "fleet");
    NodeFS.writeFileSync(
      NodePath.join(defaultsDir, "skills", "standing-role", "SKILL.md"),
      "# Standing role\nBase protocol.",
    );
    NodeFS.writeFileSync(
      NodePath.join(defaultsDir, "skills", "role-sentry-watch", "SKILL.md"),
      "# Sentry watch\nTriage Sentry.",
    );

    registerActiveThreadRole("t4-role-sentry", {
      id: "role-sentry",
      kind: "sentry-watch",
      title: "Sentry watch — app",
      brief: "Skip noise.",
    });

    const env = { T4_SERVER_CONFIG: "/defaults/t4-server.json" };
    const normal = buildT4AntigravitySystemPromptAppend("<base/>", {
      env,
      threadId: "owner-thread",
      cwd: repoDir,
      defaultsDir,
      clientDir,
    });
    expect(normal).toBe("<t4_fleet_instructions>\nfleet\n</t4_fleet_instructions>\n\n<base/>");

    const roleAppend = buildT4AntigravitySystemPromptAppend("<base/>", {
      env,
      threadId: "t4-role-sentry",
      cwd: repoDir,
      defaultsDir,
      clientDir,
    });
    expect(roleAppend).toContain(
      "<t4_fleet_instructions>\nfleet\n</t4_fleet_instructions>\n\n<base/>\n\n<t4_role_instructions>\n# Standing role override: Sentry watch — app (sentry-watch)",
    );
    expect(roleAppend).toContain("## Current role brief\n\nSkip noise.");
    expect(roleAppend).toContain("# Sentry watch\nTriage Sentry.");
    expect(roleAppend.endsWith("</t4_role_instructions>")).toBe(true);
  });
});
