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

const tempDirs: Array<string> = [];
const makeTempDir = () => {
  const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-agy-instructions-"));
  tempDirs.push(dir);
  return dir;
};

afterEach(() => {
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
});
