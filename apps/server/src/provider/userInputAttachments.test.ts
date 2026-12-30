// oxlint-disable effecttsgo/node-builtin-import -- writes fixture attachment files synchronously in temp directories
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { extractedTextPath } from "../attachmentPaths.ts";
import * as ServerConfig from "../config.ts";
import * as T4Sql from "../t4/T4Sql.ts";
import { ensureSessionBoxKeyPair, type SessionBoxConfig } from "../t4/remote/sessionBoxConfig.ts";
import { startMockSessionAgent } from "../t4/remote/SessionBoxMockAgent.testkit.ts";
import * as T4SessionBoxManager from "../t4/remote/T4SessionBoxManager.ts";
import * as T4SessionBoxStore from "../t4/remote/T4SessionBoxStore.ts";
import * as DocumentText from "./DocumentText.ts";
import { appendUserInputAttachmentPaths } from "./userInputAttachments.ts";

const layer = Layer.merge(
  ServerConfig.layerTest(process.cwd(), { prefix: "t3-answer-paths-" }),
  DocumentText.layer,
).pipe(Layer.provideMerge(NodeServices.layer));

const attachment = {
  type: "file" as const,
  id: "thread-1-00000000-0000-4000-8000-0000000000aa-txt",
  name: 'spec "final".txt',
  mimeType: "text/plain",
  sizeBytes: 4,
};

describe("userInputAttachments", () => {
  it.effect("keeps selected values intact and appends an actual readable server path", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const path = NodePath.join(config.attachmentsDir, `${attachment.id}.txt`);
      NodeFS.writeFileSync(path, "spec");
      const original = { q: ["First", "Second"], other: "No file" };
      const answers = yield* appendUserInputAttachmentPaths({
        answers: original,
        attachmentsDir: config.attachmentsDir,
        attachmentsByQuestionId: { q: [attachment] },
      });
      expect(answers.q).toEqual([
        "First",
        "Second",
        `Attached file "spec \\"final\\".txt": ${JSON.stringify(path)}`,
      ]);
      expect(answers.other).toBe("No file");
      expect(original.q).toEqual(["First", "Second"]);
      expect(NodeFS.readFileSync(path, "utf8")).toBe("spec");
      const specialKey = yield* appendUserInputAttachmentPaths({
        answers: {},
        attachmentsDir: config.attachmentsDir,
        attachmentsByQuestionId: { ["__proto__"]: [attachment] },
      });
      expect(Object.keys(specialKey)).toEqual(["__proto__"]);
      expect(specialKey["__proto__"]).toContain(JSON.stringify(path));
    }).pipe(Effect.provide(layer)),
  );

  it.effect("extracts supported documents and appends both original and extracted paths", () =>
    Effect.gen(function* () {
      const config = yield* ServerConfig.ServerConfig;
      const file = {
        ...attachment,
        id: attachment.id.replace(/txt$/, "ipynb"),
        name: "survey.ipynb",
        mimeType: "application/x-ipynb+json",
      };
      const path = NodePath.join(config.attachmentsDir, `${file.id}.ipynb`);
      NodeFS.writeFileSync(
        path,
        JSON.stringify({
          cells: [{ cell_type: "markdown", source: ["# Survey\n", "Vessel: Larkspur"] }],
        }),
      );
      const answers = yield* appendUserInputAttachmentPaths({
        answers: { q: "Read this" },
        attachmentsDir: config.attachmentsDir,
        attachmentsByQuestionId: { q: [file] },
      });
      expect(answers.q).toContain(JSON.stringify(path));
      const sidecar = extractedTextPath(path);
      expect(answers.q).toContain(`text extracted to: ${JSON.stringify(sidecar)}`);
      expect(NodeFS.readFileSync(sidecar, "utf8")).toContain("Vessel: Larkspur");
    }).pipe(Effect.provide(layer)),
  );

  it.effect(
    "preserves corrupt documents, PDFs and unknown binaries without an extracted path",
    () =>
      Effect.gen(function* () {
        const config = yield* ServerConfig.ServerConfig;
        for (const extension of ["docx", "ipynb", "zip", "pdf"]) {
          const file = {
            ...attachment,
            id: attachment.id.replace(/txt$/, extension),
            name: `broken.${extension}`,
          };
          const path = NodePath.join(config.attachmentsDir, `${file.id}.${extension}`);
          NodeFS.writeFileSync(path, "invalid document");
          const answers = yield* appendUserInputAttachmentPaths({
            answers: {},
            attachmentsDir: config.attachmentsDir,
            attachmentsByQuestionId: { q: [file] },
          });
          expect(answers.q).toContain(JSON.stringify(path));
          expect(answers.q).not.toContain("text extracted");
          expect(NodeFS.existsSync(extractedTextPath(path))).toBe(false);
          expect(NodeFS.readFileSync(path, "utf8")).toBe("invalid document");
        }
      }).pipe(Effect.provide(layer)),
  );

  it.effect(
    "stages user-input attachments onto the owning Session Box and persists them for wake restore (AI-796)",
    () =>
      Effect.gen(function* () {
        const tmp = yield* Effect.acquireRelease(
          Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-uia-sb-"))),
          (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
        );
        const homeDir = NodePath.join(tmp, "home");
        const pair = ensureSessionBoxKeyPair(
          NodePath.join(homeDir, ".config", "t4", "session-box-ed25519.pem"),
        );
        const agentRoot = NodePath.join(tmp, "agent-root");
        const agent = yield* Effect.acquireRelease(
          Effect.promise(() =>
            startMockSessionAgent({
              boxId: "box-uia",
              client: "usa-rs",
              publicKey: pair.publicKey,
              fsRoot: agentRoot,
            }),
          ),
          (started) => Effect.promise(() => started.close()),
        );
        const cfg: SessionBoxConfig = {
          enabled: true,
          client: "usa-rs",
          projects: ["usa-rs"],
          relayProxyUrl: null,
          previewProxyUrl: null,
          relayIp: "172.31.0.5",
          idleMinutes: 10,
          deleteStoppedAfterHours: 4,
          snapshotRetentionDays: 30,
          maxRunning: 10,
          maxSnapshotBytes: 524_288_000,
          instanceType: "r8i.large",
          pricingMode: "spot-first",
          ed25519KeyPath: pair.privateKeyPath,
          snapshotDir: NodePath.join(tmp, "snaps"),
          activeIndexPath: NodePath.join(tmp, "session-boxes.active"),
          mockEndpoint: agent.url,
          devboxBin: "/defaults/bin/devbox",
          devPortRange: null,
          mopePublicHost: null,
          worktreesDir: "/t3/worktrees",
        };
        const storeLayer = T4SessionBoxStore.layerWithOptions({
          activeIndexPath: cfg.activeIndexPath,
        }).pipe(Layer.provide(T4Sql.layerMemory));
        const sbLayer = T4SessionBoxManager.layerWithOptions({
          config: () => cfg,
          env: {},
          homeDir,
          healthPollIntervalMs: 10,
          healthTimeoutMs: 5_000,
        }).pipe(Layer.provideMerge(storeLayer));

        yield* Effect.gen(function* () {
          const config = yield* ServerConfig.ServerConfig;
          const store = yield* T4SessionBoxStore.T4SessionBoxStore;
          const now = DateTime.formatIso(DateTime.nowUnsafe());
          yield* store.upsertBox({
            boxId: "box-uia",
            threadId: "thread-uia",
            projectId: "p-1",
            worktreePath: "/t3/worktrees/uia",
            branch: "main",
            instanceId: "i-uia",
            privateIp: "172.31.0.10",
            directEndpoint: agent.url,
            az: null,
            instanceType: null,
            pricingMode: "spot-first",
            state: "running",
            lastActiveAt: now,
            stoppedAt: null,
            hibernatedAt: null,
            terminatedAt: null,
            snapshotPath: null,
            snapshotSha256: null,
            snapshotCreatedAt: null,
            cachedGitStatusJson: null,
            preferredPortLo: null,
            sessionMetadataJson: null,
            attachedThreadsJson: null,
            error: null,
            createdAt: now,
            updatedAt: now,
          });

          const localPath = NodePath.join(config.attachmentsDir, `${attachment.id}.txt`);
          NodeFS.writeFileSync(localPath, "card-attachment-bytes");

          const answers = yield* appendUserInputAttachmentPaths({
            answers: { q: "See file" },
            attachmentsDir: config.attachmentsDir,
            attachmentsByQuestionId: { q: [attachment] },
            threadId: "thread-uia",
          });
          const expectedRemote = `/tmp/t3-attachments/box-uia/${attachment.id}.txt`;
          expect(answers.q).toContain(JSON.stringify(expectedRemote));

          const row = yield* store.getByBoxId("box-uia");
          const meta = JSON.parse(
            row?.sessionMetadataJson ?? "{}",
          ) as T4SessionBoxManager.SessionBoxProviderMetadata;
          expect(meta.stagedNativeAttachments).toEqual([{ localPath, remotePath: expectedRemote }]);
        }).pipe(Effect.provide(Layer.merge(layer, sbLayer)));
      }),
  );
});
