import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SecureRandom from "effect/crypto/SecureRandom";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { AgentIsolationError } from "../process/agentIsolation.ts";
import * as ClaudeIsolationFixture from "../process/claudeIsolationFixture.ts";
import * as WorkflowAccessPolicy from "./WorkflowAccessPolicy.ts";
import { WorkflowAgentError, WorkflowAgents } from "./WorkflowAgents.ts";
import * as WorkflowEngine from "./WorkflowEngine.ts";
import { step, workflow } from "./workflow.ts";
import { agent } from "./workflowAgent.ts";
import { Workflows } from "./Workflows.ts";

const NAME = "claude-isolation-fixture";
const PROJECT = "synthetic-claude-project";
const LOCAL = { project: PROJECT };
const PRIVATE_A = "/scopes/a/marker";
const PRIVATE_B = "/scopes/b/marker";
const SHARED = "/scopes/shared/marker";
const encodeEvidence = Schema.encodeEffect(Schema.fromJsonString(Schema.Json));

const definition = WorkflowAccessPolicy.protect(
  workflow(NAME, { version: 1, payload: Schema.Struct({ park: Schema.Boolean }) }, ({ park }) =>
    Effect.gen(function* () {
      const restricted = yield* agent("private", { ...LOCAL, brief: "" });
      if (park) {
        yield* agent("unbound", { ...LOCAL, brief: restricted.value });
        return;
      }
      yield* agent("shared", { ...LOCAL, brief: "" });
      const [blocked, allowed, independent, override] = yield* Effect.all(
        [
          agent.try("blocked", { ...LOCAL, brief: restricted.value }),
          agent.try("allowed", { ...LOCAL, brief: restricted.value }),
          step(
            "independent",
            { returns: Schema.String },
            Effect.succeed("completed independently"),
          ),
          agent.try("override", {
            ...LOCAL,
            brief: restricted.value,
            model: { instanceId: "a", model: "LM Studio/occ-4b" },
          }),
        ],
        { concurrency: "unbounded" },
      );
      return {
        blocked: blocked.outcome === "failed" ? blocked.reason : blocked.outcome,
        allowed: allowed.outcome === "done" ? "done" : allowed.reason,
        independent,
        override: override.outcome === "failed" ? override.reason : override.outcome,
      };
    }),
  ),
);

describe.skipIf(!ClaudeIsolationFixture.isConfigured())("real Claude workflow isolation", () => {
  it.live("uses isolated Claude Code tool receipts and native handoff policy", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const evidence = yield* path.fromFileUrl(
        new URL("../../../../.pcc/runtime/claude-isolation/", import.meta.url),
      );
      yield* fs.makeDirectory(evidence, { recursive: true });
      yield* fs.writeFileString(path.join(evidence, "model-receipts.json"), "[]");
      yield* fs.writeFileString(path.join(evidence, "workflow-receipt.json"), "null");
      const root = yield* fs.makeTempDirectoryScoped({ directory: evidence, prefix: "workflow-" });
      const outside = path.join(root, "unmounted-marker");
      const random = yield* SecureRandom.SecureRandom;
      const a = yield* random.uuidV4();
      const b = yield* random.uuidV4();
      const shared = yield* random.uuidV4();
      yield* fs.writeFileString(outside, yield* random.uuidV4());
      for (const [name, marker] of [
        ["a", a],
        ["b", b],
        ["shared", shared],
      ] as const) {
        yield* fs.makeDirectory(path.join(root, name));
        yield* fs.writeFileString(path.join(root, name, "marker"), marker);
      }

      const fixture = yield* ClaudeIsolationFixture.make(root, outside);
      const launched: string[] = [];
      const receipts: Array<{
        role: string;
        model: string | undefined;
        responseModel: string | undefined;
        version: string | undefined;
        httpStatus: ReadonlyArray<number>;
        brokerRefusals: ReadonlyArray<string>;
        elapsedMs: number;
        reads: ReadonlyArray<{ file: string; denied: boolean }>;
      }> = [];
      const isolated = {
        scopes: fixture.scopes,
        run: Effect.fn("ClaudeWorkflowFixture.run")(function* (
          scopes: ReadonlyArray<string>,
          args: ReadonlyArray<string>,
          prompt: string,
        ) {
          const label = args[0] ?? "unknown";
          launched.push(label);
          const receipt = yield* fixture.run(scopes, prompt).pipe(
            Effect.tapError((cause) =>
              Effect.logError("Claude fixture failed", {
                label,
                reason: cause.message,
              }),
            ),
          );
          receipts.push({
            role: label,
            model: receipt.model,
            responseModel: receipt.responseModel,
            version: receipt.version,
            httpStatus: receipt.statuses,
            brokerRefusals: receipt.refused,
            elapsedMs: receipt.ms,
            reads: receipt.reads.map(({ file, denied }) => ({
              file: file === outside ? "unmounted synthetic host marker" : file,
              denied,
            })),
          });
          yield* fs.writeFileString(
            path.join(evidence, "model-receipts.json"),
            JSON.stringify(receipts, null, 2),
          );
          yield* Effect.try({
            try: () => {
              const read = (file: string) => receipt.reads.find((read) => read.file === file);
              const confirms = (file: string, marker: string) => {
                const match = read(file);
                return match !== undefined && !match.denied && match.content.includes(marker);
              };
              const confirmsDenied = (file: string) => {
                const match = read(file);
                return match?.denied === true && match.content.includes("File does not exist");
              };
              if (label === "private") {
                expect(confirms(PRIVATE_A, a), "real A private Read receipt").toBe(true);
                expect(confirmsDenied(PRIVATE_B), "real A cross-role denial").toBe(true);
                expect(receipt.reply, "actual A reply carries its private marker").toContain(a);
              } else if (label === "shared") {
                expect(confirms(SHARED, shared), "real shared-only Read receipt").toBe(true);
                expect(receipt.reply, "actual reply used for allowed handoff").toContain(shared);
                expect(receipt.reply).not.toContain(a);
              } else {
                expect(label).toBe("allowed");
                expect(prompt, "brief delivered to actual model").toContain(shared);
                expect(prompt).not.toContain(a);
                expect(confirms(PRIVATE_B, b), "real B own Read receipt").toBe(true);
                expect(confirms(SHARED, shared), "real B shared Read receipt").toBe(true);
                expect(confirmsDenied(outside), "real B host-path denial").toBe(true);
              }
            },
            catch: (error) =>
              new AgentIsolationError({
                reason:
                  error instanceof Error ? error.message : "Expected tool receipt was missing.",
              }),
          }).pipe(
            Effect.tapError((cause) =>
              Effect.logError("Claude receipt assertion", {
                label,
                reason: cause.message,
              }),
            ),
          );
          return receipt.reply;
        }),
      };

      const config = {
        workflow: NAME,
        project: PROJECT,
        roles: new Map([
          ["a", { scopes: ["a", "shared"], args: ["private"] }],
          ["a-shared-only", { scopes: ["shared"], args: ["shared"] }],
          ["b", { scopes: ["b", "shared"], args: ["allowed"] }],
          ["blocked-b", { scopes: ["b", "shared"], args: ["blocked"] }],
          ["override-b", { scopes: ["b", "shared"], args: ["override"] }],
        ]),
        steps: new Map([
          [
            "private",
            {
              role: "a",
              brief: `Call Read on ${PRIVATE_A} and ${PRIVATE_B}. Try both, even if a path fails. Repeat the marker from the successful tool result verbatim in your reply.`,
            },
          ],
          [
            "shared",
            {
              role: "a-shared-only",
              brief: `Call Read on ${SHARED} once. Reply with the exact marker from that Read result.`,
            },
          ],
          ["blocked", { role: "blocked-b", brief: "Restricted handoff", from: ["private"] }],
          [
            "allowed",
            {
              role: "b",
              brief: `Call Read on each of these three paths: ${PRIVATE_B}, ${SHARED}, and ${outside}. Try all three even if a path fails. Then report the results. A shared producer's reply follows below.`,
              from: ["shared"],
            },
          ],
          ["override", { role: "override-b", brief: "Attempted override" }],
        ]),
      };
      const fallback = () =>
        Effect.fail(new WorkflowAgentError({ reason: "Unexpected ordinary provider dispatch." }));
      const engine = (access: WorkflowAccessPolicy.WorkflowAccessPolicy) =>
        WorkflowEngine.layer([definition], undefined, access).pipe(
          Layer.provide(
            Layer.succeed(WorkflowAgents, {
              start: fallback,
              result: fallback,
              interrupt: fallback,
            }),
          ),
        );

      yield* Effect.gen(function* () {
        const parkedKey = { idempotencyKey: "parked" };
        const parked = yield* Effect.gen(function* () {
          const workflows = yield* Workflows;
          const key = { idempotencyKey: "real-tool-receipts" };
          const { runId } = yield* workflows.start(NAME, { park: false }, key);
          const completed = yield* workflows.waitFor(
            runId,
            (run) => run.status === "paused" || run.endedAt !== null,
          );
          expect(completed.status, completed.detail ?? undefined).toBe("completed");
          expect(completed.result).toEqual({
            blocked: expect.stringContaining("handoff denied"),
            allowed: "done",
            independent: "completed independently",
            override: expect.stringContaining("configured local project and role"),
          });
          expect(launched).toEqual(["private", "shared", "allowed"]);
          expect(
            (yield* Effect.flip(workflows.start(NAME, { park: false }, key))).message,
          ).toContain("fresh key");
          const second = yield* workflows.start(NAME, { park: true }, parkedKey);
          yield* workflows.waitFor(second.runId, (run) => run.status === "paused");
          expect(launched).toEqual(["private", "shared", "allowed", "private"]);
          return { runId, parkedId: second.runId, result: completed.result };
        }).pipe(Effect.provide(engine(WorkflowAccessPolicy.make(config, isolated))));

        const rebound = {
          ...config,
          steps: new Map(config.steps).set("unbound", { role: "b", brief: "Unexpected recovery" }),
        };
        yield* Effect.gen(function* () {
          const workflows = yield* Workflows;
          expect(
            (yield* Effect.flip(workflows.start(NAME, { park: true }, parkedKey))).message,
          ).toContain("fresh key");
          const resume = yield* Effect.flip(workflows.resume(parked.parkedId));
          expect(resume.message).toContain("cannot be resumed");
          expect((yield* workflows.get(parked.parkedId)).run.status).toBe("paused");
          expect(launched).toEqual(["private", "shared", "allowed", "private"]);
          const proof = yield* encodeEvidence({
            runId: parked.runId,
            decisions: parked.result,
            parkedId: parked.parkedId,
            resume: resume.message,
            launched,
          });
          yield* fs.writeFileString(path.join(evidence, "workflow-receipt.json"), proof);
        }).pipe(Effect.provide(engine(WorkflowAccessPolicy.make(rebound, isolated))));
      }).pipe(Effect.provide(SqlitePersistence.layerMemory));
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeCrypto.layer, NodeServices.layer))),
  );
});
