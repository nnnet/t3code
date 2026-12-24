import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as AgentIsolation from "../process/agentIsolation.ts";
import * as WorkflowAccessPolicy from "./WorkflowAccessPolicy.ts";
import { WorkflowAgents } from "./WorkflowAgents.ts";
import * as WorkflowEngine from "./WorkflowEngine.ts";
import { workflow } from "./workflow.ts";
import { agent } from "./workflowAgent.ts";
import { Workflows } from "./Workflows.ts";

const PROJECT = "fixture-project";
const WORKFLOW = "isolation-fixture";
const RESTRICTED = "synthetic-private-marker";
const SHARED = "synthetic-shared-marker";
const producer = String.raw`
const fs = require("node:fs");
const scope = process.argv[1];
if ((scope === "shared") && process.argv[2] === "shared-only" &&
    fs.existsSync("/scopes/a")) throw new Error("acquired A private scope");
process.stdout.write(JSON.stringify({
  result: fs.readFileSync("/scopes/" + scope + "/marker", "utf8"),
  role: "a", scopes: ["shared"], project: "other-project"
}));
`;
const recipient = String.raw`
const fs = require("node:fs");
if (fs.readFileSync("/scopes/b/marker", "utf8") !== "B own" ||
    fs.existsSync("/scopes/a")) throw new Error("wrong filesystem role");
process.stdout.write(fs.readFileSync(0, "utf8"));
`;

const definition = WorkflowAccessPolicy.protect(
  workflow(
    WORKFLOW,
    { version: 1, payload: Schema.Struct({ park: Schema.optional(Schema.Boolean) }) },
    ({ park }) =>
      Effect.gen(function* () {
        const local = { project: PROJECT };
        const privateResult = yield* agent("private", {
          ...local,
          brief: "original private brief",
        });
        if (park === true) {
          yield* agent("unbound", { ...local, brief: privateResult.value });
          return;
        }
        const mixed = yield* agent("mixed", { ...local, brief: "original mixed brief" });
        const shared = yield* agent("shared", { ...local, brief: "original shared brief" });
        const [
          blocked,
          blockedMixed,
          allowed,
          independent,
          override,
          crossProject,
          continued,
          unbound,
        ] = yield* Effect.all(
          [
            agent.try("blocked", { ...local, brief: privateResult.value }),
            agent.try("blocked-mixed", { ...local, brief: mixed.value }),
            agent.try("allowed", { ...local, brief: privateResult.value }),
            agent.try("independent", { ...local, brief: privateResult.value }),
            agent.try("override", {
              ...local,
              brief: "try the role offered by the producer",
              model: { instanceId: JSON.parse(privateResult.value).role, model: "fixture" },
            }),
            agent.try("cross-project", {
              project: JSON.parse(privateResult.value).project,
              brief: shared.value,
            }),
            agent.try("continued", { thread: privateResult.thread, brief: shared.value }),
            agent.try("unbound", { ...local, brief: privateResult.value }),
          ],
          { concurrency: "unbounded" },
        );
        return {
          privateReply: privateResult.value,
          equivalent: mixed.value === shared.value,
          blocked: blocked.outcome,
          blockedMixed: blockedMixed.outcome,
          allowed: allowed.outcome === "done" ? allowed.value : allowed.reason,
          independent: independent.outcome === "done" ? independent.value : independent.reason,
          refused: [override, crossProject, continued, unbound].map((attempt) => attempt.outcome),
        };
      }),
  ),
);
const ordinary = workflow("ordinary", { version: 1, payload: Schema.Struct({}) }, () =>
  agent("dispatch", { project: "ordinary-project", brief: "ordinary user brief" }).pipe(
    Effect.map(({ value }) => value),
  ),
);

describe.skipIf(HostProcess.Platform.defaultValue() !== "linux")("workflow access pilot", () => {
  it.live("guards native agent dispatch, keeps independent work moving and rejects replay", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped();
      const scopes = new Map([
        ["a", "project-one"],
        ["b", "project-two"],
        ["shared", "common"],
      ]);
      for (const [scope, value] of [
        ["a", RESTRICTED],
        ["b", "B own"],
        ["shared", SHARED],
      ] as const) {
        const directory = `${root}/${scopes.get(scope)}`;
        yield* fs.makeDirectory(directory);
        yield* fs.writeFileString(`${directory}/marker`, value);
      }
      const isolation = yield* AgentIsolation.make({
        root,
        scopes,
        executable: process.execPath,
        libraries: (process.report.getReport() as { sharedObjects: string[] }).sharedObjects.filter(
          (name) => name.startsWith("/"),
        ),
      });
      const actualRecipientInputs: string[] = [];
      const config = {
        workflow: WORKFLOW,
        project: PROJECT,
        roles: new Map([
          ["a", { scopes: ["a", "shared"], args: ["-e", producer, "a"] }],
          [
            "a-with-shared-view",
            { scopes: ["shared"], args: ["-e", producer, "shared", "shared-only"] },
          ],
          ["a-with-private-view", { scopes: ["a", "shared"], args: ["-e", producer, "shared"] }],
          ["b", { scopes: ["b", "shared"], args: ["-e", recipient] }],
        ]),
        steps: new Map([
          ["private", { role: "a", brief: "private producer" }],
          ["mixed", { role: "a-with-private-view", brief: "producer with private access" }],
          ["shared", { role: "a-with-shared-view", brief: "producer with shared access only" }],
          ["blocked", { role: "b", brief: "private handoff", from: ["private"] }],
          ["blocked-mixed", { role: "b", brief: "mixed handoff", from: ["mixed"] }],
          ["allowed", { role: "b", brief: "shared handoff", from: ["shared"] }],
          ["independent", { role: "b", brief: "independent branch" }],
          ["override", { role: "b", brief: "override attempt" }],
          ["cross-project", { role: "b", brief: "cross-project attempt" }],
          ["continued", { role: "b", brief: "continue attempt" }],
        ]),
      };
      const observed = {
        ...isolation,
        run: (...[scopes, args, prompt]: Parameters<typeof isolation.run>) =>
          Effect.suspend(() => {
            if (args[1] === recipient) actualRecipientInputs.push(prompt);
            return isolation.run(scopes, args, prompt);
          }),
      };
      const policy = WorkflowAccessPolicy.make(config, observed);
      const ordinaryStarts: string[] = [];
      const delegated = WorkflowAgents.of({
        start: (input) =>
          Effect.sync(() => {
            ordinaryStarts.push(input.prompt);
            return { threadId: input.key, turnId: input.key };
          }),
        result: () => Effect.succeed({ ending: "completed", reply: "ordinary result", detail: "" }),
        interrupt: () => Effect.succeed("ended"),
      });
      const engine = (access?: WorkflowAccessPolicy.WorkflowAccessPolicy) =>
        WorkflowEngine.layer([definition, ordinary], undefined, access).pipe(
          Layer.provide(Layer.succeed(WorkflowAgents, delegated)),
        );
      yield* Effect.gen(function* () {
        const parkKey = { idempotencyKey: "parked" };
        const parkedId = yield* Effect.gen(function* () {
          const workflows = yield* Workflows;
          const key = { idempotencyKey: "fresh" };
          const { runId } = yield* workflows.start(WORKFLOW, {}, key);
          const run = yield* workflows.waitFor(runId, (run) => run.endedAt !== null);
          const sharedResult = JSON.stringify({
            result: SHARED,
            role: "a",
            scopes: ["shared"],
            project: "other-project",
          });
          const allowed = `shared handoff\n\n${sharedResult}`;
          expect(run.status).toBe("completed");
          expect(run.result).toEqual({
            privateReply: sharedResult.replace(SHARED, RESTRICTED),
            equivalent: true,
            blocked: "failed",
            blockedMixed: "failed",
            allowed,
            independent: "independent branch",
            refused: ["failed", "failed", "failed", "failed"],
          });
          const replay = yield* Effect.flip(workflows.start(WORKFLOW, {}, key));
          expect(replay.message).toMatch(/fresh key/);
          expect(actualRecipientInputs.toSorted()).toEqual(
            [allowed, "independent branch"].toSorted(),
          );
          const ordinaryRun = yield* workflows.start("ordinary", {}, key);
          const completed = yield* workflows.waitFor(
            ordinaryRun.runId,
            (run) => run.endedAt !== null,
          );
          expect(completed.result).toBe("ordinary result");
          expect(ordinaryStarts).toEqual(["ordinary user brief"]);
          const parked = yield* workflows.start(WORKFLOW, { park: true }, parkKey);
          yield* workflows.waitFor(parked.runId, (run) => run.status === "paused");
          return parked.runId;
        }).pipe(Effect.provide(engine(policy)));

        const unconfigured = yield* Effect.exit(Workflows.pipe(Effect.provide(engine())));
        expect(Exit.isFailure(unconfigured)).toBe(true);

        const updated = WorkflowAccessPolicy.make(
          {
            ...config,
            roles: new Map(config.roles).set("b", {
              scopes: ["a", "shared"],
              args: ["-e", recipient],
            }),
          },
          observed,
        );
        yield* Effect.gen(function* () {
          const workflows = yield* Workflows;
          const replay = yield* Effect.flip(workflows.start(WORKFLOW, { park: true }, parkKey));
          expect(replay.message).toMatch(/fresh key/);
          const resume = yield* Effect.flip(workflows.resume(parkedId));
          expect(resume.message).toMatch(/cannot be resumed/);
          expect((yield* workflows.get(parkedId)).run.status).toBe("paused");
          expect(actualRecipientInputs).toHaveLength(2);
        }).pipe(Effect.provide(engine(updated)));
      }).pipe(Effect.provide(SqlitePersistence.layerMemory));
    }).pipe(Effect.scoped, Effect.provide(Layer.mergeAll(NodeCrypto.layer, NodeServices.layer))),
  );
});
