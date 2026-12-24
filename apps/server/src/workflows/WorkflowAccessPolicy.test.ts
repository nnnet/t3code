import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as AgentIsolation from "../process/agentIsolation.ts";
import * as WorkflowAccessPolicy from "./WorkflowAccessPolicy.ts";
import { WorkflowAgentError, WorkflowAgents } from "./WorkflowAgents.ts";
import * as WorkflowEngine from "./WorkflowEngine.ts";
import * as Store from "./WorkflowStore.ts";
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

describe("recipient revocation during a producer authorization", () => {
  const cases = (
    [
      ["dispatch", 1],
      ["publication", 2],
      ["delivery", 3],
      ["replay", 4],
      ["cancelled replay", 4],
    ] as const
  ).flatMap(([phase, gatedCheck]) =>
    (phase === "cancelled replay" ? [false] : [true, false]).map((revoke) => ({
      phase,
      gatedCheck,
      revoke,
      access: revoke ? "revoked" : "unchanged",
    })),
  );
  it.live.each(cases)("$phase with $access recipient access", ({ phase, gatedCheck, revoke }) => {
    const cancel = phase === "cancelled replay";
    const replayPhase = cancel || phase === "replay";
    return Effect.gen(function* () {
      const scope = yield* Effect.scope;
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const readyToReplay = yield* Deferred.make<string>();
      const finishRun = yield* Deferred.make<void>();
      const prompts: string[] = [];
      let permitted = true;
      let checks = 0;
      let recipientSample: boolean | undefined;
      let lastRecipientSample: boolean | undefined;
      let downstreamOutcome: "done" | "failed" | undefined;
      const reply = "synthetic-recipient-result";
      const policy = WorkflowAccessPolicy.make(
        {
          workflow: WORKFLOW,
          project: PROJECT,
          roles: new Map([
            ["producer", { scopes: ["shared"], args: ["producer"] }],
            ["recipient", { scopes: ["shared"], args: ["recipient"] }],
            ["consumer", { scopes: ["shared"], args: ["consumer"] }],
          ]),
          steps: new Map([
            ["produce", { role: "producer", brief: "source" }],
            ["receive", { role: "recipient", brief: "recipient", from: ["produce"] }],
            ["consume", { role: "consumer", brief: "consumer", from: ["receive"] }],
          ]),
          durable: {
            revision: "recipient-race",
            buildDigest: "a".repeat(64),
            checkpointStep: "unused-checkpoint",
            principals: new Map([
              ["producer", "source-principal"],
              ["recipient", "target-principal"],
              ["consumer", "consumer-principal"],
            ]),
            authorize: (role, _scopes, operation) =>
              Effect.gen(function* () {
                if (role === "recipient") {
                  recipientSample = permitted;
                  return permitted;
                }
                if (operation === "handoff" && ++checks === gatedCheck) {
                  yield* Deferred.succeed(entered, undefined);
                  yield* Deferred.await(release).pipe(Effect.interruptible);
                }
                return true;
              }),
          },
        },
        {
          scopes: new Set(["shared"]),
          run: (_scopes, args, prompt) =>
            Effect.sync(() => {
              if (args[0] === "producer") return SHARED;
              prompts.push(prompt);
              return args[0] === "consumer" ? "consumer-result" : reply;
            }),
        },
      );
      const bound = policy.bind();
      const unexpected = () => Effect.die("Protected agent reached ordinary dispatch");
      const ordinaryAgents = WorkflowAgents.of({
        start: unexpected,
        result: unexpected,
        interrupt: unexpected,
      });
      const protectedWorkflow = WorkflowAccessPolicy.protect(
        workflow(WORKFLOW, { version: 1, payload: Schema.Struct({}) }, () =>
          Effect.gen(function* () {
            yield* agent("produce", { project: PROJECT, brief: "" });
            const outcome = yield* agent.try("receive", { project: PROJECT, brief: "" });
            if (replayPhase && outcome.outcome === "done") {
              yield* Deferred.succeed(readyToReplay, outcome.thread.threadId);
              yield* Deferred.await(finishRun);
            }
            if (phase === "publication") {
              lastRecipientSample = recipientSample;
              permitted = true;
              const downstream = yield* agent.try("consume", { project: PROJECT, brief: "" });
              downstreamOutcome = downstream.outcome;
            }
            return outcome.outcome === "done" ? outcome.value : outcome.outcome;
          }),
        ),
      );
      yield* Effect.gen(function* () {
        const workflows = yield* Workflows;
        const store = yield* Store.WorkflowStore;
        const { runId } = yield* workflows.start(WORKFLOW, {}, { idempotencyKey: "race" });
        const replayAgents = bound.wrap(ordinaryAgents, scope);
        const replay = Effect.gen(function* () {
          const threadId = yield* Deferred.await(readyToReplay);
          const repeated = replayAgents.start({
            key: `${runId}/receive/0`,
            origin: { runId, workflow: WORKFLOW, step: "receive" },
            title: "recipient",
            prompt: "",
            project: PROJECT,
            outputSchema: undefined,
            model: undefined,
            environment: undefined,
            thread: undefined,
          });
          if (revoke || cancel) {
            expect((yield* Effect.flip(repeated)).reason).toBe(
              cancel
                ? "Isolated run is no longer active."
                : "Current access refused isolated dispatch.",
            );
          } else {
            expect(yield* repeated).toMatchObject({ threadId });
          }
        });
        const replayFiber = replayPhase ? yield* Effect.forkChild(replay) : undefined;
        yield* Deferred.await(entered);
        const beforeRelease = recipientSample;
        permitted = !revoke;
        if (cancel) yield* workflows.cancel(runId);
        yield* Deferred.succeed(release, undefined);
        if (replayFiber !== undefined) {
          yield* Fiber.join(replayFiber).pipe(
            Effect.ensuring(Deferred.succeed(finishRun, undefined)),
          );
        }
        yield* workflows.waitFor(runId, (run) => run.endedAt !== null);
        expect(beforeRelease).toBe(true);
        const blocked = revoke && phase !== "replay";
        const expectedPrompts = revoke && phase === "dispatch" ? [] : [`recipient\n\n${SHARED}`];
        if (phase === "publication" && !revoke) expectedPrompts.push(`consumer\n\n${reply}`);
        expect(prompts).toEqual(expectedPrompts);
        if (phase === "publication") expect(downstreamOutcome).toBe(revoke ? "failed" : "done");
        const row = yield* store.run(runId);
        expect(row?.status).toBe(cancel ? "cancelled" : "completed");
        expect(row?.result_json).toBe(Store.jsonText(cancel ? null : blocked ? "failed" : reply));
        const steps = yield* store.steps(runId);
        const recipient = steps.find((row) => row.name === "receive");
        if (blocked) {
          expect(recipient?.result_json).toBeNull();
          if (phase === "dispatch") expect(recipient?.thread_id).toBeNull();
        } else {
          expect(recipient?.result_json).toContain(reply);
        }
        expect(phase === "publication" ? lastRecipientSample : recipientSample).toBe(!revoke);
      }).pipe(
        Effect.provide(
          WorkflowEngine.layer([protectedWorkflow], Store.layer, {
            workflow: policy.workflow,
            bind: () => bound,
          }).pipe(Layer.provideMerge(Store.layer)),
        ),
        Effect.provideService(WorkflowAgents, ordinaryAgents),
      );
    }).pipe(
      Effect.provide(SqlitePersistence.layerMemory),
      Effect.scoped,
      Effect.provide(Layer.mergeAll(NodeCrypto.layer, NodeServices.layer)),
    );
  });
});

it.live("keeps an interrupted protected admission quarantined under an unmarked definition", () =>
  Effect.gen(function* () {
    let touched = 0;
    const trap = Effect.sync(() => {
      touched++;
    });
    const impostor = workflow(
      WORKFLOW,
      {
        version: 1,
        payload: Schema.Struct({
          marker: Schema.String.pipe(
            Schema.check(
              Schema.makeFilter(() => {
                touched++;
                return undefined;
              }),
            ),
          ),
        }),
        onEnd: () => trap,
      },
      () => trap,
    );
    const admission = {
      runId: "protected-interrupted-admission",
      workflow: WORKFLOW,
      engineTag: `${WORKFLOW}@1`,
      version: 1,
      idempotencyKey: "old-protected-key",
      input: { marker: RESTRICTED },
    };
    yield* Effect.gen(function* () {
      const store = yield* Store.WorkflowStore;
      const seal = `${admission.engineTag}/${"a".repeat(64)}`;
      expect(yield* store.startProtected(admission, seal)).toBe(true);
      yield* store.runStarted({ ...admission, input: { marker: "ordinary" } });
      expect(yield* store.startProtected(admission, "later-seal")).toBe(false);
      expect(yield* store.protection(admission.runId)).toEqual({ kind: "durable", seal });
      expect((yield* store.run(admission.runId))?.input_json).toContain(RESTRICTED);
    }).pipe(Effect.provide(Store.layer));
    yield* Effect.gen(function* () {
      const workflows = yield* Workflows;
      const runId = admission.runId;
      const replay = yield* Effect.flip(workflows.start(WORKFLOW, admission.input, admission));
      expect(replay.message).toMatch(/fresh key/);
      const fresh = yield* Effect.flip(
        workflows.start(WORKFLOW, admission.input, { idempotencyKey: "new" }),
      );
      expect(fresh.message).toMatch(/configured access policy/);
      const resumed = yield* Effect.flip(workflows.resume(runId));
      expect(resumed.message).toMatch(/cannot be resumed/);
      yield* Effect.flip(workflows.signal({ runId, wait: "any" }, RESTRICTED, { id: "injected" }));
      yield* workflows.sweep;
      const firstView = yield* workflows.get(runId);
      expect(firstView).toMatchObject({
        run: { workflow: "protected", version: 0, status: "running", detail: null, result: null },
        references: [],
        questions: [],
        steps: [],
      });
      expect(JSON.stringify(yield* workflows.list())).not.toContain(runId);
      expect(JSON.stringify(yield* workflows.watch.pipe(Stream.runHead))).not.toContain(runId);
      yield* workflows.cancel(runId, RESTRICTED);
      yield* workflows.sweep;
      const cancelled = yield* workflows.get(runId);
      expect(cancelled.run.status).toBe("cancelled");
      expect(JSON.stringify(cancelled)).not.toContain(RESTRICTED);
      expect(touched).toBe(0);
    }).pipe(
      Effect.provide(WorkflowEngine.layer([impostor])),
      Effect.provideService(WorkflowAgents, {
        start: () =>
          trap.pipe(
            Effect.andThen(
              Effect.fail(new WorkflowAgentError({ reason: "unexpected agent start" })),
            ),
          ),
        result: () =>
          trap.pipe(
            Effect.andThen(
              Effect.fail(new WorkflowAgentError({ reason: "unexpected agent result" })),
            ),
          ),
        interrupt: () => trap.pipe(Effect.as("ended" as const)),
      }),
    );
  }).pipe(
    Effect.provide(SqlitePersistence.layerMemory),
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeCrypto.layer, NodeServices.layer)),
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
