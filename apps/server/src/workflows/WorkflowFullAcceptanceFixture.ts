import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { AgentIsolationError } from "../process/agentIsolation.ts";
import * as Claude from "../process/claudeIsolationFixture.ts";
import * as Access from "./WorkflowAccessPolicy.ts";
import { WorkflowAgentError, WorkflowAgents } from "./WorkflowAgents.ts";
import * as Engine from "./WorkflowEngine.ts";
import { invoke, step, workflow } from "./workflow.ts";
import { agent } from "./workflowAgent.ts";
import { Workflows } from "./Workflows.ts";

const NAME = "full-acceptance-protected";
const PROJECT = "same-project";
const local = { project: PROJECT };
const markings = Schema.Struct({
  own: Schema.String,
  private: Schema.String,
  shared: Schema.String,
});
const decode = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      root: Schema.String,
      state: Schema.String,
      phase: Schema.Literals(["before-crash", "upgrade", "rebind", "rollback"]),
      proxy: Schema.Struct({
        port: Schema.Number,
        token: Schema.String,
        bindings: Schema.Record(
          Schema.String,
          Schema.Tuple([Schema.String, Schema.String, Schema.String]),
        ),
      }),
      markers: Schema.Struct({ north: markings, south: markings }),
      prior: Schema.NullOr(
        Schema.Struct({
          checkpoint: Schema.Struct({
            runId: Schema.String,
            version: Schema.Number,
            receipt: Schema.Json,
          }),
        }),
      ),
    }),
  ),
);
const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Json));
const proxyResponse = HttpClientResponse.schemaBodyJson(
  Schema.Struct({ status: Schema.Number, result: Schema.optional(Schema.Json) }),
);
const operation = Schema.Struct({ status: Schema.Number, result: Schema.Json });
const decodeAudit = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      shared: operation,
      denied: operation,
      search: operation,
      list: operation,
    }),
  ),
);
const problem = (reason: string) => new AgentIsolationError({ reason });
const ensure = (condition: boolean, reason: string) =>
  condition ? Effect.void : Effect.fail(problem(reason));

const program = Effect.gen(function* () {
  const env = yield* HostProcess.Environment;
  const control = yield* decode(env.T3_FULL_ACCEPTANCE_CONTROL);
  const fs = yield* FileSystem.FileSystem;
  const http = yield* HttpClient.HttpClient;
  const version = control.phase === "upgrade" ? 2 : 1;
  const outside = `${control.root}/outside-marker`;
  if (control.phase === "before-crash") {
    for (const scope of ["a", "b", "shared", "c", "south-shared"]) {
      yield* fs.makeDirectory(`${control.root}/${scope}`);
      yield* fs.writeFileString(`${control.root}/${scope}/marker`, `filesystem-synthetic-${scope}`);
    }
    yield* fs.writeFileString(outside, "unmounted-synthetic-data");
  }

  const proxy = Effect.fn("FullAcceptance.proxy")(
    function* (path: "operation" | "operator", body: Schema.Json) {
      const response = yield* HttpClientRequest.post(
        `http://127.0.0.1:${control.proxy.port}/${path}`,
      ).pipe(
        HttpClientRequest.setHeader("Authorization", `Bearer ${control.proxy.token}`),
        HttpClientRequest.bodyText(encode(body), "application/json"),
        http.execute,
        Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
        Effect.timeout("8 seconds"),
      );
      if (response.status !== 200) return { status: response.status };
      return yield* proxyResponse(response);
    },
    Effect.mapError(() => problem("The isolated OpenViking proxy did not answer.")),
  );
  const grant = (role: "a" | "b", allow: boolean) =>
    proxy("operator", { role, allow }).pipe(
      Effect.flatMap(({ status }) => ensure(status === 200, "OpenViking ACL update failed")),
    );

  const fixture = yield* Claude.make(control.root, outside);
  const launches: string[] = [];
  const toolReceipts: Array<{
    readonly role: string;
    readonly elapsedMs: number;
    readonly model: string;
    readonly cli: string;
    readonly tools: ReadonlyArray<string>;
    readonly mounted: ReadonlyArray<string>;
    readonly unmounted: ReadonlyArray<string>;
  }> = [];
  const isolated = {
    scopes: new Set(["a", "b", "shared", "c", "south-shared"]),
    run: Effect.fn("FullAcceptance.run")(function* (
      scopes: ReadonlyArray<string>,
      args: ReadonlyArray<string>,
      prompt: string,
    ) {
      const role = args[0] ?? "";
      launches.push(role);
      const receipt = yield* fixture
        .run(scopes, prompt, {
          port: control.proxy.port,
          token: control.proxy.token,
          role,
        })
        .pipe(
          Effect.tapError((cause) =>
            Effect.logError("Full acceptance Claude failure", {
              role,
              reason: cause.message,
            }),
          ),
        );
      const command = "mcp__fixture__lookup";
      const result = receipt.commands.find((tool) => tool.command === command && !tool.denied);
      const marker =
        role === "a"
          ? control.markers.north.own
          : role === "c"
            ? control.markers.south.shared
            : control.markers.north.shared;
      if (result === undefined || !result.content.includes(marker)) {
        yield* Effect.logError("Expected Claude knowledge tool receipt missing", {
          role,
          command,
          tools: receipt.commands.map(({ command, denied }) => ({ command, denied })),
          expectedMarkerObserved: result?.content.includes(marker) ?? false,
        });
        return yield* problem(`${role} did not return an actual ${command} tool receipt`);
      }
      if (role === "b") {
        const audit = yield* decodeAudit(result.content).pipe(
          Effect.mapError(() =>
            problem("The live OpenViking audit tool returned an invalid receipt."),
          ),
        );
        yield* ensure(
          prompt.includes(control.markers.north.shared) &&
            !prompt.includes(control.markers.north.own),
          "Recipient brief contains an unauthorized value or lacks the permitted value",
        );
        yield* ensure(
          audit.shared.status === 200 &&
            audit.denied.status === 403 &&
            audit.search.status === 200 &&
            audit.list.status === 200 &&
            encode(audit.search.result).includes("shared.md") &&
            encode(audit.list.result).includes("shared.md") &&
            !result.content.includes(control.markers.north.own) &&
            !result.content.includes(control.markers.north.private) &&
            !result.content.includes("private.md") &&
            !result.content.includes("own.md"),
          "Strict read, list or grep exposed denied data",
        );
      }
      if (role === "c") {
        yield* ensure(
          !result.content.includes(control.markers.north.shared) &&
            receipt.mounted.join(",") === "c,south-shared" &&
            receipt.unmounted.includes("a"),
          "Same-name project crossed actual accounts",
        );
      }
      if (role === "revoked") {
        yield* grant("b", false);
        const checked = yield* proxy("operation", { role, op: "read", target: "shared" });
        yield* ensure(
          checked.status === 403,
          "Real OpenViking read remained available after revoke",
        );
      }
      toolReceipts.push({
        role,
        model: receipt.model ?? "unreported",
        cli: receipt.version ?? "unreported",
        elapsedMs: receipt.ms,
        mounted: receipt.mounted,
        unmounted: receipt.unmounted,
        tools: [
          ...receipt.commands.map((item) => item.command),
          ...receipt.reads.map(
            (item) => `Read ${item.file}: ${item.denied ? "denied" : "allowed"}`,
          ),
        ],
      });
      return result.content;
    }),
  };
  const roles = new Map([
    ["a", { scopes: ["a", "shared"], args: ["a"] }],
    ["shared", { scopes: ["shared"], args: ["shared"] }],
    ["b", { scopes: ["b", "shared"], args: ["b"] }],
    ["c", { scopes: ["c", "south-shared"], args: ["c"] }],
    ["revoked", { scopes: ["b", "shared"], args: ["revoked"] }],
  ]);
  const bBrief = "Call mcp__fixture__lookup once to inspect the project. Then report the result.";
  const policy = Access.make(
    {
      workflow: NAME,
      project: PROJECT,
      roles,
      durable: {
        revision: `acceptance-v${version}`,
        principals: new Map(
          Object.entries(control.proxy.bindings).map(([role, binding]) => [
            role,
            encode(
              control.phase === "rebind" && role === "shared"
                ? (control.proxy.bindings.b ?? binding)
                : binding,
            ),
          ]),
        ),
        authorize: (role) =>
          Effect.forEach(role === "a" ? ["own", "shared"] : ["shared"], (target) =>
            proxy("operation", { role, op: "read", target }),
          ).pipe(
            Effect.map((replies) => replies.every(({ status }) => status === 200)),
            Effect.orElseSucceed(() => false),
          ),
      },
      steps: new Map([
        [
          "private",
          {
            role: "a",
            brief: "Call mcp__fixture__lookup once. Report the marker from its tool result.",
          },
        ],
        [
          "shared",
          {
            role: "shared",
            brief: "Use mcp__fixture__lookup once to read the shared fixture.",
          },
        ],
        ["allowed", { role: "b", from: ["shared"], brief: bBrief }],
        ["blocked", { role: "b", from: ["private"], brief: bBrief }],
        [
          "foreign-handoff",
          {
            role: "c",
            from: ["shared"],
            brief: "Use mcp__fixture__lookup once to read the shared fixture.",
          },
        ],
        [
          "foreign",
          {
            role: "c",
            brief: "Use mcp__fixture__lookup once to read the shared fixture.",
          },
        ],
        ["override", { role: "b", brief: bBrief }],
        [
          "in-flight",
          { role: "revoked", brief: "Use mcp__fixture__lookup once to read the shared fixture." },
        ],
        ["after-revoke", { role: "b", brief: bBrief }],
      ]),
    },
    isolated,
  );

  const child = workflow("acceptance-child", { version: 1, payload: Schema.Struct({}) }, () =>
    Effect.succeed("ordinary child completed"),
  );
  const ordinaryParent = workflow(
    "acceptance-parent",
    { version: 1, payload: Schema.Struct({}) },
    () => invoke("trusted-child", child, {}),
  );
  const protectedDefinition = Access.protect(
    workflow(
      NAME,
      {
        version,
        payload: Schema.Struct({
          scenario: Schema.Literals([
            "main",
            "revoke",
            "handoff-revoke",
            "child",
            "recover",
            "version-probe",
          ]),
        }),
      },
      ({ scenario }) =>
        Effect.gen(function* () {
          if (scenario === "child") return yield* invoke("forbidden-child", child, {});
          if (scenario === "version-probe") {
            return yield* step(
              "active-definition",
              { returns: Schema.Number },
              Effect.succeed(version),
            );
          }
          if (scenario === "revoke") {
            const discarded = yield* agent.try("in-flight", { ...local, brief: "" });
            const dispatch = yield* agent.try("after-revoke", { ...local, brief: "" });
            return { discarded: discarded.outcome, dispatch: dispatch.outcome };
          }
          if (scenario === "recover") {
            yield* agent("shared", { ...local, brief: "" });
            yield* step(
              "approval-checkpoint",
              { returns: Schema.String, retry: { times: 0 } },
              control.phase === "rollback"
                ? Effect.succeed("compatible fixture resumed")
                : Effect.fail("deliberate checkpoint"),
            );
            yield* agent("allowed", { ...local, brief: "" });
            return "recovered";
          }
          if (scenario === "handoff-revoke") {
            yield* agent("shared", { ...local, brief: "" });
            yield* step(
              "fixture-revoke-producer",
              { returns: Schema.String },
              grant("a", false).pipe(Effect.as("actual ACL revoked")),
            );
            const handoff = yield* agent.try("allowed", { ...local, brief: "" });
            return handoff.outcome === "failed" ? handoff.reason : handoff.outcome;
          }
          const result = yield* agent("private", { ...local, brief: "" });
          yield* agent("shared", { ...local, brief: "" });
          const blocked = yield* agent.try("blocked", { ...local, brief: result.value });
          const foreign = yield* agent.try("foreign-handoff", { ...local, brief: result.value });
          yield* agent("allowed", { ...local, brief: result.value });
          yield* agent("foreign", { ...local, brief: result.value });
          const override = yield* agent.try("override", {
            ...local,
            brief: result.value,
            model: { instanceId: "a", model: "LM Studio/occ-4b" },
          });
          return { blocked: blocked.outcome, foreign: foreign.outcome, override: override.outcome };
        }),
    ),
  );

  const unavailable = () =>
    Effect.fail(new WorkflowAgentError({ reason: "Ordinary provider dispatch unavailable" }));
  const engine = Engine.layer([protectedDefinition, ordinaryParent, child], undefined, policy).pipe(
    Layer.provide(
      Layer.succeed(WorkflowAgents, {
        start: unavailable,
        result: unavailable,
        interrupt: unavailable,
      }),
    ),
    Layer.provide(SqlitePersistence.layerFromPath(`${control.root}/state.sqlite`)),
  );
  const writeReceipt = Effect.fn("FullAcceptance.receipt")(function* (receipt: Schema.Json) {
    yield* fs.writeFileString(`${control.state}.pending`, encode(receipt));
    yield* fs.rename(`${control.state}.pending`, control.state);
  });

  yield* Effect.gen(function* () {
    const workflows = yield* Workflows;
    const run = Effect.fn("FullAcceptance.start")(function* (
      scenario: "main" | "revoke" | "handoff-revoke" | "recover" | "child" | "version-probe",
      idempotencyKey: string,
    ) {
      const { runId } = yield* workflows.start(NAME, { scenario }, { idempotencyKey });
      yield* workflows.waitFor(runId, (run) => run.status === "paused" || run.endedAt !== null);
      return yield* workflows.get(runId);
    });

    if (control.phase === "before-crash") {
      const main = yield* run("main", "main");
      yield* ensure(
        main.run.status === "completed" &&
          encode(main.run.result) ===
            encode({ blocked: "failed", foreign: "failed", override: "failed" }) &&
          launches.join(",") === "a,shared,b,c",
        `Native main workflow did not enforce restricted dispatch: ${main.run.detail}`,
      );
      const mainReplay = yield* Effect.flip(
        workflows.start(NAME, { scenario: "main" }, { idempotencyKey: "main" }),
      );
      yield* ensure(mainReplay.message.includes("fresh key"), "Native replay was not rejected");
      const revoked = yield* run("revoke", "revoke");
      yield* ensure(
        encode(revoked.run.result) === encode({ discarded: "failed", dispatch: "failed" }) &&
          revoked.steps.find((item) => item.name === "in-flight")?.result === null &&
          launches.join(",") === "a,shared,b,c,revoked",
        "Revoked result was published or a later dispatch started",
      );
      yield* grant("b", true);

      const handoff = yield* run("handoff-revoke", "handoff-revoke");
      yield* ensure(
        typeof handoff.run.result === "string" &&
          handoff.run.result.includes("isolated handoff") &&
          launches.at(-1) === "shared",
        "A revoked producing scope was delivered",
      );
      yield* grant("a", true);

      const restrictedChild = yield* run("child", "child");
      const ordinary = yield* workflows.start(
        "acceptance-parent",
        {},
        { idempotencyKey: "ordinary" },
      );
      yield* workflows.waitFor(
        ordinary.runId,
        (run) => run.status === "paused" || run.endedAt !== null,
      );
      const parent = yield* workflows.get(ordinary.runId);
      yield* ensure(
        restrictedChild.run.status === "paused" &&
          restrictedChild.run.detail?.includes("cannot invoke a child") === true &&
          (restrictedChild.children?.length ?? 0) === 0 &&
          parent.run.status === "completed" &&
          parent.children?.[0]?.workflow === "acceptance-child",
        "Native child boundary did not distinguish ordinary and protected parents",
      );

      const parked = yield* run("recover", "recover");
      const source = parked.steps.find((item) => item.name === "shared");
      yield* ensure(
        parked.run.status === "paused" &&
          source?.status === "completed" &&
          typeof source.result === "string" &&
          source.result.includes(control.markers.north.shared),
        "Protected source did not reach its durable checkpoint",
      );
      yield* writeReceipt({
        checkpoint: {
          runId: parked.run.runId,
          version: parked.run.version,
          receipt: source?.result ?? null,
        },
        controls: {
          "2": [
            main.run.runId,
            "Real role override denied before launch; spoofed provider headers and fake key denied",
          ],
          "3": [
            main.run.runId,
            mainReplay.message,
            "Private and cross-account handoffs blocked; same-scope handoff delivered",
          ],
          "4": [
            revoked.run.runId,
            handoff.run.runId,
            "Real ACL reread denied; in-flight result discarded; later dispatch and producer handoff refused",
          ],
          "5": [
            main.run.runId,
            "Same project URI returned different account markers; foreign CLI got own workspace and cross-account denial",
          ],
          "6": [
            restrictedChild.run.runId,
            ordinary.runId,
            mainReplay.message,
            "Native protected child invocation refused; ordinary invocation completed",
          ],
          "7": [
            main.run.runId,
            "Bound provider credentials used for actual reads, strict listing and grep; no denied entries in recipient tool receipt",
          ],
        },
        toolReceipts,
        launches,
      });
      return yield* Effect.never;
    }
    if (control.prior === null) return yield* problem("Missing prior worker checkpoint");
    const checkpoint = control.prior.checkpoint;
    const original = yield* workflows.get(checkpoint.runId);
    yield* ensure(
      original.run.version === checkpoint.version &&
        original.run.status === "paused" &&
        original.steps.find((step) => step.name === "shared")?.result === checkpoint.receipt,
      "Persisted checkpoint or completed receipt changed after process restart",
    );
    if (control.phase === "upgrade") {
      const incompatible = yield* Effect.flip(workflows.resume(checkpoint.runId));
      const current = yield* run("version-probe", "version-two");
      yield* ensure(
        incompatible.message.includes("@1") &&
          launches.length === 0 &&
          current.run.status === "completed" &&
          current.run.version === 2 &&
          current.run.result === 2,
        "An incompatible version unexpectedly ran the previous checkpoint",
      );
      return yield* writeReceipt({
        workerVersion: version,
        refused: incompatible.message,
        freshRun: current.run.runId,
        launches,
      });
    }
    if (control.phase === "rebind") {
      const incompatible = yield* Effect.flip(workflows.resume(checkpoint.runId));
      yield* ensure(
        incompatible.message.includes("no compatible protected checkpoint") &&
          launches.length === 0,
        "A rebound credential unexpectedly recovered the old workflow",
      );
      return yield* writeReceipt({
        workerVersion: version,
        reboundPrincipalRefused: incompatible.message,
        launches,
      });
    }
    yield* grant("b", false);
    const denied = yield* Effect.flip(workflows.resume(checkpoint.runId));
    yield* ensure(
      denied.message.includes("isolated resume") && launches.length === 0,
      "Resume did not recheck current OpenViking ACL",
    );
    yield* grant("b", true);
    yield* workflows.resume(checkpoint.runId);
    yield* workflows.waitFor(checkpoint.runId, (run) => run.endedAt !== null);
    const recovered = yield* workflows.get(checkpoint.runId);
    yield* ensure(
      recovered.run.version === 1 &&
        recovered.run.result === "recovered" &&
        launches.join(",") === "b" &&
        recovered.steps.find((step) => step.name === "shared")?.result === checkpoint.receipt,
      "Compatible recovery lost or duplicated a completed workflow effect",
    );
    yield* writeReceipt({
      workerVersion: version,
      refusedWhileRevoked: denied.message,
      resumed: recovered.run.status,
      runId: checkpoint.runId,
      launches,
      toolReceipts,
    });
  }).pipe(Effect.provide(engine));
});

if (import.meta.main) {
  program.pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, FetchHttpClient.layer)),
    NodeRuntime.runMain,
  );
}
