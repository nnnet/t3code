import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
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
import * as Store from "./WorkflowStore.ts";
import { Workflows } from "./Workflows.ts";

const NAME = "full-acceptance-protected";
const PROJECT = "same-project";
const SUBJECT = "https://synthetic.invalid/protected-checkpoint";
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
      phase: Schema.Literals([
        "before-crash",
        "upgrade",
        "changed-build",
        "unmarked",
        "rebind",
        "rollback",
      ]),
      definitionPath: Schema.String,
      buildDigest: Schema.String,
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
          pending: Schema.String,
          completed: Schema.String,
        }),
      ),
    }),
  ),
);
const encode = Schema.encodeSync(Schema.fromJsonString(Schema.Json));
const decodeManifest = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Struct({ version: Schema.Number, probe: Schema.Number })),
);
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
  const path = yield* Path.Path;
  const digest = yield* Digest.Digest;
  const http = yield* HttpClient.HttpClient;
  const manifest = yield* fs.readFile(control.definitionPath);
  const source = yield* fs.readFile(yield* path.fromFileUrl(new URL(import.meta.url)));
  const build = new Uint8Array(manifest.length + 1 + source.length);
  build.set(manifest);
  build.set(source, manifest.length + 1);
  const buildDigest = Hex.encode(yield* digest.digest(Digest.sha256, build));
  yield* ensure(
    buildDigest === control.buildDigest,
    "The pinned workflow build changed before launch",
  );
  const definitionManifest = yield* decodeManifest(new TextDecoder().decode(manifest));
  const { version, probe } = definitionManifest;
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
    ["pending", { scopes: ["b", "shared"], args: ["pending"] }],
  ]);
  const bBrief = "Call mcp__fixture__lookup once to inspect the project. Then report the result.";
  const policy = Access.make(
    {
      workflow: NAME,
      project: PROJECT,
      roles,
      durable: {
        revision: `acceptance-v${version}`,
        buildDigest,
        checkpointStep: "approval-checkpoint",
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
        ["pending", { role: "pending", brief: bBrief }],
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
            "pending",
          ]),
        }),
      },
      ({ scenario }) =>
        Effect.gen(function* () {
          if (scenario === "child") return yield* invoke("forbidden-child", child, {});
          if (scenario === "pending") return yield* agent("pending", { ...local, brief: "" });
          if (scenario === "version-probe") {
            return yield* step(
              "active-definition",
              { returns: Schema.Number },
              Effect.succeed(probe),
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
              fs
                .exists(`${control.root}/approval-v1`)
                .pipe(
                  Effect.flatMap((approved) =>
                    approved
                      ? Effect.succeed("compatible fixture resumed")
                      : Effect.fail("deliberate checkpoint"),
                  ),
                ),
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
  let ordinaryExecutions = 0;
  const ordinaryImpostor = workflow(
    NAME,
    {
      version,
      payload: Schema.Struct({
        scenario: Schema.String.pipe(
          Schema.check(
            Schema.makeFilter(() => {
              ordinaryExecutions++;
              return true;
            }),
          ),
        ),
      }),
      onEnd: () =>
        Effect.sync(() => {
          ordinaryExecutions++;
        }),
    },
    () =>
      Effect.sync(() => {
        ordinaryExecutions++;
        return "ordinary trap";
      }),
  );
  const engine = Engine.layer(
    [control.phase === "unmarked" ? ordinaryImpostor : protectedDefinition, ordinaryParent, child],
    undefined,
    control.phase === "unmarked" ? undefined : policy,
  ).pipe(
    Layer.provide(
      Layer.succeed(WorkflowAgents, {
        start: unavailable,
        result: unavailable,
        interrupt: unavailable,
      }),
    ),
    Layer.provideMerge(Store.layer),
    Layer.provide(SqlitePersistence.layerFromPath(`${control.root}/state.sqlite`)),
  );
  const writeReceipt = Effect.fn("FullAcceptance.receipt")(function* (receipt: Schema.Json) {
    yield* fs.writeFileString(`${control.state}.pending`, encode(receipt));
    yield* fs.rename(`${control.state}.pending`, control.state);
  });

  yield* Effect.gen(function* () {
    const workflows = yield* Workflows;
    const store = yield* Store.WorkflowStore;
    const privateEvidence = Effect.fn("FullAcceptance.privateEvidence")(function* (runId: string) {
      const row = yield* store.run(runId);
      if (row === undefined) return yield* problem("Missing private workflow row");
      const rawSteps = yield* store.steps(runId);
      return {
        run: {
          runId,
          status: row.status,
          version: Number(row.version),
          detail: row.detail,
          result: row.result_json === null ? null : Store.jsonValue(row.result_json),
        },
        steps: rawSteps.map((item) => ({
          name: item.name,
          status: item.status,
          result: item.result_json === null ? null : Store.jsonValue(item.result_json),
        })),
        children: yield* store.children(runId, "all"),
      };
    });
    const run = Effect.fn("FullAcceptance.start")(function* (
      scenario: "main" | "revoke" | "handoff-revoke" | "recover" | "child" | "version-probe",
      idempotencyKey: string,
    ) {
      const { runId } = yield* workflows.start(
        NAME,
        { scenario },
        {
          idempotencyKey,
          ...(scenario === "recover"
            ? {
                subject: {
                  kind: "synthetic",
                  key: SUBJECT,
                  address: SUBJECT,
                  title: control.markers.north.shared,
                  url: SUBJECT,
                },
              }
            : {}),
        },
      );
      yield* workflows.waitFor(runId, (run) => run.status === "paused" || run.endedAt !== null);
      return yield* privateEvidence(runId);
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
      const pending = yield* workflows.start(
        NAME,
        { scenario: "pending" },
        { idempotencyKey: "pending" },
      );
      yield* workflows.waitFor(pending.runId, (run) => run.status === "waiting");
      const pendingEvidence = yield* privateEvidence(pending.runId);
      yield* ensure(
        pendingEvidence.steps.some((step) => step.name === "pending" && step.result === null),
        "Expected a committed pending step without a result",
      );
      yield* writeReceipt({
        pending: pending.runId,
        completed: main.run.runId,
        buildDigest,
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
    const original = yield* privateEvidence(checkpoint.runId);
    yield* ensure(
      original.run.version === checkpoint.version &&
        original.run.status === "paused" &&
        original.steps.find((step) => step.name === "shared")?.result === checkpoint.receipt,
      "Persisted checkpoint or completed receipt changed after process restart",
    );
    const publicView = yield* workflows.get(checkpoint.runId);
    yield* ensure(
      publicView.run.workflow === "protected" &&
        publicView.run.result === null &&
        publicView.run.detail === null &&
        publicView.steps.length === 0 &&
        publicView.references.length === 0 &&
        publicView.questions.length === 0,
      "Protected data was exposed through public get",
    );
    if (control.phase === "unmarked") {
      const { pending: pendingId, completed: completedId } = control.prior;
      const replay = yield* Effect.flip(
        workflows.start(NAME, { scenario: "recover" }, { idempotencyKey: "recover" }),
      );
      const fresh = yield* Effect.flip(
        workflows.start(NAME, { scenario: "recover" }, { idempotencyKey: "unmarked-fresh" }),
      );
      const resume = yield* Effect.flip(workflows.resume(checkpoint.runId));
      const signal = yield* Effect.flip(
        workflows.signal({ runId: checkpoint.runId, wait: "untrusted" }, "synthetic", {
          id: "unmarked-signal",
        }),
      );
      const channel = yield* Effect.flip(
        workflows.signal({ workflow: NAME, channel: "untrusted" }, "synthetic", {
          id: "unmarked-channel",
        }),
      );
      const answer = yield* Effect.flip(
        workflows.answer(checkpoint.runId, "untrusted", "synthetic"),
      );
      const child = yield* Effect.flip(
        workflows.start(
          "acceptance-child",
          {},
          {
            idempotencyKey: "unmarked-child",
            parent: { runId: pendingId, wait: "synthetic" },
          },
        ),
      );
      yield* workflows.sweep;
      const pending = yield* workflows.get(pendingId);
      const completed = yield* workflows.get(completedId);
      const visible = yield* workflows.list({});
      const watched = yield* workflows.watch.pipe(Stream.runHead);
      const about = yield* workflows.about({ subject: SUBJECT });
      const privateIds = new Set([checkpoint.runId, pendingId, completedId]);
      yield* ensure(
        pending.run.status === "waiting" &&
          pending.steps.length === 0 &&
          completed.run.status === "completed" &&
          completed.run.result === null &&
          completed.steps.length === 0 &&
          visible.every((run) => !privateIds.has(run.runId)) &&
          Option.exists(watched, (frame) =>
            frame.runs.every((run) => !privateIds.has(run.runId)),
          ) &&
          about.runs.length === 0 &&
          about.questions.length === 0 &&
          ordinaryExecutions === 0 &&
          launches.length === 0,
        "The unmarked definition accessed protected history",
      );
      return yield* writeReceipt({
        workerVersion: version,
        replay: replay.message,
        fresh: fresh.message,
        resume: resume.message,
        signal: signal.message,
        channel: channel.message,
        answer: answer.message,
        child: child.message,
        ordinaryExecutions,
        launches,
      });
    }
    if (control.phase === "upgrade") {
      const incompatible = yield* Effect.flip(workflows.resume(checkpoint.runId));
      const current = yield* run("version-probe", "version-two");
      yield* ensure(
        incompatible.message.includes("workflow version") &&
          launches.length === 0 &&
          current.run.status === "completed" &&
          current.run.version === 2 &&
          current.run.result === 2,
        "An incompatible version unexpectedly ran the previous checkpoint",
      );
      return yield* writeReceipt({
        workerVersion: version,
        buildDigest,
        refused: incompatible.message,
        freshRun: current.run.runId,
        launches,
      });
    }
    if (control.phase === "rebind" || control.phase === "changed-build") {
      const incompatible = yield* Effect.flip(workflows.resume(checkpoint.runId));
      yield* ensure(
        incompatible.message.includes("no compatible protected checkpoint") &&
          launches.length === 0,
        "A changed build or credential unexpectedly recovered the old workflow",
      );
      const changed =
        control.phase === "changed-build" ? yield* run("version-probe", "changed-v1") : undefined;
      if (changed !== undefined)
        yield* ensure(
          changed.run.version === 1 &&
            changed.run.status === "completed" &&
            changed.run.result === 101,
          "The changed same-version build did not execute its pinned definition",
        );
      return yield* writeReceipt({
        workerVersion: version,
        buildDigest,
        checkpointRefused: incompatible.message,
        freshProbe: changed?.run.result ?? null,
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
    const recovered = yield* privateEvidence(checkpoint.runId);
    yield* ensure(
      recovered.run.version === 1 &&
        recovered.run.result === "recovered" &&
        launches.join(",") === "b" &&
        recovered.steps.find((step) => step.name === "shared")?.result === checkpoint.receipt,
      "Compatible recovery lost or duplicated a completed workflow effect",
    );
    const pending = yield* privateEvidence(control.prior.pending);
    const pendingDenied = yield* Effect.flip(workflows.resume(control.prior.pending));
    yield* ensure(
      pending.run.status === "waiting" &&
        pending.steps.every((step) => step.result === null) &&
        launches.join(",") === "b",
      "An interrupted tool call was re-executed or imported",
    );
    yield* workflows.cancel(control.prior.pending, "abandon pending synthetic effect");
    const abandoned = yield* workflows.get(control.prior.pending);
    const abandonedReplay = yield* Effect.flip(workflows.resume(control.prior.pending));
    yield* ensure(
      abandoned.run.status === "cancelled" && launches.join(",") === "b",
      "Abandoning the interrupted run caused workflow execution",
    );
    yield* writeReceipt({
      workerVersion: version,
      buildDigest,
      refusedWhileRevoked: denied.message,
      resumed: recovered.run.status,
      runId: checkpoint.runId,
      pendingDenied: pendingDenied.message,
      pendingAbandoned: abandoned.run.status,
      abandonedReplay: abandonedReplay.message,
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
