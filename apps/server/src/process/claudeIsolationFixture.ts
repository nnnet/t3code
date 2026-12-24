import { collectUint8StreamText } from "@t3tools/provider-core/server/collectStreamText";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { AgentIsolationError } from "./agentIsolation.ts";

const operatorKeys = [
  "T3_CLAUDE_LOCAL_LAUNCHER",
  "T3_CLAUDE_LOCAL_MODEL",
  "T3_CLAUDE_LOCAL_ENDPOINT",
  "T3_CLAUDE_LOCAL_CONFIG",
] as const;

export const isConfigured = () =>
  operatorKeys.some((key) => HostProcess.Environment.defaultValue()[key] !== undefined);

const block = Schema.Struct({
  type: Schema.String,
  id: Schema.optional(Schema.String),
  name: Schema.optional(Schema.String),
  input: Schema.optional(
    Schema.Struct({
      file_path: Schema.optional(Schema.String),
      command: Schema.optional(Schema.String),
    }),
  ),
  tool_use_id: Schema.optional(Schema.String),
  is_error: Schema.optional(Schema.Boolean),
  content: Schema.optional(
    Schema.Union([Schema.String, Schema.Array(Schema.Struct({ text: Schema.String }))]),
  ),
});
const event = Schema.Struct({
  type: Schema.optional(Schema.String),
  subtype: Schema.optional(Schema.String),
  model: Schema.optional(Schema.String),
  claude_code_version: Schema.optional(Schema.String),
  tools: Schema.optional(Schema.Array(Schema.String)),
  mcp_servers: Schema.optional(
    Schema.Array(Schema.Struct({ name: Schema.String, status: Schema.String })),
  ),
  message: Schema.optional(
    Schema.Struct({
      content: Schema.Array(block),
      model: Schema.optional(Schema.String),
    }),
  ),
  preflight: Schema.optional(Schema.Boolean),
  mounted: Schema.optional(Schema.Array(Schema.String)),
  unmounted: Schema.optional(Schema.Array(Schema.String)),
  is_error: Schema.optional(Schema.Boolean),
  result: Schema.optional(Schema.String),
  error: Schema.optional(Schema.String),
});
const decode = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      error: Schema.optional(Schema.String),
      exit: Schema.optional(Schema.Number),
      events: Schema.optional(Schema.Array(event)),
      diagnostic: Schema.optional(Schema.String),
      statuses: Schema.optional(Schema.Array(Schema.Number)),
      refused: Schema.optional(Schema.Array(Schema.String)),
      briefDelivered: Schema.optional(Schema.Boolean),
      ms: Schema.optional(Schema.Number),
    }),
  ),
);

const fail = (reason: string) => new AgentIsolationError({ reason });
const knowledgeConfig = Schema.Struct({
  role: Schema.String,
  port: Schema.Number,
  token: Schema.String,
});
const encode = Schema.encodeEffect(
  Schema.fromJsonString(
    Schema.Struct({
      root: Schema.String,
      outside: Schema.String,
      scopes: Schema.Array(Schema.String),
      prompt: Schema.String,
      knowledge: Schema.optional(knowledgeConfig),
    }),
  ),
);

export const make = Effect.fn("ClaudeIsolationFixture.make")(function* (
  root: string,
  outside: string,
) {
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const operator = yield* HostProcess.Environment;
  const environment: NodeJS.ProcessEnv = { PATH: operator.PATH };
  for (const key of operatorKeys) {
    const value = operator[key];
    if (!value) return yield* fail(`Missing ${key} in .pcc/claude-test.env.`);
    environment[key] = value;
  }
  const model = operator.T3_CLAUDE_LOCAL_MODEL;
  const helper = yield* path.fromFileUrl(new URL("./claudeIsolationFixture.py", import.meta.url));

  const run = Effect.fn("ClaudeIsolationFixture.run")(
    function* (
      scopes: ReadonlyArray<string>,
      prompt: string,
      knowledge?: typeof knowledgeConfig.Type,
    ) {
      const input = yield* encode({
        root,
        outside,
        scopes,
        prompt,
        ...(knowledge === undefined ? {} : { knowledge }),
      }).pipe(Effect.mapError(() => fail("Invalid fixture request.")));
      const command = ChildProcess.make("/usr/bin/python3", ["-I", "-S", "-B", helper], {
        cwd: root,
        env: environment,
        extendEnv: false,
        stdin: Stream.make(new TextEncoder().encode(input)),
        stderr: "ignore",
        forceKillAfter: "1 second",
      });
      const child = yield* spawner.spawn(command);
      const [exit, stdout] = yield* Effect.all(
        [child.exitCode, collectUint8StreamText({ stream: child.stdout, maxBytes: 512 * 1024 })],
        { concurrency: "unbounded" },
      );
      if (exit !== 0 || stdout.truncated || stdout.invalidUtf8) {
        return yield* fail(`Invalid fixture process output (exit ${exit}).`);
      }
      const receipt = yield* decode(stdout.text).pipe(
        Effect.mapError(() => fail("Invalid CLI event receipt.")),
      );
      const preflight = receipt.events?.find((item) => item.preflight);
      const init = receipt.events?.find(
        (item) => item.type === "system" && item.subtype === "init",
      );
      const result = receipt.events?.findLast((item) => item.type === "result");
      const reportedModels = [
        ...new Set(
          receipt.events
            ?.filter((item) => item.type === "assistant")
            .map((item) => item.message?.model),
        ),
      ];
      const statuses = receipt.statuses ?? [];
      const refused = receipt.refused ?? [];
      const brokerProbes = "method,path,model,inference fields,tool,initial brief";
      const toolNames = knowledge === undefined ? ["Read"] : ["mcp__fixture__lookup"];
      const mcp = init?.mcp_servers;
      const toolServerReady =
        knowledge === undefined
          ? mcp?.length === 0
          : mcp?.length === 1 && mcp[0]?.name === "fixture" && mcp[0].status === "connected";
      if (
        receipt.exit !== 0 ||
        preflight?.mounted?.join(",") !== scopes.toSorted().join(",") ||
        !receipt.briefDelivered ||
        statuses.length === 0 ||
        statuses.some((status) => status !== 200) ||
        refused.join(",") !==
          (knowledge === undefined ? brokerProbes : `${brokerProbes},knowledge envelope`) ||
        init === undefined ||
        init.model !== model ||
        reportedModels.length !== 1 ||
        reportedModels[0] !== model ||
        !toolServerReady ||
        !init.tools ||
        !toolNames.every((name) => init.tools?.includes(name)) ||
        init.tools.some((name) => !toolNames.includes(name) && name !== "EndConversation") ||
        result?.subtype !== "success" ||
        result.is_error !== false ||
        !result.result ||
        receipt.ms === undefined
      ) {
        const problem = receipt.error ?? receipt.events?.find((item) => item.error)?.error;
        return yield* fail(
          `Isolated Claude did not complete (exit ${receipt.exit}, outcome ${result?.subtype}, ` +
            `router ${statuses.join(",")}, ` +
            `broker refused ${refused.join(",")}). ${problem ?? receipt.diagnostic?.trim() ?? ""}`,
        );
      }
      const requests = new Map<
        string,
        { readonly tool: "Read" | "Knowledge"; readonly target: string }
      >();
      const reads = [];
      const commands = [];
      for (const item of receipt.events ?? []) {
        for (const part of item.message?.content ?? []) {
          if (item.type === "assistant" && part.type === "tool_use") {
            if (part.id && part.name === "Read" && part.input?.file_path) {
              requests.set(part.id, { tool: "Read", target: part.input.file_path });
            } else if (knowledge && part.id && part.name === "mcp__fixture__lookup") {
              requests.set(part.id, { tool: "Knowledge", target: part.name });
            } else {
              return yield* fail("Claude requested a tool outside the permitted fixture surface.");
            }
          }
          if (item.type === "user" && part.type === "tool_result" && part.tool_use_id) {
            const request = requests.get(part.tool_use_id);
            if (request === undefined || part.content === undefined) {
              return yield* fail("A CLI tool result had no matching fixture request.");
            }
            const content =
              typeof part.content === "string"
                ? part.content
                : part.content.map((block) => block.text).join("\n");
            if (request.tool === "Read") {
              reads.push({ file: request.target, denied: part.is_error === true, content });
            } else {
              commands.push({ command: request.target, denied: part.is_error === true, content });
            }
          }
        }
      }
      return {
        model: init.model,
        responseModel: reportedModels[0],
        version: init.claude_code_version,
        statuses,
        refused,
        ms: receipt.ms,
        reads,
        commands,
        mounted: preflight.mounted ?? [],
        unmounted: preflight.unmounted ?? [],
        reply: result.result,
      };
    },
    (effect) => effect.pipe(Effect.scoped, Effect.timeout("42 seconds")),
  );
  return { run, scopes: new Set(["a", "b", "shared"]) as ReadonlySet<string> };
});
