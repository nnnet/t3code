import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { collectUint8StreamText } from "@t3tools/provider-core/server/collectStreamText";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

const decode = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      matrix: Schema.Array(
        Schema.Struct({
          case: Schema.Number,
          candidate: Schema.String,
          outcome: Schema.String,
          failure: Schema.String,
          evidence: Schema.Array(Schema.Json),
        }),
      ),
    }),
  ),
);

it.live("full-acceptance uses actual OpenViking, Claude and restarted native T3 workers", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const host = yield* HostProcess.Environment;
    const evidence = yield* path.fromFileUrl(
      new URL("../../../../.pcc/runtime/full-acceptance/", import.meta.url),
    );
    yield* fs.makeDirectory(evidence, { recursive: true });
    const root = yield* fs.makeTempDirectory({ directory: evidence, prefix: "acceptance-" });
    const script = yield* path.fromFileUrl(
      new URL("./WorkflowFullAcceptanceFixture.py", import.meta.url),
    );
    const env = Object.fromEntries(
      Object.entries(host).filter(
        ([key]) => key === "PATH" || key.startsWith("T3_OV_") || key.startsWith("T3_CLAUDE_LOCAL_"),
      ),
    );
    const process = yield* spawner.spawn(
      ChildProcess.make("/usr/bin/python3", ["-B", script, root], {
        env,
        extendEnv: false,
        cwd: root,
        stdin: "ignore",
        forceKillAfter: "2 seconds",
      }),
    );
    const [exit, output] = yield* Effect.all(
      [process.exitCode, collectUint8StreamText({ stream: process.all, maxBytes: 64 * 1024 })],
      { concurrency: "unbounded" },
    );
    yield* fs.writeFileString(path.join(evidence, "latest-run"), root);
    yield* fs.writeFileString(path.join(root, "fixture.log"), output.text);
    expect(exit, `Acceptance fixture failed; see ${root}/fixture.log\n${output.text}`).toBe(0);
    const report = yield* decode(yield* fs.readFileString(path.join(root, "matrix.json")));
    expect(report.matrix.map((row) => row.case)).toEqual([1, 2, 3, 4, 5, 6, 7]);
    for (const row of report.matrix) {
      expect(row.candidate).toBe("c37c208b955988e50a0728f29b03705641cfd3fc");
      expect(row.outcome, `Control ${row.case}: ${row.failure}`).toBe("pass");
      expect(row.evidence.length).toBeGreaterThan(0);
    }
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
