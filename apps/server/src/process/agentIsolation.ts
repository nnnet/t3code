import { collectUint8StreamText } from "@t3tools/provider-core/server/collectStreamText";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import type * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

export class AgentIsolationError extends Schema.TaggedError<AgentIsolationError>()(
  "AgentIsolationError",
  { reason: Schema.String },
) {
  override get message() {
    return this.reason;
  }
}

export interface IsolationFixture {
  readonly root: string;
  readonly scopes: ReadonlyMap<string, string>;
  readonly executable: string;
  readonly libraries: ReadonlyArray<string>;
}

const fail = (reason: string) => new AgentIsolationError({ reason });
const MAX_REPLY_BYTES = 16 * 1024;
const BWRAP = "/usr/bin/bwrap";

/** Prepares read-only mounts from an operator-owned, stable synthetic fixture tree. */
export const make = Effect.fn("AgentIsolation.make")(function* (fixture: IsolationFixture) {
  if ((yield* HostProcess.Platform) !== "linux") {
    return yield* fail("The isolation fixture requires Linux.");
  }
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fixtureRoot = yield* fs.realPath(fixture.root);
  if (fixtureRoot === "/" || !path.isAbsolute(fixture.root)) {
    return yield* fail("The fixture needs a dedicated absolute root.");
  }

  const visit = Effect.fnUntraced(function* (
    entry: string,
    device: bigint,
  ): Effect.fn.Return<void, AgentIsolationError | PlatformError.PlatformError> {
    const info = yield* fs.lstat(entry);
    if (info.dev !== device) return yield* fail("A fixture scope crosses a filesystem boundary.");
    if (info.type === "Directory") {
      for (const name of yield* fs.readDirectory(entry)) {
        yield* visit(path.join(entry, name), device);
      }
    } else if (
      info.type !== "SymbolicLink" &&
      !(info.type === "File" && Option.getOrUndefined(info.nlink) === 1n)
    ) {
      return yield* fail("A fixture scope contains a special file or a hard link.");
    }
  });

  const roots = new Map<string, string>();
  const used = new Set<string>();
  const device = (yield* fs.stat(fixtureRoot)).dev;
  for (const [scope, directory] of fixture.scopes) {
    const source = path.join(fixtureRoot, directory);
    if (
      !/^[a-z0-9][a-z0-9_-]*$/.test(scope) ||
      directory !== path.basename(directory) ||
      path.dirname(source) !== fixtureRoot ||
      used.has(source) ||
      (yield* fs.lstat(source)).type !== "Directory"
    ) {
      return yield* fail("Fixture scopes need distinct direct child directories.");
    }
    yield* visit(source, device);
    roots.set(scope, source);
    used.add(source);
  }

  const executable = yield* fs.realPath(fixture.executable);
  if ((yield* fs.stat(executable)).type !== "File") {
    return yield* fail("The fixture executable must be a regular file.");
  }
  const libraryMounts: string[] = [];
  for (const library of fixture.libraries) {
    if (
      path.normalize(library) !== library ||
      !/^\/(?:lib(?:32|64)?|usr\/lib(?:32|64)?)\/[^/]/.test(library) ||
      (yield* fs.stat(library)).type !== "File"
    ) {
      return yield* fail("Runtime mounts must be individual system library files.");
    }
    libraryMounts.push("--ro-bind", yield* fs.realPath(library), library);
  }

  const run = Effect.fn("AgentIsolation.run")(
    function* (scopes: ReadonlyArray<string>, args: ReadonlyArray<string>, prompt: string) {
      const scopeMounts: string[] = [];
      for (const scope of scopes) {
        const source = roots.get(scope);
        if (source === undefined) return yield* fail("Unknown fixture scope.");
        scopeMounts.push("--ro-bind", source, `/scopes/${scope}`);
      }
      const command = ChildProcess.make(
        BWRAP,
        [
          "--unshare-user",
          "--disable-userns",
          "--assert-userns-disabled",
          "--unshare-ipc",
          "--unshare-pid",
          "--unshare-net",
          "--unshare-uts",
          "--hostname",
          "t3-isolated",
          "--new-session",
          "--die-with-parent",
          "--cap-drop",
          "ALL",
          "--clearenv",
          "--setenv",
          "HOME",
          "/tmp",
          "--setenv",
          "TMPDIR",
          "/tmp",
          "--dir",
          "/scopes",
          "--size",
          "16777216",
          "--tmpfs",
          "/tmp",
          "--ro-bind",
          executable,
          "/runtime/agent",
          ...libraryMounts,
          ...scopeMounts,
          "--remount-ro",
          "/",
          "--chdir",
          "/scopes",
          "--",
          "/runtime/agent",
          ...args,
        ],
        {
          cwd: "/",
          env: {},
          extendEnv: false,
          stdin: Stream.make(new TextEncoder().encode(prompt)),
          forceKillAfter: "1 second",
        },
      );
      const child = yield* spawner.spawn(command);
      const [exit, output, error] = yield* Effect.all(
        [
          child.exitCode,
          collectUint8StreamText({ stream: child.stdout, maxBytes: MAX_REPLY_BYTES }),
          collectUint8StreamText({ stream: child.stderr, maxBytes: 2048 }),
        ],
        { concurrency: "unbounded" },
      );
      if (exit !== 0)
        return yield* fail(`Isolated process exited with status ${exit}. ${error.text.trim()}`);
      if (output.truncated || output.invalidUtf8)
        return yield* fail("Invalid isolated process output.");
      return output.text;
    },
    (effect) => effect.pipe(Effect.scoped, Effect.timeout("5 seconds")),
  );

  return { scopes: new Set(roots.keys()) as ReadonlySet<string>, run };
});

export type AgentIsolation = Effect.Success<ReturnType<typeof make>>;
