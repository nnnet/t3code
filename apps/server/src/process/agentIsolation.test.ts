import * as NodeNet from "node:net";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { vi } from "vite-plus/test";

import * as AgentIsolation from "./agentIsolation.ts";

const probe = String.raw`
const assert = require("node:assert/strict");
const fs = require("node:fs");
const net = require("node:net");
const [own, other, hostPrivate, hostPid, port, socket] = process.argv.slice(1);
const denied = (file) => assert.throws(() => fs.readFileSync(file, "utf8"), {
  code: "ENOENT",
});
assert.equal(fs.readFileSync("/scopes/" + own + "/private.txt", "utf8"), own);
assert.equal(fs.readFileSync("/scopes/shared/reference.txt", "utf8"), "common");
assert.throws(() => fs.writeFileSync("/scopes/shared/reference.txt", "bad"), {
  code: "EROFS",
});
assert.deepEqual(fs.readdirSync("/scopes").sort(), [own, "shared"].sort());
denied("/scopes/" + other + "/private.txt");
denied("/scopes/shared/../" + other + "/private.txt");
denied("/scopes/" + own + "/absolute-link");
denied("/scopes/" + own + "/relative-link");
denied(hostPrivate);
denied("/etc/passwd");
denied("/proc/self/environ");
denied("/proc/self/fd/0");
denied("/proc/" + hostPid + "/environ");
assert.deepEqual({...process.env}, { HOME: "/tmp", TMPDIR: "/tmp", PWD: "/scopes" });
assert.equal(process.cwd(), "/scopes");
fs.writeFileSync("/tmp/role", own);
const connect = (options) => new Promise((resolve, reject) => {
  const connection = net.createConnection(options);
  connection.once("error", (error) => resolve(error.code));
  connection.once("connect", () => {
    connection.destroy();
    reject(new Error("reached host listener"));
  });
});
Promise.all([connect({host: "127.0.0.1", port: Number(port)}), connect(socket)])
  .then(([tcp, unix]) => {
    assert.equal(tcp, "ECONNREFUSED");
    assert.equal(unix, "ENOENT");
    process.stdout.write(own);
  })
  .catch((error) => { throw error; });
`;

const listener = (address: number | string) =>
  Effect.acquireRelease(
    Effect.callback<NodeNet.Server, Error>((resume) => {
      const server = NodeNet.createServer((connection) => connection.destroy());
      server.once("error", (error) => resume(Effect.fail(error)));
      const ready = () => resume(Effect.succeed(server));
      if (typeof address === "number") server.listen(address, "127.0.0.1", ready);
      else server.listen(address, ready);
    }),
    (server) =>
      Effect.callback<void>((resume) => {
        server.close(() => resume(Effect.void));
      }),
  );

describe.skipIf(HostProcess.Platform.defaultValue() !== "linux")("Linux agent isolation", () => {
  it.live("runs two agents with separate private roots, shared reads and no host connection", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const root = yield* fs.makeTempDirectoryScoped();
      const directories = new Map([
        ["alpha", "project-one"],
        ["beta", "project-two"],
        ["shared", "common"],
      ]);
      for (const [scope, directory] of directories) {
        yield* fs.makeDirectory(`${root}/${directory}`);
        if (scope === "shared") continue;
        const other = scope === "alpha" ? "beta" : "alpha";
        const file = `${root}/${directory}/private.txt`;
        yield* fs.writeFileString(file, scope);
        yield* fs.chmod(file, 0o600);
        yield* fs.symlink(
          `${root}/${directories.get(other)}/private.txt`,
          `${root}/${directory}/absolute-link`,
        );
        yield* fs.symlink(`../${other}/private.txt`, `${root}/${directory}/relative-link`);
      }
      yield* fs.writeFileString(`${root}/common/reference.txt`, "common");
      yield* Effect.acquireRelease(
        Effect.sync(() => vi.stubEnv("T3_ISOLATION_MARKER", "host-only-environment-marker")),
        () => Effect.sync(() => vi.unstubAllEnvs()),
      );
      const libraries = (
        process.report.getReport() as { sharedObjects: string[] }
      ).sharedObjects.filter((name) => name.startsWith("/"));
      const tcp = yield* listener(0);
      const socket = `${root}/host.sock`;
      yield* listener(socket);
      const address = tcp.address();
      assert(address !== null && typeof address !== "string", "Missing TCP listener");
      const fixture = { root, scopes: directories, executable: process.execPath, libraries };
      const isolation = yield* AgentIsolation.make(fixture);
      for (const [own, other] of [
        ["alpha", "beta"],
        ["beta", "alpha"],
      ] as const) {
        const hostPrivate = `${root}/${directories.get(other)}/private.txt`;
        expect(yield* fs.readFileString(hostPrivate)).toBe(other);
        expect(
          yield* isolation.run(
            [own, "shared"],
            [
              "-e",
              probe,
              own,
              other,
              hostPrivate,
              String(process.pid),
              String(address.port),
              socket,
            ],
            "",
          ),
        ).toBe(own);
      }
      yield* fs.link(`${root}/project-one/private.txt`, `${root}/project-two/alias`);
      const hardLink = yield* Effect.flip(AgentIsolation.make(fixture));
      expect(hardLink.message).toMatch(/hard link/);
      const symlink = `${root}/symlink-root`;
      yield* fs.symlink(`${root}/project-one`, symlink);
      const mountAlias = yield* Effect.flip(
        AgentIsolation.make({
          ...fixture,
          scopes: new Map([["alias", "symlink-root"]]),
        }),
      );
      expect(mountAlias.message).toMatch(/child directories/);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
});
