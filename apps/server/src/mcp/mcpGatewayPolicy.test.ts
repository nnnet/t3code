import { assert, it } from "@effect/vitest";
import { McpServerName } from "@t3tools/contracts/agentTools";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";

import { gatewayCandidate, gatewayStillAllows } from "./mcpGatewayPolicy.ts";

const settingsWith = (url: string, authorization: string) => ({
  ...DEFAULT_SERVER_SETTINGS,
  mcpServers: {
    [McpServerName.make("notes")]: {
      enabled: true,
      transport: {
        type: "http" as const,
        url,
        headers: [{ name: "Authorization", value: authorization, sensitive: true }],
      },
    },
  },
});

const routed = {
  name: McpServerName.make("notes"),
  transport: {
    type: "http" as const,
    url: "https://notes.example/mcp",
    headers: [{ name: "Authorization", value: "Bearer abc123", sensitive: true }],
  },
};

it("allows a route whose config is the configured one with its references expanded", () => {
  const thread = { projectId: null };
  // Sessions route the expanded config; settings keep the references.
  assert.isTrue(
    gatewayStillAllows(settingsWith("${NOTES_URL}", "Bearer ${TOKEN}"), thread, routed),
  );
  assert.isTrue(
    gatewayStillAllows(settingsWith("https://notes.example/mcp", "Bearer abc123"), thread, routed),
  );
  // A changed literal ends the route, as before.
  assert.isFalse(
    gatewayStillAllows(settingsWith("https://notes.example/mcp", "Bearer other"), thread, routed),
  );
  assert.isFalse(
    gatewayStillAllows(settingsWith("${NOTES_URL}", "Token ${TOKEN}"), thread, routed),
  );
});

it("withholds both existing and newly requested routes outside a workflow thread's allowlist", () => {
  const settings = settingsWith("https://notes.example/mcp", "Bearer abc123");
  const thread = { projectId: null, toolOverrides: { mcpServerAllowlist: ["other"] } };
  assert.isFalse(gatewayStillAllows(settings, thread, routed));
  assert.isUndefined(gatewayCandidate(settings, thread, "notes"));
  const allowed = { projectId: null, toolOverrides: { mcpServerAllowlist: ["notes"] } };
  assert.isTrue(gatewayStillAllows(settings, allowed, routed));
  assert.deepStrictEqual(gatewayCandidate(settings, allowed, "notes"), routed);
  assert.isFalse(
    gatewayStillAllows(
      settingsWith("https://notes.example/mcp", "Bearer changed"),
      allowed,
      routed,
    ),
  );
});

it("does not route explicit-only servers from ordinary threads, even if a thread switch enables them", () => {
  const ordinary = settingsWith("https://notes.example/mcp", "Bearer abc123");
  const config = Object.values(ordinary.mcpServers)[0]!;
  const settings = { ...ordinary, mcpServers: { notes: { ...config, explicitOnly: true } } };
  const thread = { projectId: null };
  assert.isFalse(gatewayStillAllows(settings, thread, routed));
  assert.isUndefined(
    gatewayCandidate(
      settings,
      { ...thread, toolOverrides: { mcpServers: { notes: true } } },
      "notes",
    ),
  );
  assert.isTrue(
    gatewayStillAllows(
      settings,
      { ...thread, toolOverrides: { mcpServerAllowlist: ["notes"] } },
      routed,
    ),
  );
});
