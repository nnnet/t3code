import * as Schema from "effect/Schema";
import { McpServerAllowlist, type McpServerConfig } from "@t3tools/contracts/agentTools";
import { AuthProvidersManageScope, AuthSettingsWriteScope } from "@t3tools/contracts/auth";
import { ProjectId } from "@t3tools/contracts/baseSchemas";
import {
  DEFAULT_SERVER_SETTINGS,
  requiredScopesForServerSettingsPatch,
  ServerSettings,
} from "@t3tools/contracts/settings";
import { describe, expect, it } from "vite-plus/test";

import {
  applyThreadToolOverrides,
  childThreadToolOverrides,
  threadToolOverridesEqual,
} from "./agentTools.ts";
import { resolveProjectSettings } from "./projectSettings.ts";
import { applyServerSettingsPatch } from "./serverSettings.ts";

const isMcpServerAllowlist = Schema.is(McpServerAllowlist);

const projectId = ProjectId.make("project-a");

const linear: McpServerConfig = {
  enabled: true,
  transport: { type: "http", url: "https://mcp.linear.app/mcp", headers: [] },
};
const supabase: McpServerConfig = {
  enabled: true,
  transport: {
    type: "stdio",
    command: "npx",
    args: ["-y", "@supabase/mcp-server-supabase"],
    env: [{ name: "SUPABASE_ACCESS_TOKEN", value: "env-token", sensitive: true }],
  },
};

describe("project tools overrides", () => {
  it("merges servers per name so environment servers still reach the project", () => {
    const projectSupabase: McpServerConfig = {
      enabled: true,
      transport: { ...supabase.transport, args: ["--project-ref", "project-db"] } as never,
    };
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      mcpServers: { linear, supabase, sentry: linear },
      projectSettingsOverrides: {
        [projectId]: {
          mcpServers: {
            // Replaces the environment's server of the same name.
            supabase: projectSupabase,
            // Switches an inherited server off without restating it.
            sentry: { enabled: false },
            // A switch for a server the environment no longer has is ignored,
            // including names an object inherits.
            removed: { enabled: true },
            constructor: { enabled: true },
            playwright: {
              enabled: true,
              transport: { type: "stdio", command: "npx", args: ["@playwright/mcp"], env: [] },
            },
          },
        },
      },
    } satisfies ServerSettings;

    const resolved = resolveProjectSettings(settings, projectId);

    expect(resolved.sources.mcpServers).toBe("project");
    expect(resolved.settings.mcpServers).toEqual({
      linear,
      supabase: projectSupabase,
      sentry: { ...linear, enabled: false },
      playwright: {
        enabled: true,
        transport: { type: "stdio", command: "npx", args: ["@playwright/mcp"], env: [] },
      },
    });
  });

  it("turns skills off and back on per project over the environment list", () => {
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      disabledSkills: ["grill-me", "prepare-pr"],
      projectSettingsOverrides: {
        [projectId]: { disabledSkills: { "prepare-pr": false, "expo-deployment": true } },
      },
    } satisfies ServerSettings;

    expect(resolveProjectSettings(settings, projectId).settings.disabledSkills).toEqual([
      "expo-deployment",
      "grill-me",
    ]);
    expect(resolveProjectSettings(settings, null).settings.disabledSkills).toEqual([
      "grill-me",
      "prepare-pr",
    ]);
  });
});

describe("thread tool overrides", () => {
  const effective = {
    disabledSkills: ["Playwright"],
    mcpServers: { linear: { ...linear, enabled: false }, supabase },
  };

  it("lets a thread switch servers and skills either way, skipping servers settings lack", () => {
    expect(
      applyThreadToolOverrides(effective, {
        mcpServers: { linear: true, supabase: false, missing: true },
        skills: { playwright: true, "grill-me": false },
      }),
    ).toEqual({
      disabledSkills: ["grill-me"],
      mcpServers: { linear, supabase: { ...supabase, enabled: false } },
    });
  });
  it("uses a closed allowlist, without enabling disabled or newly configured servers", () => {
    const scoped = { mcpServerAllowlist: ["supabase", "linear"], mcpServers: { linear: true } };
    expect(
      applyThreadToolOverrides(
        { ...effective, mcpServers: { ...effective.mcpServers, fresh: supabase } },
        scoped,
      ).mcpServers,
    ).toEqual({
      linear: { ...linear, enabled: false },
      supabase,
      fresh: { ...supabase, enabled: false },
    });
    expect(applyThreadToolOverrides(effective, { mcpServerAllowlist: [] }).mcpServers).toEqual({
      linear: effective.mcpServers.linear,
      supabase: { ...supabase, enabled: false },
    });
    expect(threadToolOverridesEqual(undefined, { mcpServerAllowlist: [] })).toBe(false);
    expect(
      threadToolOverridesEqual(scoped, { ...scoped, mcpServerAllowlist: ["linear", "supabase"] }),
    ).toBe(true);
    expect(childThreadToolOverrides(scoped)).toEqual({ ...scoped, mcpServerAllowlist: [] });
    expect(isMcpServerAllowlist(["supabase", "supabase"])).toBe(false);
    expect(isMcpServerAllowlist(["https://example.com/token"])).toBe(false);
    expect(isMcpServerAllowlist(["t3-code"])).toBe(false);
  });
  it("only exposes explicit-only servers when a thread selects them, never through an ordinary switch", () => {
    const roles = {
      disabledSkills: [],
      mcpServers: {
        "notes-a": { ...linear, explicitOnly: true },
        "notes-b": { ...supabase, explicitOnly: true },
        normal: linear,
        disabled: { ...linear, enabled: false, explicitOnly: true },
      },
    };
    const enabled = (tools: typeof roles) =>
      Object.entries(tools.mcpServers)
        .filter(([, server]) => server.enabled)
        .map(([name]) => name);
    expect(enabled(applyThreadToolOverrides(roles, undefined))).toEqual(["normal"]);
    expect(
      enabled(applyThreadToolOverrides(roles, { mcpServers: { "notes-a": true, disabled: true } })),
    ).toEqual(["normal"]);
    expect(
      enabled(applyThreadToolOverrides(roles, { mcpServerAllowlist: ["notes-b", "disabled"] })),
    ).toEqual(["notes-b"]);
    expect(enabled(applyThreadToolOverrides(roles, { mcpServerAllowlist: [] }))).toEqual([]);
  });
  it("keeps explicit-only policy on a project-defined server and through an inherited switch", () => {
    const settings = {
      ...DEFAULT_SERVER_SETTINGS,
      mcpServers: { "notes-a": { ...linear, explicitOnly: true } },
      projectSettingsOverrides: {
        [projectId]: {
          mcpServers: {
            "notes-a": { enabled: true, explicitOnly: false },
            "notes-b": { ...supabase, explicitOnly: true },
          },
        },
      },
    };
    const effective = resolveProjectSettings(settings, projectId).settings;
    expect(effective.mcpServers["notes-a"]?.explicitOnly).toBe(true);
    expect(effective.mcpServers["notes-b"]?.explicitOnly).toBe(true);
    expect(
      Object.values(applyThreadToolOverrides(effective, undefined).mcpServers).every(
        (server) => !server.enabled,
      ),
    ).toBe(true);
  });
});

describe("mcpServers patches", () => {
  it("replaces one server at a time and removes it with null", () => {
    const current = { ...DEFAULT_SERVER_SETTINGS, mcpServers: { linear, supabase } };
    const switched: McpServerConfig = {
      enabled: true,
      transport: { type: "http", url: "https://example.com/mcp", headers: [] },
    };

    const next = applyServerSettingsPatch(current, {
      mcpServers: { supabase: switched, linear: null },
    });

    // A stdio server edited into an http one keeps no stdio fields.
    expect(next.mcpServers).toEqual({ supabase: switched });
  });

  it("keeps explicit-only settings when an older editor omits the field", () => {
    const current = {
      ...DEFAULT_SERVER_SETTINGS,
      mcpServers: { notes: { ...linear, explicitOnly: true } },
    };
    expect(
      applyServerSettingsPatch(current, { mcpServers: { notes: linear } }).mcpServers.notes
        ?.explicitOnly,
    ).toBe(true);
    expect(
      applyServerSettingsPatch(current, {
        mcpServers: { notes: { ...linear, explicitOnly: false } },
      }).mcpServers.notes?.explicitOnly,
    ).toBe(false);
  });

  it("needs provider management to define a server, not to switch one for a project", () => {
    expect(requiredScopesForServerSettingsPatch({ mcpServers: { linear } })).toEqual([
      AuthProvidersManageScope,
    ]);
    expect(
      requiredScopesForServerSettingsPatch({
        projectSettingsOverrides: { [projectId]: { mcpServers: { linear } } },
      }),
    ).toEqual([AuthSettingsWriteScope, AuthProvidersManageScope]);
    expect(
      requiredScopesForServerSettingsPatch({
        projectSettingsOverrides: { [projectId]: { mcpServers: { linear: { enabled: false } } } },
      }),
    ).toEqual([AuthSettingsWriteScope]);
    expect(requiredScopesForServerSettingsPatch({ disabledSkills: ["grill-me"] })).toEqual([
      AuthSettingsWriteScope,
    ]);
  });
});
