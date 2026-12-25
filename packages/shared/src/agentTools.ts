import type { ThreadToolOverrides } from "@t3tools/contracts/agentTools";
import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import type { ServerSettings } from "@t3tools/contracts/settings";

import { mergeProjectDisabledSkills } from "./projectSettings.ts";

type EffectiveTools = Pick<ServerSettings, "disabledSkills" | "mcpServers">;

export function isSkillDisabled(disabledSkills: ReadonlyArray<string>, name: string): boolean {
  const lowered = name.toLowerCase();
  return disabledSkills.some((entry) => entry.toLowerCase() === lowered);
}

/** Whether T3 itself gives agents a server named `name`, on the environment or in any project. */
export function isT3McpServer(
  settings: Pick<ServerSettings, "mcpServers" | "projectSettingsOverrides">,
  name: string,
): boolean {
  return (
    Object.hasOwn(settings.mcpServers, name) ||
    Object.values(settings.projectSettingsOverrides).some(
      (project) => project?.mcpServers?.[name]?.transport !== undefined,
    )
  );
}

/**
 * Whether T3's agent sessions skip the agent's own server `name`. A server T3 gives agents has its
 * own switch in `mcpServers`, so the list never reaches it.
 */
export function isAgentMcpServerOff(
  settings: Pick<
    ServerSettings,
    "disabledAgentMcpServers" | "mcpServers" | "projectSettingsOverrides"
  >,
  name: string,
): boolean {
  return settings.disabledAgentMcpServers.includes(name) && !isT3McpServer(settings, name);
}

/** Whether a command server starts with every session. A project's own server has its own choice. */
export function mcpServerStartsEagerly(
  settings: Pick<ServerSettings, "eagerMcpServers" | "projectSettingsOverrides">,
  projectId: ProjectId | null | undefined,
  name: string,
): boolean {
  const own =
    projectId == null
      ? undefined
      : settings.projectSettingsOverrides[projectId]?.mcpServers?.[name];
  return (own?.transport && own.eager) ?? settings.eagerMcpServers.includes(name);
}

function switchesEqual(
  left: Readonly<Record<string, boolean>> | undefined,
  right: Readonly<Record<string, boolean>> | undefined,
): boolean {
  const entries = Object.entries(left ?? {});
  const other = right ?? {};
  return (
    entries.length === Object.keys(other).length &&
    entries.every(([name, on]) => Object.hasOwn(other, name) && other[name] === on)
  );
}

/** Equal overrides whatever their key order; absent and empty switches read alike.
 * An absent MCP allowlist is unrestricted; an empty one allows no T3-managed servers. */
function allowlistsEqual(
  left: ReadonlyArray<string> | undefined,
  right: ReadonlyArray<string> | undefined,
): boolean {
  if (left === undefined || right === undefined) return left === right;
  const names = new Set(left);
  const other = new Set(right);
  return names.size === other.size && [...names].every((name) => other.has(name));
}
export function threadToolOverridesEqual(
  left: ThreadToolOverrides | undefined,
  right: ThreadToolOverrides | undefined,
): boolean {
  return (
    switchesEqual(left?.mcpServers, right?.mcpServers) &&
    switchesEqual(left?.skills, right?.skills) &&
    allowlistsEqual(left?.mcpServerAllowlist, right?.mcpServerAllowlist)
  );
}

/**
 * Settings' tools with a thread's overrides applied: the thread wins. A server
 * the settings don't define is skipped; skill names match ignoring case.
 */
export function applyThreadToolOverrides<Tools extends EffectiveTools>(
  effective: Tools,
  overrides: ThreadToolOverrides | undefined,
): Tools {
  const servers = overrides?.mcpServers ?? {};
  const skills = overrides?.skills ?? {};
  const allowlist = overrides?.mcpServerAllowlist;
  if (
    Object.keys(servers).length === 0 &&
    Object.keys(skills).length === 0 &&
    allowlist === undefined &&
    !Object.values(effective.mcpServers).some((server) => server.explicitOnly === true)
  )
    return effective;
  const mcpServers = Object.fromEntries(
    Object.entries(effective.mcpServers).map(([name, server]) => [
      name,
      allowlist !== undefined
        ? {
            ...server,
            enabled: server.enabled && allowlist.includes(name) && servers[name] !== false,
          }
        : server.explicitOnly === true
          ? { ...server, enabled: false }
          : Object.hasOwn(servers, name)
            ? { ...server, enabled: servers[name]! }
            : server,
    ]),
  ) as Tools["mcpServers"];
  const disabledSkills = mergeProjectDisabledSkills(
    effective.disabledSkills,
    Object.fromEntries(Object.entries(skills).map(([name, on]) => [name, !on])),
  );
  return { ...effective, mcpServers, disabledSkills };
}

/** A workflow thread's explicit choice applies only to it; a new worker gets no
 * T3-managed MCP servers until an owner explicitly selects them for that thread.
 * Other thread switches keep their existing inheritance. */
export function childThreadToolOverrides(overrides: ThreadToolOverrides): ThreadToolOverrides;
export function childThreadToolOverrides(overrides: undefined): undefined;
export function childThreadToolOverrides(
  overrides: ThreadToolOverrides | undefined,
): ThreadToolOverrides | undefined {
  return overrides?.mcpServerAllowlist === undefined
    ? overrides
    : { ...overrides, mcpServerAllowlist: [] };
}
