# Linux agent access isolation pilot

The pilot runs synthetic, one-shot agents through the native `Workflows.start` service and its
real workflow journal. A trusted server-side harness marks one workflow definition with
`WorkflowAccessPolicy.protect` and supplies the matching policy to `WorkflowEngine.layer`.
`make check` exercises that configuration with the project-local Node and pnpm. Normal workflow
registration still uses the existing thread backend. A marked workflow requires its policy at
engine construction.

## Execution and handoff

The policy fixes the project, execution roles, scope mounts, executable arguments, initial briefs
and incoming handoff edges. A role is chosen from the trusted run and step binding. The ordinary
`brief`, thread title and agent output cannot set identity or add prompt text. A protected step
accepts a fresh local text turn for the exact configured project. It refuses thread continuation,
linked environments, model and runtime overrides, and structured-output correction turns.

The engine checks handoffs before launching the recipient. Each recipient must have every scope
granted to the producer, even when two producers return identical text. The policy has no
per-artifact provenance. It appends a producer's actual reply only after checking the configured
edge, the producer's whole scope set and the current run's authorized result. This rule also
preserves scope across chains of handoffs. A denied branch can use the existing `agent.try` outcome
while independent steps continue. An exact native activity replay within the live engine receives
its existing turn and cannot launch another process. A protected run needs a fresh key. Recovery
requires an explicit durable policy, the original workflow version and principal binding, a
checkpoint of completed agent receipts, and current authorization before resume. The engine
refuses recovery of unfinished agent effects and automatic redispatch of protected runs.

[The fixture launcher](../../apps/server/src/process/agentIsolation.ts) uses Bubblewrap with
mandatory user, mount, PID, IPC, network and UTS isolation. It runs with dropped capabilities, an
empty inherited environment, pipe input and output, no procfs, and private temporary storage.
Only named fixture roots and individually selected runtime files are bound read-only. The launcher
rejects symlinked scope roots, duplicate roots, hard links and special files. Symlinks within a
scope resolve in the sandbox's mount namespace. The operator owns the stable fixture tree and
runtime binaries and keeps foreign mounts and concurrent host writers out of the tree.
See the [Bubblewrap manual](https://github.com/containers/bubblewrap/blob/v0.11.1/bwrap.xml).

## Provider integration boundary

The existing `AgentScope` launcher supervises processes and accounts for resources. Cwd,
thread ID and cgroup membership give no per-role filesystem boundary under a shared host UID.
Provider `runtimeMode` controls the provider's turn permissions and approvals.
`workflowRun` identifies where a thread came from. Existing `brief` and output schema
declarations carry text and validate data shape.

The synthetic launcher does not use native provider threads, credentials, extension hooks,
MCP tools or an OpenViking connection. Codex currently shares an app-server and its home across
threads. Provider integration would require a dedicated process per security context, a separate
writable provider state directory, and explicit read-only runtime, workspace and tool bindings.
Online inference needs brokered egress to the configured endpoint and a role-scoped credential.
Local or remote MCP tools need a scoped session and transport that prevent reads across roles.
For Codex, the app-server, `CODEX_HOME` and MCP configuration must be split by security context
before enabling ordinary turns. Other providers need their own launch and token paths verified.

The pilot's results still enter the trusted T3 workflow journal and run previews. The pilot has no
per-role controls for human viewers of that store. Workflow code is trusted, including its
control flow and any publication outside protected agent dispatch. The pilot adds no UI or public
configuration and provides no production readiness evidence.

## Real Claude Code fixture

`make check-claude` runs the deterministic suite first, then starts the marked workflow with the
real CLI selected in the operator's `.pcc/claude-test.env`. The test injects a one-shot launcher
into the same `WorkflowAccessPolicy` used by the synthetic pilot. The launcher script runs
unchanged with fixture-generated settings, a new writable home, the selected model, session
persistence disabled, and only the Read tool for named synthetic files. The operator's settings
file stays on the host. See the [Claude Code CLI reference](https://code.claude.com/docs/en/cli-reference).

Claude Code resolves paths through `/proc/self/fd`. Its fixture therefore mounts read-only procfs
for the private PID namespace and masks selected host-wide proc entries. The deterministic probe
checks the mounted scope roots, fresh home and environment, hidden synthetic host file, and
absence of direct access to the host router. The existing synthetic `AgentIsolation` launcher
still runs without procfs.

The sandbox has its own network namespace. A private loopback port reaches one mounted Unix
socket. The host broker accepts only the configured model and Messages POSTs to the configured
loopback router, strips inbound credentials and metadata, and supplies only the router auth
from the trusted settings. The test probes rejected methods, paths, models, MCP options and tools
before invoking Claude. The sandbox receives a placeholder token and no router credential.

The proof uses the CLI's paired Read requests and tool-result events, including its actual error
events, and separately checks the native workflow's launch decisions. Model prose can misstate
its own tool results. The scenario fails when a required tool receipt is missing. It records
sanitized timings and evidence under `.pcc/runtime/claude-isolation/`. A replacement engine
refuses an old key and refuses to resume a parked protected run even after its role binding changes.
The fixture does not establish recovery or isolation for the normal Claude provider adapter.

## Full acceptance fixture

`make check-acceptance` runs the 91 baseline tests and then the seven-control native scenario.
The pinned OpenViking Python tree runs in a separate sandbox with its own local storage, Unix
socket, synthetic accounts and account-scoped strict metadata configuration. Its native
extensions come from the supplied venv. The fixture supplies deterministic vectors for seed
index rows and exercises the actual strict filesystem grep, listing, ACL and read APIs. Model
inference uses real Claude Code and the configured local model.

The test gives Claude one fixture MCP lookup on a private broker. The broker binds role, account,
user, permitted operation and credential on the host. A tool envelope cannot set them. The
scenario uses actual tool receipts for handoffs and rechecks the affected producer and recipient
before dispatch, delivery and resume. Native protected child invocation fails closed, while an
ordinary child completes through the real invocation mechanism.

An owned T3 worker is killed after a completed agent receipt and a persisted pause. The next
worker runs workflow definition v2 while keeping the v1 run parked. A v1 worker with a rebound
credential refuses the old checkpoint. Restoring v1 and its original binding still requires a
live authorization check before the run can complete without repeating the finished agent.
These are fixture workflow-version changes over one SQLite database. Production binary upgrades,
the normal Claude adapter and recovery of an interrupted model call are outside the proof.

The case directory under `.pcc/runtime/full-acceptance/` keeps `matrix.json`, `matrix.csv`,
per-process receipts, control outcomes, timings and logs. `latest-run` identifies the newest
case directory. Any missing or failed control makes the acceptance target fail.

## OpenViking ACL evidence

The existing synthetic ORCH provider matrix, run `20261223T234138.738159Z` at pinned
OpenViking revision `887bc79b0deeab3191d61a247f128643d3fd4711`, reported same-account
ACL denials with HTTP 403, no indexed result and a visible listing entry. Its cross-account
checks used separate authenticated principals, including a same-URI case. The separate
revocation run `20261223T223939.855659Z` recorded HTTP 403 after group removal, 401 with the
revoked key and 200 with its replacement. The API-key plugin resolves identity from the
registered key and ignores asserted account and user headers. The key manager loads the
registered account, user, role and groups, and the filesystem resolves access with those grants.
See the pinned [API-key plugin](https://github.com/volcengine/OpenViking/blob/887bc79b0deeab3191d61a247f128643d3fd4711/openviking/server/auth/plugins/api_key.py#L77-L112),
[key manager](https://github.com/volcengine/OpenViking/blob/887bc79b0deeab3191d61a247f128643d3fd4711/openviking/server/api_keys/key_mgr.py#L162-L182)
and [ACL code](https://github.com/volcengine/OpenViking/blob/887bc79b0deeab3191d61a247f128643d3fd4711/openviking/storage/viking_fs/_access.py#L349-L398).

The listing path computes the per-entry permission and then deliberately emits a denied stub for
ACL resource paths. That stub carries the name, kind and URI. The provider-side fix is to omit
denied entries before sorting, pagination, counts and metadata formatting, while retaining only
the authorized traversal containers required to reach accessible descendants. Apply the same
visibility rule to equivalent recursive and tree listings and test ordinary principals in the
same account and another account. The T3 pilot leaves OpenViking behavior unchanged.
See the pinned [listing code](https://github.com/volcengine/OpenViking/blob/887bc79b0deeab3191d61a247f128643d3fd4711/openviking/storage/viking_fs/_ops.py#L2989-L3109).
