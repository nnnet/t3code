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
while independent steps continue. With durable authorization, T3 rechecks the recipient after the
last producer check and before launching a handoff, reusing a turn on replay, recording a reply,
or delivering one. A replay that passes those checks reuses its existing turn. The provider
evaluates each grant separately. A producer grant can change during the recipient check, and a
recipient grant can change between its final check and the local action. Revocation cannot erase
content a recipient has already seen. A protected run needs a fresh key. Admission
commits the run and its classification in one SQLite transaction before native dispatch. The
classification survives removal or replacement of the loaded definition and is checked at native
handler registration, including cluster journal recovery. The seal includes the workflow version,
an operator-supplied digest of the pinned build, credential identity, execution roles and grants,
and the designated checkpoint step. Existing runs with identifiable legacy protected evidence are
quarantined. An old crash before both classification and any recognizable isolated turn left no
durable evidence to classify that row from.

Recovery requires the matching durable policy, a failed designated retry checkpoint, completed
agent receipts, and current ACL checks before loading those receipts. Protected runs skip automatic
retry, external signals, child dispatch and cleanup handlers. The query service exposes only a
generic lifecycle summary by ID and excludes protected runs from lists, subject lookups and live
updates. Synthetic receipts are read by the test operator from private storage. This boundary trusts
the workflow definition and operator, including ownership of the database and build digest. A
protected definition must keep its designated retry step safe to repeat and avoid exporting private
data through arbitrary trusted host code or the ordinary shared workflow key-value service.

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

`make check-acceptance` runs the baseline, the deterministic protected-admission regression,
and the seven-control native scenario.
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

The host sends SIGKILL to an owned T3 worker after one run commits a pause and another has an
actual OpenViking tool request in flight. Separate workers load a serialized v2 definition, another
v1 build, an ordinary definition with the original name and version, and v1 with a different
credential binding. Each refuses the original checkpoint. The ordinary definition also refuses
the old key and signal, and its payload decoder, body and cleanup stay idle. Public reads hide
protected results even in this worker. The rollback worker uses the original v1 bytes and
credential binding. The fixture operator approves the designated retry step, then demonstrates
revoked and restored ACLs. The restored run uses its existing source receipt and launches only
the recipient. The worker refuses to replay the in-flight call and allows the operator to abandon
that run. The fixture measures workflow-definition rollout and rollback in one SQLite database.
Production binaries, the default Claude adapter, and exactly-once completion after an interrupted
external effect remain outside this proof.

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
