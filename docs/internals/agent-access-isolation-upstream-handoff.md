# Handoff: potential upstream improvements from the isolation research

2026-12-24. Research baseline: [upstream e9a4ca6e8](https://github.com/pingdotgg/t3code/commit/e9a4ca6e829de5b0e38f3851ed28dc782e9cfbaa); accepted experiment: [88f04173](https://github.com/nnnet/t3code/commit/88f04173deeb41560f5ee1c4c4a5e066407c1966). These are candidates, not submitted fixes. Keep the research branch for the integration experiment; do not merge it wholesale. The distinct provider restart-loss correction is already submitted in [PR #64395](https://github.com/pingdotgg/t3code/pull/64395); do not duplicate it.

## 1. Small, independent performance PR — avoid reading full workflow records for lifecycle decisions

**Observed:** upstream [WorkflowEngine.ts](https://github.com/pingdotgg/t3code/blob/e9a4ca6e829de5b0e38f3851ed28dc782e9cfbaa/apps/server/src/workflows/WorkflowEngine.ts#L235-L239) wake reads only status; [handover](https://github.com/pingdotgg/t3code/blob/e9a4ca6e829de5b0e38f3851ed28dc782e9cfbaa/apps/server/src/workflows/WorkflowEngine.ts#L311-L321) and [sweep](https://github.com/pingdotgg/t3code/blob/e9a4ca6e829de5b0e38f3851ed28dc782e9cfbaa/apps/server/src/workflows/WorkflowEngine.ts#L1059-L1063) need only existence/ended_at. [WorkflowStore.run](https://github.com/pingdotgg/t3code/blob/e9a4ca6e829de5b0e38f3851ed28dc782e9cfbaa/apps/server/src/workflows/WorkflowStore.ts#L1776-L1781) SELECT * materializes large input_json/result_json unnecessarily. The experiment has a [narrow lifecycle projection](https://github.com/nnnet/t3code/blob/88f04173deeb41560f5ee1c4c4a5e066407c1966/apps/server/src/workflows/WorkflowStore.ts#L1915-L1921). This is demonstrated unnecessary materialization, not a measured latency claim.

**Extract:** add a minimal projection returning run_id/status/ended_at; use it only in the three lifecycle-only reads. Leave initial dispatch/reconcile requiring actual payload unchanged. No ACL, schema change, new background job, or public API change.

**Before submitting:** rebase against current upstream; test matching status, missing/ended records, concurrent wake/cancel/handOver, and a large input/result payload. Compare elapsed time, memory and SQL projection on equal fixtures. Submit only if benefit is material and no regression, with focused tests and numbers. Priority 1.

## 2. Small potential correctness PR — stale concurrent manual resume

**Observed:** upstream [resumeRun](https://github.com/pingdotgg/t3code/blob/e9a4ca6e829de5b0e38f3851ed28dc782e9cfbaa/apps/server/src/workflows/WorkflowEngine.ts#L824-L845) reads the paused row, but manual resume passes no generation guard to runUnpaused and does not stop when the update fails; automatic sweep already passes a guard. [Store.runUnpaused](https://github.com/pingdotgg/t3code/blob/e9a4ca6e829de5b0e38f3851ed28dc782e9cfbaa/apps/server/src/workflows/WorkflowStore.ts#L1004-L1017) supports compare-and-set with pauses and updated_at. The experiment demonstrates a guarded branch for isolated runs [here](https://github.com/nnnet/t3code/blob/88f04173deeb41560f5ee1c4c4a5e066407c1966/apps/server/src/workflows/WorkflowEngine.ts#L972-L979).

**Hypothesis, not a reproduced upstream bug:** manual request A reads pause N, B resumes it, the run fails again and pauses N+1, then A accidentally resumes the new generation. This may race with concurrent cancellation/missing places. Existing store-level test already checks generation CAS; it does not prove the engine-level manual path.

**Before submitting:** deterministic engine-level regression (no sleep, no model): block first runUnpaused after reading N, complete second resume and re-pause at N+1, release A; assert N+1 stays paused and no provider duplication. Include positive single-resume and pool/running-resume/cancel controls. Only if the test fails on clean upstream and passes with a minimal guard, submit a separate PR. If it cannot be reproduced or upstream intentionally defines manual resume differently, drop this candidate. Priority 2.

## 3. Optional feature RFC, not bug-fix PR — execution authorization hook

Potential generic seam: an optional operator-controlled authorization hook before provider launch and recovery, default behavior unchanged. Native deterministic positive/negative tests would demonstrate denial makes zero provider calls, allowed/default paths behave identically, and scope is revalidated on resume. This is a new security model; seek maintainers' design feedback before code. The current research policy is intentionally restrictive and depends on a trusted definition, operator, configured scoped keys and protected runtime. Do not copy the full fixture, one-workflow-only seal, knowledge provider adapter or sandbox into upstream as a generic patch.

## What stays experimental

OpenViking strict metadata, isolated local Claude, cross-account/group profiles, persistent protected classification and result redaction, child refusal, and ACL gates belong to the research integration until a general access model is agreed. The seven scenarios and 209 tests validate the bounded local test stand, not an upstream security vulnerability, ordinary provider integration, production binary rollout, exactly-once unknown external effects or atomic revocation across services. No assertion that upstream's single trusted workspace is broken because it does not have our new role policy.

## Next action

When requested: independently reproduce and measure candidate 1, then candidate 2 on current upstream. Each merits a separate small PR only if its acceptance evidence warrants it. Preserve this branch as pinned integration reference. No new PR has been sent for these ideas.
