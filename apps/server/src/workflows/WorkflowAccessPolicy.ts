import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import type * as Scope from "effect/Scope";

import type { AgentIsolation } from "../process/agentIsolation.ts";
import { type AgentResult, WorkflowAgentError, WorkflowAgents } from "./WorkflowAgents.ts";
import type { WorkflowDefinition } from "./workflow.ts";
import { jsonText, keepsStepText } from "./WorkflowStore.ts";

export const protectedWorkflow = Symbol("WorkflowAccessPolicy.protected");

export function protect<P, A>(definition: WorkflowDefinition<P, A>) {
  return { ...definition, [protectedWorkflow]: true };
}

interface ExecutionRole {
  readonly scopes: ReadonlyArray<string>;
  readonly args: ReadonlyArray<string>;
}

interface StepBinding {
  readonly role: string;
  readonly brief: string;
  readonly from?: ReadonlyArray<string>;
}

interface WorkflowAccessConfig {
  readonly workflow: string;
  readonly project: string;
  readonly roles: ReadonlyMap<string, ExecutionRole>;
  readonly steps: ReadonlyMap<string, StepBinding>;
  readonly durable?: {
    readonly revision: string;
    readonly buildDigest: string;
    readonly checkpointStep: string;
    readonly principals: ReadonlyMap<string, string>;
    readonly authorize: (
      role: string,
      scopes: ReadonlyArray<string>,
      phase: "dispatch" | "handoff" | "result" | "resume",
    ) => Effect.Effect<boolean>;
  };
}

interface ActiveRun {
  readonly turns: Map<string, IsolatedTurn | null>;
  readonly replies: Map<string, string>;
}

interface IsolatedTurn {
  readonly reply: Deferred.Deferred<string, WorkflowAgentError>;
  fiber?: Fiber.Fiber<string, WorkflowAgentError>;
}

const ISOLATED_TURN = "t3-isolated:";
const denied = (reason: string) => new WorkflowAgentError({ reason, final: true });

/** Snapshots an operator's plan so each engine can admit only its own fresh runs. */
export function make(config: WorkflowAccessConfig, isolation: AgentIsolation) {
  const { workflow, project } = config;
  const roles = new Map(
    [...config.roles].map(([name, role]) => [
      name,
      { scopes: [...role.scopes], args: [...role.args] },
    ]),
  );
  const steps = new Map(
    [...config.steps].map(([name, step]) => [
      name,
      { role: step.role, brief: step.brief, from: [...(step.from ?? [])] },
    ]),
  );
  const durable = config.durable && {
    ...config.durable,
    principals: new Map(config.durable.principals),
  };
  if (durable !== undefined && !/^[a-f0-9]{64}$/.test(durable.buildDigest)) {
    throw new Error("Durable workflow access requires a trusted SHA-256 build digest.");
  }
  const seal =
    durable === undefined
      ? undefined
      : jsonText([
          workflow,
          project,
          durable.revision,
          durable.buildDigest,
          durable.checkpointStep,
          [...roles],
          [...steps],
          [...durable.principals],
        ]);
  return { workflow, bind: () => bind(workflow, project, roles, steps, isolation, durable, seal) };
}

function bind(
  workflow: string,
  project: string,
  roles: ReadonlyMap<string, ExecutionRole>,
  steps: ReadonlyMap<string, Required<StepBinding>>,
  isolation: AgentIsolation,
  durable: WorkflowAccessConfig["durable"],
  seal: string | undefined,
) {
  const active = new Map<string, ActiveRun>();
  const check = (role: string, phase: "dispatch" | "handoff" | "result" | "resume") => {
    const execution = roles.get(role);
    if (execution === undefined) return Effect.fail(denied("Missing configured execution role."));
    if (durable !== undefined && !durable.principals.has(role)) {
      return Effect.fail(denied("Missing configured execution principal."));
    }
    return durable === undefined
      ? Effect.void
      : durable
          .authorize(role, execution.scopes, phase)
          .pipe(
            Effect.flatMap((permitted) =>
              permitted
                ? Effect.void
                : Effect.fail(denied(`Current access refused isolated ${phase}.`)),
            ),
          );
  };
  const checkHandoff = Effect.fn("WorkflowAccessPolicy.checkHandoff")(function* (
    binding: Required<StepBinding>,
    recipientPhase: "dispatch" | "result",
  ) {
    if (durable === undefined || binding.from.length === 0) return;
    const remaining = [...binding.from];
    const seen = new Set<string>();
    while (remaining.length > 0) {
      const step = remaining.pop();
      if (step === undefined || seen.has(step)) continue;
      seen.add(step);
      const source = steps.get(step);
      if (source === undefined) return yield* denied("Missing configured handoff source.");
      yield* check(source.role, "handoff");
      remaining.push(...source.from);
    }
    // The recipient may have been revoked while the producer checks were in flight.
    yield* check(binding.role, recipientPhase);
  });

  const isolate = Effect.fn("WorkflowAccessPolicy.start")(function* (
    input: Parameters<WorkflowAgents["Service"]["start"]>[0],
    scope: Scope.Scope,
  ) {
    const { runId, step } = input.origin;
    const run = active.get(runId);
    if (run === undefined || input.key !== `${runId}/${step}/0`) {
      return yield* denied("Isolated agent dispatch requires a fresh run and step.");
    }
    const binding = steps.get(step);
    const role = binding === undefined ? undefined : roles.get(binding.role);
    if (
      binding === undefined ||
      role === undefined ||
      role.scopes.some((scope) => !isolation.scopes.has(scope)) ||
      input.project !== project ||
      input.thread !== undefined ||
      input.environment !== undefined ||
      input.launch !== undefined ||
      input.model !== undefined ||
      input.issue !== undefined ||
      input.outputSchema !== undefined
    ) {
      return yield* denied(
        "Isolated agent dispatch requires its configured local project and role.",
      );
    }

    const id = `${ISOLATED_TURN}${runId}/${step}`;
    const turn = { threadId: id, turnId: id };
    yield* check(binding.role, "dispatch");
    const existing = run.turns.get(step);
    if (existing === null) return yield* denied("Isolated handoff was denied.");
    if (existing !== undefined || run.replies.has(step)) {
      yield* checkHandoff(binding, "dispatch");
      if (active.get(runId) !== run || run.turns.get(step) !== existing) {
        return yield* denied("Isolated run is no longer active.");
      }
      return turn;
    }

    // The policy owns every byte of the prompt except the replies from authorized producers.
    const sections = [binding.brief];
    for (const source of binding.from) {
      const sourceBinding = steps.get(source);
      const producer = sourceBinding === undefined ? undefined : roles.get(sourceBinding.role);
      const reply = run.replies.get(source);
      if (
        producer === undefined ||
        sourceBinding === undefined ||
        reply === undefined ||
        !producer.scopes.every((scope) => role.scopes.includes(scope))
      ) {
        run.turns.set(step, null);
        return yield* denied("Isolated handoff denied by source scope or missing result.");
      }
      sections.push(reply);
    }
    const prompt = sections.join("\n\n");
    yield* checkHandoff(binding, "dispatch");
    if (active.get(runId) !== run) return yield* denied("Isolated run is no longer active.");
    const concurrent = run.turns.get(step);
    if (concurrent === null) return yield* denied("Isolated handoff was denied.");
    if (concurrent !== undefined) return turn;
    // A sibling wake can interrupt and replay an activity. The exact dispatch keeps its live
    // receipt and the subprocess stays in the engine scope.
    const pending: IsolatedTurn = { reply: Deferred.makeUnsafe() };
    run.turns.set(step, pending);
    pending.fiber = yield* Effect.suspend(() => {
      if (active.get(runId) !== run || run.turns.get(step) !== pending) {
        return Effect.fail(denied("Isolated run is no longer active."));
      }
      return isolation
        .run(role.scopes, role.args, prompt)
        .pipe(Effect.mapError(() => denied("Isolated agent process failed.")));
    }).pipe(
      Effect.tap((reply) =>
        Effect.gen(function* () {
          if (durable !== undefined && !keepsStepText(reply)) {
            return yield* denied("Isolated reply exceeds the durable checkpoint limit.");
          }
          yield* check(binding.role, "result");
          yield* checkHandoff(binding, "result");
          if (active.get(runId) !== run || run.turns.get(step) !== pending) {
            return yield* denied("Isolated run is no longer active.");
          }
          run.replies.set(step, reply);
        }),
      ),
      Effect.onExit((exit) =>
        Exit.hasInterrupts(exit)
          ? Deferred.fail(pending.reply, denied("Isolated agent process was stopped."))
          : Deferred.done(pending.reply, exit),
      ),
      Effect.interruptible,
      Effect.forkIn(scope),
    );
    if (active.get(runId) !== run) {
      yield* Fiber.interrupt(pending.fiber);
      return yield* denied("Isolated run is no longer active.");
    }
    return turn;
  }, Effect.uninterruptible);

  const turnFor = (id: string) => {
    const [runId = "", ...step] = id.slice(ISOLATED_TURN.length).split("/");
    return active.get(runId)?.turns.get(step.join("/"));
  };
  const wrap = (agents: WorkflowAgents["Service"], scope: Scope.Scope) =>
    WorkflowAgents.of({
      start: Effect.fn("WorkflowAccessPolicy.dispatch")((input) => {
        if (input.origin.workflow === workflow) return isolate(input, scope);
        if (active.has(input.origin.runId)) {
          return Effect.fail(denied("Isolated run origin does not match its workflow."));
        }
        if (input.thread?.startsWith(ISOLATED_TURN)) {
          return Effect.fail(denied("An isolated turn cannot be continued."));
        }
        return agents.start(input);
      }),
      result: Effect.fn("WorkflowAccessPolicy.result")((turn, options) => {
        if (!turn.threadId.startsWith(ISOLATED_TURN)) return agents.result(turn, options);
        const [runId = "", ...parts] = turn.threadId.slice(ISOLATED_TURN.length).split("/");
        const step = parts.join("/");
        const binding = steps.get(step);
        const run = active.get(runId);
        const pending = run?.turns.get(step);
        const saved = run?.replies.get(step);
        const reply = pending
          ? Deferred.await(pending.reply)
          : saved === undefined
            ? undefined
            : Effect.succeed(saved);
        if (
          turn.environment !== undefined ||
          turn.turnId !== turn.threadId ||
          !run ||
          !binding ||
          !reply
        ) {
          return Effect.fail(denied("Isolated turn has no result in the current run."));
        }
        return reply.pipe(
          Effect.tap(() => check(binding.role, "result")),
          Effect.tap(() => checkHandoff(binding, "result")),
          Effect.flatMap((reply) =>
            active.get(runId) === run && run.turns.get(step) === pending
              ? Effect.succeed<AgentResult>({ ending: "completed", detail: "", reply })
              : Effect.fail(denied("Isolated run is no longer active.")),
          ),
        );
      }),
      interrupt: Effect.fn("WorkflowAccessPolicy.interrupt")((turn, options) => {
        if (!turn.threadId.startsWith(ISOLATED_TURN)) return agents.interrupt(turn, options);
        if (
          turn.environment !== undefined ||
          (turn.turnId !== undefined && turn.turnId !== turn.threadId)
        ) {
          return Effect.fail(denied("Isolated turn does not match the requested stop."));
        }
        const fiber = turnFor(turn.threadId)?.fiber;
        return fiber === undefined
          ? Effect.succeed("ended")
          : Fiber.interrupt(fiber).pipe(Effect.as("stopped" as const));
      }),
    });

  return {
    workflow,
    seal,
    checkpointStep: durable?.checkpointStep,
    admitted: (runId: string) => active.has(runId),
    admit(runId: string, saved?: ReadonlyMap<string, string>) {
      if (!active.has(runId)) active.set(runId, { turns: new Map(), replies: new Map(saved) });
    },
    checkResume: Effect.suspend(() =>
      Effect.forEach(roles.keys(), (role) => check(role, "resume"), { discard: true }),
    ),
    forget: Effect.fn("WorkflowAccessPolicy.forget")(function* (runId: string) {
      const run = active.get(runId);
      active.delete(runId);
      if (run !== undefined) {
        yield* Effect.forEach(
          run.turns.values(),
          (turn) => (turn?.fiber === undefined ? Effect.void : Fiber.interrupt(turn.fiber)),
          { concurrency: "unbounded", discard: true },
        );
      }
    }),
    wrap,
  };
}

export type WorkflowAccessPolicy = ReturnType<typeof make>;
export type BoundWorkflowAccessPolicy = ReturnType<WorkflowAccessPolicy["bind"]>;
