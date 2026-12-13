import {
  CommandId,
  IsoDateTime,
  type ProviderThreadId,
  type ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { type OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { PERSISTENT_MODE_INSTRUCTIONS } from "@t3tools/provider-core/server/runtimeInstructions";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import * as ThreadManagementService from "./ThreadManagementService.ts";

const DEFAULT_PERSISTENT_BUDGET_SECONDS = 24 * 60 * 60;
const DEFAULT_PERSISTENT_REFRESH_INTERVAL_SECONDS = 12 * 60 * 60;

export interface ThreadPersistentState {
  readonly enabled: boolean;
  readonly startedAtMs: number;
  readonly deadlineAtMs: number;
  readonly budgetSeconds: number;
  readonly refreshIntervalSeconds: number;
  readonly instructionsDeliveredOnProviderThreadId: ProviderThreadId | null;
  readonly lastDeadlineDeliveredAtMs: number | null;
}

export interface ThreadSleepState {
  readonly threadId: ThreadId;
  readonly sleepId: string;
  readonly startedAtMs: number;
  readonly wakeAt: IsoDateTime;
  readonly durationSeconds: number;
  readonly reason: string;
  readonly quiet: boolean;
}

export interface ScheduleThreadSleepInput {
  readonly threadId: ThreadId;
  readonly durationSeconds: number;
  readonly reason: string;
  readonly quiet?: boolean | undefined;
}

export interface ScheduleThreadSleepResult {
  readonly status: "scheduled";
  readonly wakeAt: IsoDateTime;
  readonly durationSeconds: number;
  readonly reason: string;
  readonly persistentBudgetRemainingSeconds: number | null;
}

export interface EnablePersistentOptions {
  readonly budgetSeconds?: number | undefined;
  readonly refreshIntervalSeconds?: number | undefined;
}

export interface ThreadPersistentServiceShape {
  readonly sleep: (input: ScheduleThreadSleepInput) => Effect.Effect<ScheduleThreadSleepResult>;
  readonly cancelSleep: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly getSleep: (threadId: ThreadId) => Effect.Effect<ThreadSleepState | null>;
  readonly enablePersistent: (
    threadId: ThreadId,
    options?: EnablePersistentOptions,
  ) => Effect.Effect<ThreadPersistentState>;
  readonly disablePersistent: (threadId: ThreadId) => Effect.Effect<void>;
  readonly togglePersistent: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly getPersistentState: (threadId: ThreadId) => Effect.Effect<ThreadPersistentState | null>;
  readonly consumeTurnContext: (
    threadId: ThreadId,
    providerThreadId: ProviderThreadId | null,
  ) => Effect.Effect<string>;
}

const isoFromEpochMs = (epochMs: number): string =>
  DateTime.formatIso(DateTime.makeUnsafe(epochMs));

const noopPersistentState = (nowMs: number): ThreadPersistentState => ({
  enabled: false,
  startedAtMs: nowMs,
  deadlineAtMs: nowMs,
  budgetSeconds: DEFAULT_PERSISTENT_BUDGET_SECONDS,
  refreshIntervalSeconds: DEFAULT_PERSISTENT_REFRESH_INTERVAL_SECONDS,
  instructionsDeliveredOnProviderThreadId: null,
  lastDeadlineDeliveredAtMs: null,
});

/** The default is a no-op so isolated tests need not wire the live layer; runtimeLayer provides it. */
export class ThreadPersistentService extends Context.Reference<ThreadPersistentServiceShape>(
  "t3/orchestration-v2/ThreadPersistentService",
  {
    defaultValue: () => ({
      sleep: (input) =>
        Effect.map(Clock.currentTimeMillis, (nowMs) => ({
          status: "scheduled" as const,
          wakeAt: IsoDateTime.make(isoFromEpochMs(nowMs + input.durationSeconds * 1000)),
          durationSeconds: input.durationSeconds,
          reason: input.reason,
          persistentBudgetRemainingSeconds: null,
        })),
      cancelSleep: () => Effect.succeed(false),
      getSleep: () => Effect.succeed(null),
      enablePersistent: () => Effect.map(Clock.currentTimeMillis, noopPersistentState),
      disablePersistent: () => Effect.void,
      togglePersistent: () => Effect.succeed(false),
      getPersistentState: () => Effect.succeed(null),
      consumeTurnContext: () => Effect.succeed(""),
    }),
  },
) {}

function formatShortDuration(totalSeconds: number): string {
  const clamped = Math.max(0, Math.round(totalSeconds));
  const hours = Math.floor(clamped / 3600);
  const minutes = Math.floor((clamped % 3600) / 60);
  const seconds = clamped % 60;
  if (hours > 0) {
    return minutes > 0 ? `${hours}h ${minutes}m` : `${hours}h`;
  }
  if (minutes > 0) {
    return seconds > 0 ? `${minutes}m ${seconds}s` : `${minutes}m`;
  }
  return `${seconds}s`;
}

function renewBudgetIfDue(state: ThreadPersistentState, nowMs: number): ThreadPersistentState {
  const refreshAtMs = state.deadlineAtMs - state.refreshIntervalSeconds * 1000;
  if (nowMs < refreshAtMs) return state;
  return {
    ...state,
    deadlineAtMs: nowMs + state.budgetSeconds * 1000,
  };
}

function remainingBudgetSeconds(state: ThreadPersistentState, nowMs: number): number {
  return Math.max(0, Math.floor((state.deadlineAtMs - nowMs) / 1000));
}

function buildWakeMessage(input: {
  readonly nowIso: string;
  readonly durationSeconds: number;
  readonly reason: string;
  readonly persistentBudgetRemainingSeconds: number | null;
}): string {
  const parts = [
    `T3 Code wake`,
    input.nowIso,
    `slept ${formatShortDuration(input.durationSeconds)}`,
    `reason: ${input.reason}`,
  ];
  if (input.persistentBudgetRemainingSeconds !== null) {
    parts.push(
      `persistent budget remaining: ${formatShortDuration(input.persistentBudgetRemainingSeconds)}`,
    );
  }
  const header = `[${parts.join(" | ")}]`;
  if (input.persistentBudgetRemainingSeconds !== null) {
    return `${header}\nContinue your objective. Check whether anything changed; if work is still in progress and nothing needs user attention, call \`t3_sleep\` again with \`quiet: true\` and end your turn.`;
  }
  return `${header}\nYour timer elapsed. Check status and continue.`;
}

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const sleepFibers = yield* FiberMap.make<ThreadId>();
  const activeSleeps = yield* Ref.make(new Map<ThreadId, ThreadSleepState>());
  const persistentStates = yield* Ref.make(new Map<ThreadId, ThreadPersistentState>());
  const sleepCounter = yield* Ref.make(0);

  const cancelSleep = Effect.fn("ThreadPersistentService.cancelSleep")(function* (
    threadId: ThreadId,
  ) {
    const existed = yield* Ref.modify(activeSleeps, (current) => {
      if (!current.has(threadId)) return [false, current] as const;
      const next = new Map(current);
      next.delete(threadId);
      return [true, next] as const;
    });
    yield* FiberMap.remove(sleepFibers, threadId);
    return existed;
  });

  const getSleep = Effect.fn("ThreadPersistentService.getSleep")(function* (threadId: ThreadId) {
    const current = yield* Ref.get(activeSleeps);
    return current.get(threadId) ?? null;
  });

  const enablePersistent = Effect.fn("ThreadPersistentService.enablePersistent")(function* (
    threadId: ThreadId,
    options?: EnablePersistentOptions,
  ) {
    const nowMs = yield* Clock.currentTimeMillis;
    const budgetSeconds = options?.budgetSeconds ?? DEFAULT_PERSISTENT_BUDGET_SECONDS;
    const refreshIntervalSeconds =
      options?.refreshIntervalSeconds ?? DEFAULT_PERSISTENT_REFRESH_INTERVAL_SECONDS;
    const state: ThreadPersistentState = {
      enabled: true,
      startedAtMs: nowMs,
      deadlineAtMs: nowMs + budgetSeconds * 1000,
      budgetSeconds,
      refreshIntervalSeconds,
      instructionsDeliveredOnProviderThreadId: null,
      lastDeadlineDeliveredAtMs: null,
    };
    yield* Ref.update(persistentStates, (current) => new Map(current).set(threadId, state));
    return state;
  });

  const disablePersistent = Effect.fn("ThreadPersistentService.disablePersistent")(function* (
    threadId: ThreadId,
  ) {
    yield* Ref.update(persistentStates, (current) => {
      if (!current.has(threadId)) return current;
      const next = new Map(current);
      next.delete(threadId);
      return next;
    });
    yield* cancelSleep(threadId);
  });

  const togglePersistent = Effect.fn("ThreadPersistentService.togglePersistent")(function* (
    threadId: ThreadId,
  ) {
    const existing = (yield* Ref.get(persistentStates)).get(threadId);
    if (existing?.enabled) {
      yield* disablePersistent(threadId);
      return false;
    }
    yield* enablePersistent(threadId);
    return true;
  });

  const getPersistentState = Effect.fn("ThreadPersistentService.getPersistentState")(function* (
    threadId: ThreadId,
  ) {
    const current = yield* Ref.get(persistentStates);
    return current.get(threadId) ?? null;
  });

  const refreshAndReadBudget = Effect.fnUntraced(function* (threadId: ThreadId, nowMs: number) {
    return yield* Ref.modify(persistentStates, (current) => {
      const existing = current.get(threadId);
      if (!existing?.enabled) return [null, current] as const;
      const updated = renewBudgetIfDue(existing, nowMs);
      if (updated === existing) return [updated, current] as const;
      return [updated, new Map(current).set(threadId, updated)] as const;
    });
  });

  const consumeTurnContext = Effect.fn("ThreadPersistentService.consumeTurnContext")(function* (
    threadId: ThreadId,
    providerThreadId: ProviderThreadId | null,
  ) {
    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = isoFromEpochMs(nowMs);
    return yield* Ref.modify(persistentStates, (current) => {
      const existing = current.get(threadId);
      if (!existing?.enabled) return ["", current] as const;
      const renewed = renewBudgetIfDue(existing, nowMs);
      const remaining = remainingBudgetSeconds(renewed, nowMs);
      if (
        providerThreadId === null ||
        renewed.instructionsDeliveredOnProviderThreadId !== providerThreadId
      ) {
        const updated: ThreadPersistentState = {
          ...renewed,
          instructionsDeliveredOnProviderThreadId: providerThreadId,
          lastDeadlineDeliveredAtMs: renewed.deadlineAtMs,
        };
        const envelope = `[T3 Code persistent mode | ${nowIso} | budget remaining: ${formatShortDuration(remaining)} | renewable every ${formatShortDuration(updated.refreshIntervalSeconds)}]`;
        return [
          `${PERSISTENT_MODE_INSTRUCTIONS}\n\n${envelope}`,
          new Map(current).set(threadId, updated),
        ] as const;
      }
      if (renewed.lastDeadlineDeliveredAtMs !== renewed.deadlineAtMs) {
        const updated: ThreadPersistentState = {
          ...renewed,
          lastDeadlineDeliveredAtMs: renewed.deadlineAtMs,
        };
        const note = `[T3 Code persistent budget renewed | ${nowIso} | budget remaining: ${formatShortDuration(remaining)}]`;
        return [note, new Map(current).set(threadId, updated)] as const;
      }
      if (renewed !== existing) {
        return ["", new Map(current).set(threadId, renewed)] as const;
      }
      return ["", current] as const;
    });
  });

  const dispatchWake = Effect.fn("ThreadPersistentService.dispatchWake")(function* (
    entry: ThreadSleepState,
  ) {
    const stillCurrent = yield* Ref.modify(activeSleeps, (current) => {
      const stored = current.get(entry.threadId);
      if (stored?.sleepId !== entry.sleepId) return [false, current] as const;
      const next = new Map(current);
      next.delete(entry.threadId);
      return [true, next] as const;
    });
    if (!stillCurrent) return;

    const nowMs = yield* Clock.currentTimeMillis;
    const persistent = yield* refreshAndReadBudget(entry.threadId, nowMs);
    const remaining = persistent === null ? null : remainingBudgetSeconds(persistent, nowMs);
    const text = buildWakeMessage({
      nowIso: isoFromEpochMs(nowMs),
      durationSeconds: entry.durationSeconds,
      reason: entry.reason,
      persistentBudgetRemainingSeconds: remaining,
    });
    const projection = yield* threads
      .getThreadProjection(entry.threadId)
      .pipe(Effect.orElseSucceed(() => null));
    if (projection === null) return;
    const messageId = yield* ids.allocate.message({
      threadId: entry.threadId,
      ordinal: projection.messages.length + 1,
    });
    const commandId = CommandId.make(`thread-sleep-wake:${entry.sleepId}`);
    yield* threads
      .dispatch({
        type: "message.dispatch",
        commandId,
        threadId: entry.threadId,
        messageId,
        text,
        ...(entry.quiet
          ? {}
          : {
              notification: {
                source: { kind: "monitor" },
                outcome: "updated",
                summary: `Timer elapsed: ${entry.reason}`,
              },
            }),
        attachments: [],
        dispatchMode: { type: "queue_after_active" },
        createdBy: "agent",
        creationSource: "server",
      })
      .pipe(
        Effect.catchCause((cause) =>
          Cause.hasInterruptsOnly(cause)
            ? Effect.interrupt
            : Effect.logWarning("ThreadPersistentService.dispatchWake failed", {
                threadId: entry.threadId,
                sleepId: entry.sleepId,
                cause,
              }),
        ),
      );
  });

  const sleep = Effect.fn("ThreadPersistentService.sleep")(function* (
    input: ScheduleThreadSleepInput,
  ) {
    const nowMs = yield* Clock.currentTimeMillis;
    const seq = yield* Ref.updateAndGet(sleepCounter, (n) => n + 1);
    const sleepId = `${input.threadId}:${nowMs}:${seq}`;
    const wakeAt = IsoDateTime.make(isoFromEpochMs(nowMs + input.durationSeconds * 1000));
    const quiet = input.quiet === true;
    const entry: ThreadSleepState = {
      threadId: input.threadId,
      sleepId,
      startedAtMs: nowMs,
      wakeAt,
      durationSeconds: input.durationSeconds,
      reason: input.reason,
      quiet,
    };
    const persistent = yield* refreshAndReadBudget(input.threadId, nowMs);
    const remaining = persistent === null ? null : remainingBudgetSeconds(persistent, nowMs);
    yield* Ref.update(activeSleeps, (current) => new Map(current).set(input.threadId, entry));
    yield* FiberMap.run(
      sleepFibers,
      input.threadId,
      Effect.sleep(Duration.seconds(input.durationSeconds)).pipe(
        Effect.andThen(dispatchWake(entry)),
      ),
    );
    return {
      status: "scheduled" as const,
      wakeAt,
      durationSeconds: input.durationSeconds,
      reason: input.reason,
      persistentBudgetRemainingSeconds: remaining,
    };
  });

  const handleDomainEvent = Effect.fnUntraced(function* (event: OrchestrationV2DomainEvent) {
    if (event.type === "message.updated" && event.payload.createdBy === "user") {
      yield* cancelSleep(event.threadId);
      return;
    }
    if (
      event.type === "run.updated" &&
      (event.payload.status === "interrupted" || event.payload.status === "cancelled")
    ) {
      yield* cancelSleep(event.threadId);
      return;
    }
    if (event.type === "thread.deleted") {
      yield* disablePersistent(event.threadId);
    }
  });

  yield* threads.streamDomainEvents.pipe(
    Stream.runForEach(handleDomainEvent),
    Effect.catchCause((cause) =>
      Cause.hasInterruptsOnly(cause)
        ? Effect.interrupt
        : Effect.logWarning("ThreadPersistentService event watcher stopped", { cause }),
    ),
    Effect.forkScoped({ startImmediately: true }),
  );

  return {
    sleep,
    cancelSleep,
    getSleep,
    enablePersistent,
    disablePersistent,
    togglePersistent,
    getPersistentState,
    consumeTurnContext,
  };
});

export const layer = Layer.effect(ThreadPersistentService, make);
