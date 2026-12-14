import {
  CommandId,
  IsoDateTime,
  type ProviderThreadId,
  type RunId,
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
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";

const DEFAULT_PERSISTENT_BUDGET_SECONDS = 24 * 60 * 60;
const DEFAULT_PERSISTENT_REFRESH_INTERVAL_SECONDS = 12 * 60 * 60;
const FAILURE_RETRY_DELAYS_SECONDS = [30, 60, 120, 300] as const;
const PERSISTENCE_FILENAME = "persistent-threads.json";
const encodeUnknownJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

export interface ThreadPersistentState {
  readonly enabled: boolean;
  readonly startedAtMs: number;
  readonly deadlineAtMs: number;
  readonly budgetSeconds: number;
  readonly refreshIntervalSeconds: number;
  readonly instructionsDeliveredOnProviderThreadId: ProviderThreadId | null;
  readonly lastDeadlineDeliveredAtMs: number | null;
  readonly consecutiveFailures: number;
  readonly lastFailedRunId: RunId | null;
}

export type ThreadSleepKind = "sleep" | "failure_recovery";

export interface ThreadSleepState {
  readonly threadId: ThreadId;
  readonly sleepId: string;
  readonly startedAtMs: number;
  readonly wakeAt: IsoDateTime;
  readonly durationSeconds: number;
  readonly reason: string;
  readonly quiet: boolean;
  readonly kind?: ThreadSleepKind | undefined;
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

interface PersistedSnapshotV1 {
  readonly version: 1;
  readonly persistent: Record<string, ThreadPersistentState>;
  readonly sleeps: Record<string, ThreadSleepState>;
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
  consecutiveFailures: 0,
  lastFailedRunId: null,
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
  readonly kind?: ThreadSleepKind | undefined;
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
  if (input.kind === "failure_recovery") {
    return `${header}\nThe previous run failed (likely a transient provider or network error). Check in-flight work, logs, and workspace state, then continue your objective. If work is still running, call \`t3_sleep\` with \`quiet: true\`; if you hit a permanent blocker, report it and stop.`;
  }
  if (input.persistentBudgetRemainingSeconds !== null) {
    return `${header}\nContinue your objective. Check whether anything changed; if work is still in progress and nothing needs user attention, call \`t3_sleep\` again with \`quiet: true\` and end your turn.`;
  }
  return `${header}\nYour timer elapsed. Check status and continue.`;
}

function normalizePersistedState(raw: unknown): ThreadPersistentState | null {
  if (raw === null || typeof raw !== "object") return null;
  const record = raw as Record<string, unknown>;
  if (record.enabled !== true) return null;
  if (
    typeof record.startedAtMs !== "number" ||
    typeof record.deadlineAtMs !== "number" ||
    typeof record.budgetSeconds !== "number" ||
    typeof record.refreshIntervalSeconds !== "number"
  ) {
    return null;
  }
  return {
    enabled: true,
    startedAtMs: record.startedAtMs,
    deadlineAtMs: record.deadlineAtMs,
    budgetSeconds: record.budgetSeconds,
    refreshIntervalSeconds: record.refreshIntervalSeconds,
    instructionsDeliveredOnProviderThreadId:
      typeof record.instructionsDeliveredOnProviderThreadId === "string"
        ? (record.instructionsDeliveredOnProviderThreadId as ProviderThreadId)
        : null,
    lastDeadlineDeliveredAtMs:
      typeof record.lastDeadlineDeliveredAtMs === "number"
        ? record.lastDeadlineDeliveredAtMs
        : null,
    consecutiveFailures:
      typeof record.consecutiveFailures === "number" && Number.isFinite(record.consecutiveFailures)
        ? Math.max(0, Math.floor(record.consecutiveFailures))
        : 0,
    lastFailedRunId:
      typeof record.lastFailedRunId === "string" ? (record.lastFailedRunId as RunId) : null,
  };
}

function normalizePersistedSleep(raw: unknown): ThreadSleepState | null {
  if (raw === null || typeof raw !== "object") return null;
  const record = raw as Record<string, unknown>;
  if (
    typeof record.threadId !== "string" ||
    typeof record.sleepId !== "string" ||
    typeof record.startedAtMs !== "number" ||
    typeof record.wakeAt !== "string" ||
    typeof record.durationSeconds !== "number" ||
    typeof record.reason !== "string"
  ) {
    return null;
  }
  return {
    threadId: record.threadId as ThreadId,
    sleepId: record.sleepId,
    startedAtMs: record.startedAtMs,
    wakeAt: IsoDateTime.make(record.wakeAt),
    durationSeconds: record.durationSeconds,
    reason: record.reason,
    quiet: record.quiet === true,
    kind: record.kind === "failure_recovery" ? "failure_recovery" : "sleep",
  };
}

function parseSnapshotText(rawText: string): {
  readonly persistent: Map<ThreadId, ThreadPersistentState>;
  readonly sleeps: Map<ThreadId, ThreadSleepState>;
} | null {
  let parsed: Partial<PersistedSnapshotV1>;
  try {
    parsed = JSON.parse(rawText) as Partial<PersistedSnapshotV1>;
  } catch {
    return null;
  }
  if (parsed === null || typeof parsed !== "object" || parsed.version !== 1) {
    return null;
  }
  const persistent = new Map<ThreadId, ThreadPersistentState>();
  if (parsed.persistent && typeof parsed.persistent === "object") {
    for (const [threadId, value] of Object.entries(parsed.persistent)) {
      const normalized = normalizePersistedState(value);
      if (normalized !== null) {
        persistent.set(threadId as ThreadId, normalized);
      }
    }
  }
  const sleeps = new Map<ThreadId, ThreadSleepState>();
  if (parsed.sleeps && typeof parsed.sleeps === "object") {
    for (const [threadId, value] of Object.entries(parsed.sleeps)) {
      const normalized = normalizePersistedSleep(value);
      if (normalized !== null) {
        sleeps.set(threadId as ThreadId, normalized);
      }
    }
  }
  return { persistent, sleeps };
}

const make = Effect.gen(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const serverConfig = Option.getOrNull(yield* Effect.serviceOption(ServerConfig.ServerConfig));
  const fs = Option.getOrNull(yield* Effect.serviceOption(FileSystem.FileSystem));
  const path = Option.getOrNull(yield* Effect.serviceOption(Path.Path));
  const persistencePath =
    serverConfig !== null && fs !== null && path !== null
      ? path.join(serverConfig.stateDir, PERSISTENCE_FILENAME)
      : null;

  const sleepFibers = yield* FiberMap.make<ThreadId>();
  const activeSleeps = yield* Ref.make(new Map<ThreadId, ThreadSleepState>());
  const persistentStates = yield* Ref.make(new Map<ThreadId, ThreadPersistentState>());
  const sleepCounter = yield* Ref.make(0);

  const persistState = Effect.fnUntraced(function* () {
    if (persistencePath === null || fs === null || path === null) return;
    const persistent = yield* Ref.get(persistentStates);
    const sleeps = yield* Ref.get(activeSleeps);
    const snapshot: PersistedSnapshotV1 = {
      version: 1,
      persistent: Object.fromEntries(persistent),
      sleeps: Object.fromEntries(sleeps),
    };
    const tmpPath = `${persistencePath}.tmp.${process.pid}`;
    yield* Effect.gen(function* () {
      const encoded = yield* encodeUnknownJson(snapshot);
      yield* fs.makeDirectory(path.dirname(persistencePath), { recursive: true });
      yield* fs.writeFileString(tmpPath, encoded);
      yield* fs.rename(tmpPath, persistencePath);
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("ThreadPersistentService.persistState failed", {
          persistencePath,
          cause,
        }),
      ),
    );
  });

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
    if (existed) {
      yield* persistState();
    }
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
      consecutiveFailures: 0,
      lastFailedRunId: null,
    };
    yield* Ref.update(persistentStates, (current) => new Map(current).set(threadId, state));
    yield* persistState();
    return state;
  });

  const disablePersistent = Effect.fn("ThreadPersistentService.disablePersistent")(function* (
    threadId: ThreadId,
  ) {
    const existed = yield* Ref.modify(persistentStates, (current) => {
      if (!current.has(threadId)) return [false, current] as const;
      const next = new Map(current);
      next.delete(threadId);
      return [true, next] as const;
    });
    yield* cancelSleep(threadId);
    if (existed) {
      yield* persistState();
    }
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

  const resetFailureState = Effect.fnUntraced(function* (threadId: ThreadId) {
    const changed = yield* Ref.modify(persistentStates, (current) => {
      const existing = current.get(threadId);
      if (!existing || (existing.consecutiveFailures === 0 && existing.lastFailedRunId === null)) {
        return [false, current] as const;
      }
      const updated: ThreadPersistentState = {
        ...existing,
        consecutiveFailures: 0,
        lastFailedRunId: null,
      };
      return [true, new Map(current).set(threadId, updated)] as const;
    });
    if (changed) {
      yield* persistState();
    }
  });

  const refreshAndReadBudget = Effect.fnUntraced(function* (threadId: ThreadId, nowMs: number) {
    const result = yield* Ref.modify(
      persistentStates,
      (
        current,
      ): readonly [
        { readonly state: ThreadPersistentState | null; readonly changed: boolean },
        Map<ThreadId, ThreadPersistentState>,
      ] => {
        const existing = current.get(threadId);
        if (!existing?.enabled) return [{ state: null, changed: false }, current];
        const updated = renewBudgetIfDue(existing, nowMs);
        if (updated === existing) return [{ state: updated, changed: false }, current];
        return [{ state: updated, changed: true }, new Map(current).set(threadId, updated)];
      },
    );
    if (result.changed) {
      yield* persistState();
    }
    return result.state;
  });

  const consumeTurnContext = Effect.fn("ThreadPersistentService.consumeTurnContext")(function* (
    threadId: ThreadId,
    providerThreadId: ProviderThreadId | null,
  ) {
    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = isoFromEpochMs(nowMs);
    const result = yield* Ref.modify(
      persistentStates,
      (
        current,
      ): readonly [
        { readonly contextText: string; readonly changed: boolean },
        Map<ThreadId, ThreadPersistentState>,
      ] => {
        const existing = current.get(threadId);
        if (!existing?.enabled) return [{ contextText: "", changed: false }, current];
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
            { contextText: `${PERSISTENT_MODE_INSTRUCTIONS}\n\n${envelope}`, changed: true },
            new Map(current).set(threadId, updated),
          ];
        }
        if (renewed.lastDeadlineDeliveredAtMs !== renewed.deadlineAtMs) {
          const updated: ThreadPersistentState = {
            ...renewed,
            lastDeadlineDeliveredAtMs: renewed.deadlineAtMs,
          };
          const note = `[T3 Code persistent budget renewed | ${nowIso} | budget remaining: ${formatShortDuration(remaining)}]`;
          return [{ contextText: note, changed: true }, new Map(current).set(threadId, updated)];
        }
        if (renewed !== existing) {
          return [{ contextText: "", changed: true }, new Map(current).set(threadId, renewed)];
        }
        return [{ contextText: "", changed: false }, current];
      },
    );
    if (result.changed) {
      yield* persistState();
    }
    return result.contextText;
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
    yield* persistState();

    const nowMs = yield* Clock.currentTimeMillis;
    const persistent = yield* refreshAndReadBudget(entry.threadId, nowMs);
    const remaining = persistent === null ? null : remainingBudgetSeconds(persistent, nowMs);
    const text = buildWakeMessage({
      nowIso: isoFromEpochMs(nowMs),
      durationSeconds: entry.durationSeconds,
      reason: entry.reason,
      persistentBudgetRemainingSeconds: remaining,
      kind: entry.kind,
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

  const armSleepFiber = (entry: ThreadSleepState, delayMs: number) =>
    FiberMap.run(
      sleepFibers,
      entry.threadId,
      Effect.sleep(Duration.millis(Math.max(0, delayMs))).pipe(Effect.andThen(dispatchWake(entry))),
    );

  const scheduleSleepInternal = Effect.fnUntraced(function* (
    input: ScheduleThreadSleepInput & { readonly kind: ThreadSleepKind },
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
      kind: input.kind,
    };
    const persistent = yield* refreshAndReadBudget(input.threadId, nowMs);
    const remaining = persistent === null ? null : remainingBudgetSeconds(persistent, nowMs);
    yield* Ref.update(activeSleeps, (current) => new Map(current).set(input.threadId, entry));
    yield* persistState();
    yield* armSleepFiber(entry, input.durationSeconds * 1000);
    return {
      status: "scheduled" as const,
      wakeAt,
      durationSeconds: input.durationSeconds,
      reason: input.reason,
      persistentBudgetRemainingSeconds: remaining,
    };
  });

  const sleep = Effect.fn("ThreadPersistentService.sleep")(function* (
    input: ScheduleThreadSleepInput,
  ) {
    yield* resetFailureState(input.threadId);
    return yield* scheduleSleepInternal({ ...input, kind: "sleep" });
  });

  const scheduleFailureRecovery = Effect.fn("ThreadPersistentService.scheduleFailureRecovery")(
    function* (threadId: ThreadId, runId: RunId) {
      const existingSleep = (yield* Ref.get(activeSleeps)).get(threadId);
      if (existingSleep !== undefined) return;

      const attempt = yield* Ref.modify(persistentStates, (current) => {
        const existing = current.get(threadId);
        if (!existing?.enabled || existing.lastFailedRunId === runId) {
          return [null, current] as const;
        }
        const nextFailures = existing.consecutiveFailures + 1;
        const updated: ThreadPersistentState = {
          ...existing,
          consecutiveFailures: nextFailures,
          lastFailedRunId: runId,
        };
        return [nextFailures, new Map(current).set(threadId, updated)] as const;
      });
      if (attempt === null) return;
      yield* persistState();

      if (attempt > FAILURE_RETRY_DELAYS_SECONDS.length) {
        yield* Effect.logWarning("ThreadPersistentService.failureRecoveryExhausted", {
          threadId,
          runId,
          attempts: attempt - 1,
        });
        return;
      }

      const delaySeconds = FAILURE_RETRY_DELAYS_SECONDS[attempt - 1]!;
      yield* scheduleSleepInternal({
        threadId,
        durationSeconds: delaySeconds,
        reason: `Recovering after failed run (retry ${attempt}/${FAILURE_RETRY_DELAYS_SECONDS.length})`,
        quiet: true,
        kind: "failure_recovery",
      });
    },
  );

  // Restore persisted state and re-arm any pending sleeps on server startup.
  if (persistencePath !== null && fs !== null) {
    const exists = yield* fs.exists(persistencePath).pipe(Effect.orElseSucceed(() => false));
    if (exists) {
      const rawText = yield* fs.readFileString(persistencePath).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("ThreadPersistentService.loadSnapshot failed", {
            persistencePath,
            cause,
          }).pipe(Effect.as(null)),
        ),
      );
      const loaded = rawText === null ? null : parseSnapshotText(rawText);
      if (loaded !== null) {
        yield* Ref.set(persistentStates, loaded.persistent);
        yield* Ref.set(activeSleeps, loaded.sleeps);
        const nowMs = yield* Clock.currentTimeMillis;
        for (const entry of loaded.sleeps.values()) {
          const wakeAtMs = Date.parse(entry.wakeAt);
          const delayMs = Number.isFinite(wakeAtMs) ? Math.max(0, wakeAtMs - nowMs) : 0;
          yield* armSleepFiber(entry, delayMs);
        }
      }
    }
  }

  const handleDomainEvent = Effect.fnUntraced(function* (event: OrchestrationV2DomainEvent) {
    if (event.type === "message.updated" && event.payload.createdBy === "user") {
      yield* cancelSleep(event.threadId);
      yield* resetFailureState(event.threadId);
      return;
    }
    if (event.type === "run.updated") {
      if (event.payload.status === "interrupted" || event.payload.status === "cancelled") {
        yield* cancelSleep(event.threadId);
        yield* resetFailureState(event.threadId);
        return;
      }
      if (event.payload.status === "completed") {
        yield* resetFailureState(event.threadId);
        return;
      }
      if (event.payload.status === "failed") {
        yield* scheduleFailureRecovery(event.threadId, event.payload.id);
        return;
      }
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
