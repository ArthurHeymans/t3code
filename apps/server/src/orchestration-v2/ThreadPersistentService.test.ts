import { MessageId, ProviderThreadId, ThreadId } from "@t3tools/contracts/baseSchemas";
import {
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadProjection,
  parsePersistentCommand,
} from "@t3tools/contracts/orchestrationV2";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { PERSISTENT_MODE_INSTRUCTIONS } from "@t3tools/provider-core/server/runtimeInstructions";
import { describe, expect, it } from "@effect/vitest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as ThreadPersistentService from "./ThreadPersistentService.ts";

const THREAD_ID = ThreadId.make("thread-persistent-test");
const PROVIDER_THREAD_A = ProviderThreadId.make("provider-thread-a");
const PROVIDER_THREAD_B = ProviderThreadId.make("provider-thread-b");

function makeHarness() {
  return Effect.gen(function* () {
    const dispatches = yield* Ref.make<Array<Record<string, unknown>>>([]);
    const events = yield* PubSub.unbounded<OrchestrationV2DomainEvent>();
    const threads = {
      dispatch: (command: Record<string, unknown>) =>
        Ref.update(dispatches, (list) => [...list, command]).pipe(Effect.as({} as never)),
      getThreadProjection: (_threadId: ThreadId) =>
        Effect.succeed({ messages: [] } as unknown as OrchestrationV2ThreadProjection),
      streamDomainEvents: Stream.fromPubSub(events),
    } as unknown as ThreadManagementService.ThreadManagementService["Service"];

    let messageSeq = 0;
    const idAllocator = {
      allocate: {
        message: () => Effect.succeed(MessageId.make(`message-wake-${++messageSeq}`)),
      },
    } as unknown as IdAllocator.IdAllocatorV2["Service"];

    const layer = ThreadPersistentService.layer.pipe(
      Layer.provide(
        Layer.merge(
          Layer.succeed(ThreadManagementService.ThreadManagementService, threads),
          Layer.succeed(IdAllocator.IdAllocatorV2, idAllocator),
        ),
      ),
    );
    return { dispatches, events, layer };
  });
}

describe("parsePersistentCommand", () => {
  it("parses toggle, enable, disable, and task prompts", () => {
    expect(parsePersistentCommand({ text: "/persistent" })).toEqual({ type: "toggle" });
    expect(parsePersistentCommand({ text: "/persistent on" })).toEqual({
      type: "enable",
      prompt: null,
    });
    expect(parsePersistentCommand({ text: "/persistent off" })).toEqual({ type: "disable" });
    expect(parsePersistentCommand({ text: "/persistent stop" })).toEqual({ type: "disable" });
    expect(parsePersistentCommand({ text: "/persistent watch CI until green" })).toEqual({
      type: "enable",
      prompt: "watch CI until green",
    });
    expect(
      parsePersistentCommand({ text: "/persistent check tests", attachments: [{ id: "a" }] }),
    ).toBeNull();
    expect(parsePersistentCommand({ text: "hello /persistent" })).toBeNull();
  });
});

describe("ThreadPersistentService", () => {
  it.effect(
    "wakes a sleeping thread after durationSeconds and suppresses notifications when quiet",
    () =>
      Effect.gen(function* () {
        const { dispatches, layer } = yield* makeHarness();
        yield* Effect.gen(function* () {
          const service = yield* ThreadPersistentService.ThreadPersistentService;
          yield* service.enablePersistent(THREAD_ID);

          const scheduled = yield* service.sleep({
            threadId: THREAD_ID,
            durationSeconds: 180,
            reason: "Waiting for synthesis suite",
            quiet: true,
          });
          expect(scheduled.status).toBe("scheduled");
          expect(scheduled.durationSeconds).toBe(180);
          expect(scheduled.persistentBudgetRemainingSeconds).toBe(24 * 60 * 60);

          yield* TestClock.adjust(Duration.seconds(179));
          expect(yield* Ref.get(dispatches)).toHaveLength(0);

          yield* TestClock.adjust(Duration.seconds(1));
          yield* Effect.yieldNow;
          const sent = yield* Ref.get(dispatches);
          expect(sent).toHaveLength(1);
          expect(sent[0]?.type).toBe("message.dispatch");
          expect(sent[0]?.notification).toBeUndefined();
          expect(String(sent[0]?.text)).toContain("slept 3m");
          expect(String(sent[0]?.text)).toContain("reason: Waiting for synthesis suite");
          expect(String(sent[0]?.text)).toContain("persistent budget remaining:");
        }).pipe(Effect.provide(layer));
      }),
  );

  it.effect("cancels pending sleep when a user message arrives", () =>
    Effect.gen(function* () {
      const { dispatches, events, layer } = yield* makeHarness();
      yield* Effect.gen(function* () {
        const service = yield* ThreadPersistentService.ThreadPersistentService;
        yield* service.sleep({
          threadId: THREAD_ID,
          durationSeconds: 120,
          reason: "Waiting for build",
        });
        expect(yield* service.getSleep(THREAD_ID)).not.toBeNull();

        yield* PubSub.publish(events, {
          type: "message.updated",
          threadId: THREAD_ID,
          payload: { createdBy: "user" },
        } as unknown as OrchestrationV2DomainEvent);
        yield* Effect.yieldNow;
        yield* Effect.yieldNow;

        expect(yield* service.getSleep(THREAD_ID)).toBeNull();
        yield* TestClock.adjust(Duration.seconds(180));
        yield* Effect.yieldNow;
        expect(yield* Ref.get(dispatches)).toHaveLength(0);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect(
    "delivers persistent instructions once per provider thread and renews budget after 12h",
    () =>
      Effect.gen(function* () {
        const { layer } = yield* makeHarness();
        yield* Effect.gen(function* () {
          const service = yield* ThreadPersistentService.ThreadPersistentService;
          yield* service.enablePersistent(THREAD_ID);

          const first = yield* service.consumeTurnContext(THREAD_ID, PROVIDER_THREAD_A);
          expect(first).toContain(PERSISTENT_MODE_INSTRUCTIONS);
          expect(first).toContain("budget remaining: 24h");

          // Same provider thread, before renewal window: empty to preserve prompt cache.
          const second = yield* service.consumeTurnContext(THREAD_ID, PROVIDER_THREAD_A);
          expect(second).toBe("");

          // Advance 12h: budget renews to 24h and appends a one-line note.
          yield* TestClock.adjust(Duration.hours(12));
          const renewed = yield* service.consumeTurnContext(THREAD_ID, PROVIDER_THREAD_A);
          expect(renewed).toContain("persistent budget renewed");
          expect(renewed).toContain("budget remaining: 24h");

          // New provider thread (context handoff / compaction): re-delivers full instructions.
          const handoff = yield* service.consumeTurnContext(THREAD_ID, PROVIDER_THREAD_B);
          expect(handoff).toContain(PERSISTENT_MODE_INSTRUCTIONS);

          // Disabling clears state.
          yield* service.disablePersistent(THREAD_ID);
          expect(yield* service.consumeTurnContext(THREAD_ID, PROVIDER_THREAD_B)).toBe("");
        }).pipe(Effect.provide(layer));
      }),
  );
});
