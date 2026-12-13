import * as Cache from "effect/Cache";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import {
  type VcsDriverKind,
  type VcsError,
  type VcsRepositoryIdentity,
  VcsUnsupportedOperationError,
} from "@t3tools/contracts/vcs";
import * as GitVcsDriver from "./GitVcsDriver.ts";
import * as GitWorkflow from "./GitWorkflow.ts";
import * as JjVcsDriver from "./JjVcsDriver.ts";
import * as VcsProjectConfig from "./VcsProjectConfig.ts";
import * as VcsDriver from "./VcsDriver.ts";
import * as VcsProcess from "./VcsProcess.ts";

const DETECTION_CACHE_CAPACITY = 2_048;
// Detection costs three git processes per cwd; cached hits still stat disk, so TTL bounds only undetectable changes.
const DETECTION_CACHE_TTL = Duration.minutes(5);

export interface VcsDriverResolveInput {
  readonly cwd: string;
  readonly requestedKind?: VcsDriverKind | "auto";
}

export interface VcsDriverHandle {
  readonly kind: VcsDriverKind;
  readonly repository: VcsRepositoryIdentity;
  readonly driver: VcsDriver.VcsDriver["Service"];
}

export class VcsDriverRegistry extends Context.Service<
  VcsDriverRegistry,
  {
    readonly get: (kind: VcsDriverKind) => Effect.Effect<VcsDriver.VcsDriver["Service"], VcsError>;
    readonly detect: (
      input: VcsDriverResolveInput,
    ) => Effect.Effect<VcsDriverHandle | null, VcsError>;
    readonly resolve: (input: VcsDriverResolveInput) => Effect.Effect<VcsDriverHandle, VcsError>;
  }
>()("t3/vcs/VcsDriverRegistry") {}

function detectionCacheKey(input: {
  readonly cwd: string;
  readonly requestedKind: VcsDriverKind | "auto";
}): string {
  return `${input.requestedKind}\0${input.cwd}`;
}

function parseDetectionCacheKey(key: string): {
  readonly cwd: string;
  readonly requestedKind: VcsDriverKind | "auto";
} {
  const separatorIndex = key.indexOf("\0");
  return {
    requestedKind: key.slice(0, separatorIndex) as VcsDriverKind | "auto",
    cwd: key.slice(separatorIndex + 1),
  };
}

const make = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const projectConfig = yield* VcsProjectConfig.VcsProjectConfig;
  const gitCore = yield* GitVcsDriver.GitVcsDriver;
  const git = {
    ...(yield* GitVcsDriver.makeVcsDriver),
    workflow: GitWorkflow.make(gitCore),
  };
  const jj = yield* JjVcsDriver.makeVcsDriver();
  const drivers: Partial<Record<VcsDriverKind, VcsDriver.VcsDriver["Service"]>> = {
    git,
    jj,
  };

  const get: VcsDriverRegistry["Service"]["get"] = (kind) => {
    const driver = drivers[kind];
    if (!driver) {
      return Effect.fail(
        new VcsUnsupportedOperationError({
          operation: "VcsDriverRegistry.get",
          kind,
          detail: `No ${kind} VCS driver is registered.`,
        }),
      );
    }
    return Effect.succeed(driver);
  };

  const detectWithDriver = Effect.fn("VcsDriverRegistry.detectWithDriver")(function* (
    kind: VcsDriverKind,
    driver: VcsDriver.VcsDriver["Service"],
    cwd: string,
  ) {
    // Status, review and source control show a repository Git cannot read as none at all.
    // Checkpoints need the failure, so CheckpointStore asks the driver directly.
    const repository = yield* driver.detectRepository(cwd).pipe(
      Effect.catchTags({
        VcsProcessExitError: (error) =>
          error.operation === GitVcsDriver.WORK_TREE_PROBE_OPERATION
            ? Effect.succeed(null)
            : Effect.fail(error),
      }),
    );
    if (!repository) {
      return null;
    }
    return {
      kind,
      repository,
      driver,
    } satisfies VcsDriverHandle;
  });

  // Symlinks can put cwd outside root; then inspect cwd alone.
  const foldersBelowRoot = (cwd: string, rootPath: string) => {
    const relative = path.relative(path.resolve(rootPath), path.resolve(cwd));
    if (relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative))
      return [cwd];
    // Include the detected root: initializing colocated jj there does not change its .git entry.
    return Array.from(
      { length: relative === "" ? 1 : relative.split(path.sep).length + 1 },
      (_, levelsUp) => path.resolve(cwd, ...Array<string>(levelsUp).fill("..")),
    );
  };

  const readDiskState = (cwd: string, repository: VcsRepositoryIdentity) =>
    Effect.all(
      {
        markers: Effect.forEach(
          foldersBelowRoot(cwd, repository.rootPath).flatMap((folder) => [
            path.join(folder, ".git"),
            path.join(folder, ".jj", "repo"),
          ]),
          (marker) => fileSystem.exists(marker),
          { concurrency: "unbounded" },
        ),
        repositoryOnDisk: Effect.forEach(
          repository.metadataPath === null
            ? [cwd]
            : [cwd, path.resolve(cwd, repository.metadataPath)],
          (target) => fileSystem.exists(target),
          { concurrency: "unbounded" },
        ).pipe(Effect.map((results) => results.every(Boolean))),
      },
      { concurrency: "unbounded" },
    ).pipe(Effect.orElseSucceed(() => null));

  // T3 unsets inherited GIT_DIR and GIT_WORK_TREE and refuses implicit bare repositories, so without
  // a .git entry here or above Git finds nothing. jj likewise needs a .jj/repo entry.
  // Paths that cannot be read count as unknown.
  const hasNoRepositoryEntry = Effect.fn("VcsDriverRegistry.hasNoRepositoryEntry")(
    function* (cwd: string, kind: VcsDriverKind) {
      const entry = kind === "jj" ? path.join(".jj", "repo") : ".git";
      let folder = yield* fileSystem.realPath(cwd);
      while (!(yield* fileSystem.exists(path.join(folder, entry)))) {
        const parent = path.dirname(folder);
        if (parent === folder) return true;
        folder = parent;
      }
      return false;
    },
    Effect.orElseSucceed(() => false),
  );

  // A null handle is a cached "not a repository"; a null entry is one that must not be cached.
  const detectionCache = yield* Cache.makeWith<
    string,
    | { readonly handle: VcsDriverHandle; readonly markers: ReadonlyArray<boolean> }
    | { readonly handle: null }
    | null,
    VcsError
  >(
    (key) =>
      Effect.gen(function* () {
        const input = parseDetectionCacheKey(key);
        const kind = input.requestedKind === "auto" ? "git" : input.requestedKind;
        const handle = yield* detectWithDriver(kind, yield* get(kind), input.cwd);
        if (handle === null)
          return (yield* hasNoRepositoryEntry(input.cwd, kind)) ? { handle } : null;
        const disk = yield* readDiskState(input.cwd, handle.repository);
        return { handle, markers: disk?.markers ?? [] };
      }),
    {
      capacity: DETECTION_CACHE_CAPACITY,
      timeToLive: Exit.match({
        onSuccess: (detected) => (detected === null ? Duration.zero : DETECTION_CACHE_TTL),
        onFailure: () => Duration.zero,
      }),
    },
  );

  const detectKind = Effect.fnUntraced(function* (
    input: { readonly cwd: string },
    requestedKind: VcsDriverKind,
  ) {
    const key = detectionCacheKey({ cwd: input.cwd, requestedKind });
    const cached = yield* Cache.get(detectionCache, key);
    if (cached === null) return null;
    if (cached.handle === null) {
      if (yield* hasNoRepositoryEntry(input.cwd, requestedKind)) return null;
    } else {
      const disk = yield* readDiskState(input.cwd, cached.handle.repository);
      if (
        disk?.repositoryOnDisk &&
        disk.markers.length === cached.markers.length &&
        disk.markers.every((exists, index) => exists === cached.markers[index])
      ) {
        return cached.handle;
      }
    }
    yield* Cache.invalidate(detectionCache, key);
    return (yield* Cache.get(detectionCache, key))?.handle ?? null;
  });

  const detect: VcsDriverRegistry["Service"]["detect"] = Effect.fn("VcsDriverRegistry.detect")(
    function* (input) {
      const kind = yield* projectConfig.resolveKind(input);
      // Submit must never join a speculative probe, which can be cancelled at any time.
      if (yield* VcsProcess.CheckpointPreparation) {
        if (kind !== "auto" && kind !== "unknown") {
          return yield* detectWithDriver(kind, yield* get(kind), input.cwd);
        }
        return (
          (yield* detectWithDriver("jj", yield* get("jj"), input.cwd)) ??
          (yield* detectWithDriver("git", yield* get("git"), input.cwd))
        );
      }
      if (kind !== "auto" && kind !== "unknown") return yield* detectKind(input, kind);
      // Cache each driver separately. Auto must prefer a colocated JJ repo,
      // but its Git fallback shares probes with explicit checkpoint lookups.
      return (yield* detectKind(input, "jj")) ?? (yield* detectKind(input, "git"));
    },
  );

  const resolve: VcsDriverRegistry["Service"]["resolve"] = Effect.fn("VcsDriverRegistry.resolve")(
    function* (input) {
      const detected = yield* detect(input);
      if (detected) {
        return detected;
      }

      const requestedKind = input.requestedKind ?? "auto";
      return yield* new VcsUnsupportedOperationError({
        operation: "VcsDriverRegistry.resolve",
        kind: requestedKind === "auto" ? "unknown" : requestedKind,
        detail:
          requestedKind === "auto"
            ? `No supported VCS repository was detected at ${input.cwd}.`
            : `No ${requestedKind} repository was detected at ${input.cwd}.`,
      });
    },
  );

  // Like an unreadable one, a work tree Git redirects elsewhere reads as none; resolve says why.
  const detectOrNone: VcsDriverRegistry["Service"]["detect"] = (input) =>
    detect(input).pipe(
      Effect.catchTags({ VcsRepositoryDetectionError: () => Effect.succeed(null) }),
    );

  return VcsDriverRegistry.of({
    get,
    detect: detectOrNone,
    resolve,
  });
});

/** Uses the caller's `GitVcsDriver`, so a test can watch the Git commands workflows run. */
export const layerWithGitDriver = Layer.effect(VcsDriverRegistry, make).pipe(
  Layer.provide(VcsProjectConfig.layer),
);

export const layer = layerWithGitDriver.pipe(
  // Reuse this same layer throughout the server graph: workflow and raw Git
  // operations must share cache invalidation and process permits.
  Layer.provideMerge(GitVcsDriver.layer),
);
