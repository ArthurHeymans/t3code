import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as FileSystem from "effect/FileSystem";
import {
  GitCommandError,
  type GitManagerServiceError,
  type VcsPullResult,
  type GitPreparePullRequestThreadInput,
  type GitPreparePullRequestThreadResult,
  type VcsCreateRefInput,
  type VcsCreateRefResult,
  type VcsSwitchRefInput,
  type VcsSwitchRefResult,
} from "@t3tools/contracts/git";

import { trimAsciiWhitespace } from "@t3tools/contracts/baseSchemas";
import * as GitManager from "./GitManager.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import type { VcsRefOperations } from "../vcs/VcsWorkflow.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as GitWorkflow from "../vcs/GitWorkflow.ts";
import { jjRef } from "../vcs/jjExpressions.ts";
import { withGitActionLease, withGitCheckoutLease } from "../workspace/workspaceLease.ts";

export interface GitWorkflowCheckoutOptions {
  /** Runs inside the checkout lease before changing HEAD. */
  readonly beforeCheckout?: Effect.Effect<void, GitCommandError>;
}

export class GitWorkflowService extends Context.Service<
  GitWorkflowService,
  Omit<VcsRefOperations, "createRef" | "switchRef"> &
    Pick<
      GitManager.GitManager["Service"],
      | "invalidateLocalStatus"
      | "invalidateRemoteStatus"
      | "invalidateStatus"
      | "runStackedAction"
      | "resolvePullRequest"
      | "prepareWorktreeCheckout"
      | "status"
      | "localStatus"
      | "remoteStatus"
    > & {
      readonly repositoryRoot: (
        cwd: string,
      ) => Effect.Effect<string | null, GitManagerServiceError>;
      readonly readStatusRefreshRefs: GitVcsDriver.GitVcsDriver["Service"]["readStatusRefreshRefs"];
      readonly readStatusPoll: GitVcsDriver.GitVcsDriver["Service"]["readStatusPoll"];
      readonly readRefSnapshot: GitVcsDriver.GitVcsDriver["Service"]["readRefSnapshot"];
      readonly headPath: (cwd: string) => Effect.Effect<string | null>;
      readonly resolvePrimaryRemoteName: GitVcsDriver.GitVcsDriver["Service"]["resolvePrimaryRemoteName"];
      readonly resolveDefaultBranchName: GitVcsDriver.GitVcsDriver["Service"]["resolveDefaultBranchName"];
      readonly upstreamDivergence: (cwd: string) => Effect.Effect<
        {
          readonly refName: string;
          readonly aheadCount: number;
          readonly behindCount: number;
          readonly details?: GitVcsDriver.GitRemoteStatusDetails;
        } | null,
        GitManagerServiceError
      >;
      readonly preparePullRequestThread: (
        input: GitPreparePullRequestThreadInput,
        options?: GitWorkflowCheckoutOptions,
      ) => Effect.Effect<GitPreparePullRequestThreadResult, GitManagerServiceError>;
      readonly createRef: (
        input: VcsCreateRefInput,
        options?: GitWorkflowCheckoutOptions,
      ) => Effect.Effect<VcsCreateRefResult, GitCommandError>;
      readonly switchRef: (
        input: VcsSwitchRefInput,
        options?: GitWorkflowCheckoutOptions,
      ) => Effect.Effect<VcsSwitchRefResult, GitCommandError>;
      readonly isRepository: (cwd: string) => Effect.Effect<boolean, GitManagerServiceError>;
      readonly currentBranch: (cwd: string) => Effect.Effect<string | null, GitManagerServiceError>;
      readonly hasCommit: (input: {
        readonly cwd: string;
        readonly refName: string;
      }) => Effect.Effect<boolean, GitCommandError>;
      readonly hasRefNamed: (input: {
        readonly cwd: string;
        readonly refName: string;
      }) => Effect.Effect<boolean, GitCommandError>;
      readonly resolveWorktreeBaseRemote: GitVcsDriver.GitVcsDriver["Service"]["resolveWorktreeBaseRemote"];
      readonly fetchWorktreeBaseCommit: GitVcsDriver.GitVcsDriver["Service"]["fetchWorktreeBaseCommit"];
      readonly removeKeepingHead: GitVcsDriver.GitVcsDriver["Service"]["removeKeepingHead"];
      readonly findSavedWorktreeHead: GitVcsDriver.GitVcsDriver["Service"]["findSavedWorktreeHead"];
      readonly forgetWorktreeHead: GitVcsDriver.GitVcsDriver["Service"]["forgetWorktreeHead"];
      readonly pullCurrentBranch: (cwd: string) => Effect.Effect<VcsPullResult, GitCommandError>;
      readonly updateWorktreeSubmodules: GitManager.GitManager["Service"]["updateWorktreeSubmodules"];
      readonly resolvePublishedBranchRef: GitVcsDriver.GitVcsDriver["Service"]["resolvePublishedBranchRef"];
      readonly autoPullDefaultBranch: (
        cwd: string,
        expectedBranch: string,
      ) => Effect.Effect<
        VcsPullResult | "checkout-changed" | "not-on-default-branch" | "working-tree-changes",
        GitCommandError
      >;
    }
>()("t3/git/GitWorkflowService") {}

/** App facade: refs use the selected workflow; status/actions stay with the manager. */
type Manager = Pick<
  GitManager.GitManager["Service"],
  | "status"
  | "localStatus"
  | "remoteStatus"
  | "invalidateLocalStatus"
  | "invalidateRemoteStatus"
  | "invalidateStatus"
  | "resolvePullRequest"
  | "preparePullRequestThread"
  | "runStackedAction"
  | "createWorktree"
  | "prepareWorktreeCheckout"
  | "updateWorktreeSubmodules"
>;
const makeWithManager = Effect.fn("GitWorkflowService.makeWithManager")(function* (
  manager: Manager,
) {
  const registry = yield* VcsDriverRegistry.VcsDriverRegistry;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const fileSystem = yield* FileSystem.FileSystem;
  const routeError = (cwd: string) => (cause: unknown) =>
    new GitCommandError({
      cwd,
      operation: "GitWorkflowService.route",
      command: "vcs-route",
      detail: "Could not resolve the repository workflow.",
      cause,
    });
  const detect = (cwd: string) =>
    registry.detect({ cwd }).pipe(
      Effect.mapError(
        (cause) =>
          new GitCommandError({
            cwd,
            operation: "GitWorkflowService.listRefs",
            command: "vcs-route",
            detail: "Failed to detect a VCS repository for this Git command.",
            cause,
          }),
      ),
    );
  const workflow = (cwd: string) =>
    registry.resolve({ cwd }).pipe(
      Effect.mapError(routeError(cwd)),
      Effect.flatMap((handle) =>
        handle.kind !== "jj"
          ? Effect.succeed(GitWorkflow.make(git))
          : handle.driver.workflow
            ? Effect.succeed(handle.driver.workflow)
            : Effect.fail(routeError(cwd)("This repository has no source-control workflow.")),
      ),
    );
  const refs = <A, E, R>(
    cwd: string,
    operation: (refs: VcsRefOperations) => Effect.Effect<A, E, R>,
  ) => workflow(cwd).pipe(Effect.flatMap((workflow) => operation(workflow.refs)));
  const checkoutRoot = (cwd: string) =>
    registry.resolve({ cwd }).pipe(
      Effect.mapError(routeError(cwd)),
      Effect.flatMap((handle) =>
        fileSystem
          .realPath(handle.repository.rootPath)
          .pipe(Effect.orElseSucceed(() => handle.repository.rootPath)),
      ),
    );
  const withCheckoutLease = <A, E, R>(cwd: string, effect: Effect.Effect<A, E, R>) =>
    checkoutRoot(cwd).pipe(Effect.flatMap((root) => withGitCheckoutLease(root, effect)));
  const resolveWorktreeBaseRemote: GitWorkflowService["Service"]["resolveWorktreeBaseRemote"] =
    Effect.fn("GitWorkflowService.resolveWorktreeBaseRemote")(function* (input) {
      const selected = yield* workflow(input.cwd);
      if (selected.kind === "git") return yield* git.resolveWorktreeBaseRemote(input);
      const handle = yield* registry
        .resolve({ cwd: input.cwd })
        .pipe(Effect.mapError(routeError(input.cwd)));
      const remotes = yield* handle.driver
        .listRemotes(input.cwd)
        .pipe(Effect.mapError(routeError(input.cwd)));
      const explicit = remotes.remotes.find((remote) =>
        input.refName.startsWith(`${remote.name}/`),
      );
      if (explicit)
        return {
          remoteName: explicit.name,
          branchName: input.refName.slice(explicit.name.length + 1),
        };
      const at = input.refName.lastIndexOf("@");
      if (at > 0 && remotes.remotes.some((remote) => remote.name === input.refName.slice(at + 1))) {
        return { remoteName: input.refName.slice(at + 1), branchName: input.refName.slice(0, at) };
      }
      const context = yield* selected.refContext(input.cwd, input.refName);
      const remoteName =
        context.publication.remoteName ?? (yield* selected.primaryRemote(input.cwd));
      return { remoteName, branchName: input.refName };
    });
  return GitWorkflowService.of({
    repositoryRoot: Effect.fn("GitWorkflowService.repositoryRoot")((cwd) =>
      detect(cwd).pipe(Effect.map((handle) => handle?.repository.rootPath ?? null)),
    ),
    resolvePrimaryRemoteName: Effect.fn("GitWorkflowService.resolvePrimaryRemoteName")(
      function* (cwd) {
        return yield* (yield* workflow(cwd)).primaryRemote(cwd);
      },
    ),
    resolveDefaultBranchName: Effect.fn("GitWorkflowService.resolveDefaultBranchName")(
      function* (cwd, remote) {
        return yield* (yield* workflow(cwd)).defaultRef(cwd, remote);
      },
    ),
    upstreamDivergence: Effect.fn("GitWorkflowService.upstreamDivergence")(function* (cwd) {
      const selected = yield* workflow(cwd);
      if (selected.kind === "jj") {
        const { local, remote } = yield* selected.state(cwd, {
          remoteOnly: true,
          refreshUpstream: false,
        });
        return local.refName && remote.hasUpstream
          ? {
              refName: local.refName,
              aheadCount: remote.aheadCount,
              behindCount: remote.behindCount,
            }
          : null;
      }
      const details = yield* git.statusDetailsRemote(cwd, { refreshUpstream: false });
      return details.branch && details.hasUpstream
        ? {
            refName: details.branch,
            aheadCount: details.aheadCount,
            behindCount: details.behindCount,
            details,
          }
        : null;
    }),
    readStatusRefreshRefs: Effect.fn("GitWorkflowService.readStatusRefreshRefs")(function* (cwd) {
      return (yield* detect(cwd).pipe(Effect.orElseSucceed(() => null)))?.kind === "git"
        ? yield* git.readStatusRefreshRefs(cwd)
        : null;
    }),
    readStatusPoll: Effect.fn("GitWorkflowService.readStatusPoll")(
      function* (cwd, branch, refresh) {
        return (yield* detect(cwd).pipe(Effect.orElseSucceed(() => null)))?.kind === "git"
          ? yield* git.readStatusPoll(cwd, branch, refresh)
          : null;
      },
    ),
    readRefSnapshot: Effect.fn("GitWorkflowService.readRefSnapshot")(
      function* (cwd) {
        const handle = yield* detect(cwd);
        if (!handle) return null;
        if (handle.kind !== "jj") return yield* git.readRefSnapshot(cwd);
        const result = yield* handle.driver.execute({
          operation: "GitWorkflowService.readRefSnapshot",
          cwd,
          args: ["op", "log", "--ignore-working-copy", "--limit", "1", "--no-graph", "-T", "id"],
        });
        return result.stdout.trim() || null;
      },
      Effect.orElseSucceed(() => null),
    ),
    headPath: Effect.fn("GitWorkflowService.headPath")(
      function* (cwd) {
        if (!(yield* fileSystem.exists(cwd))) return null;
        if ((yield* detect(cwd))?.kind !== "git") return null;
        const result = yield* git.execute({
          operation: "GitWorkflowService.headPath",
          cwd,
          args: ["rev-parse", "--path-format=absolute", "--git-path", "HEAD"],
          allowNonZeroExit: true,
        });
        return result.exitCode === 0 ? result.stdout.trim() || null : null;
      },
      Effect.orElseSucceed(() => null),
    ),
    hasCommit: Effect.fn("GitWorkflowService.hasCommit")(function* (input) {
      const handle = yield* registry
        .resolve({ cwd: input.cwd })
        .pipe(Effect.mapError(routeError(input.cwd)));
      const result = yield* handle.driver
        .execute({
          operation: "GitWorkflowService.hasCommit",
          cwd: input.cwd,
          args:
            handle.kind === "jj"
              ? [
                  "log",
                  "--ignore-working-copy",
                  "-r",
                  jjRef(input.refName),
                  "--no-graph",
                  "--limit",
                  "1",
                  "-T",
                  "commit_id",
                ]
              : ["rev-parse", "--verify", `${input.refName}^{commit}`],
          allowNonZeroExit: true,
        })
        .pipe(Effect.mapError(routeError(input.cwd)));
      return result.exitCode === 0 && result.stdout.trim().length > 0;
    }),
    hasRefNamed: Effect.fn("GitWorkflowService.hasRefNamed")(function* (input) {
      const selected = yield* workflow(input.cwd);
      if (selected.kind === "jj")
        return (yield* selected.refContext(input.cwd, input.refName)).exists;
      if (/[*?[\\\\]/.test(input.refName)) return false;
      const result = yield* git.execute({
        operation: "GitWorkflowService.hasRefNamed",
        cwd: input.cwd,
        args: ["for-each-ref", "--count=1", "--format=%(refname)", `refs/**/${input.refName}`],
      });
      return result.stdout.trim().length > 0;
    }),
    resolveWorktreeBaseRemote,
    fetchWorktreeBaseCommit: Effect.fn("GitWorkflowService.fetchWorktreeBaseCommit")(
      function* (input) {
        const selected = yield* workflow(input.cwd);
        if (selected.kind === "git") return yield* git.fetchWorktreeBaseCommit(input);
        const target = input.remote ?? (yield* resolveWorktreeBaseRemote(input));
        if (target === null) return null;
        yield* selected.refs.fetchRemote({
          cwd: input.cwd,
          remoteName: target.remoteName,
          refName: target.branchName,
        });
        return yield* selected.refs.resolveRemoteTrackingCommit({
          cwd: input.cwd,
          refName: target.branchName,
          fallbackRemoteName: target.remoteName,
        });
      },
    ),
    isRepository: Effect.fn("GitWorkflowService.isRepository")((cwd) =>
      detect(cwd).pipe(Effect.map((handle) => handle !== null)),
    ),
    status: manager.status,
    localStatus: manager.localStatus,
    currentBranch: Effect.fn("GitWorkflowService.currentBranch")(function* (cwd) {
      const handle = yield* detect(cwd);
      if (!handle) return null;
      if (handle.kind === "jj") return (yield* manager.localStatus({ cwd })).refName;
      const result = yield* git.execute({
        operation: "GitWorkflowService.currentBranch",
        cwd,
        args: ["symbolic-ref", "--quiet", "HEAD"],
        allowNonZeroExit: true,
        timeoutMs: 5_000,
      });
      if (result.exitCode === 0) {
        return trimAsciiWhitespace(result.stdout).replace(/^refs\/heads\//, "") || null;
      }
      if (result.exitCode === 1) return null;
      return yield* new GitCommandError({
        operation: "GitWorkflowService.currentBranch",
        command: "git symbolic-ref",
        cwd,
        argumentCount: 3,
        ...(result.exitCode === null ? {} : { exitCode: result.exitCode }),
        stdoutLength: result.stdout.length,
        stderrLength: result.stderr.length,
        detail: "Failed to read the checked-out branch.",
      });
    }),
    remoteStatus: manager.remoteStatus,
    invalidateLocalStatus: manager.invalidateLocalStatus,
    invalidateRemoteStatus: manager.invalidateRemoteStatus,
    invalidateStatus: manager.invalidateStatus,
    runStackedAction: Effect.fn("GitWorkflowService.runStackedAction")((input, options) =>
      checkoutRoot(input.cwd).pipe(
        Effect.flatMap((root) =>
          withGitActionLease(root, (withLocalChanges) =>
            manager.runStackedAction(input, { ...options, withLocalChanges }),
          ),
        ),
      ),
    ),
    resolvePullRequest: manager.resolvePullRequest,
    preparePullRequestThread: Effect.fn("GitWorkflowService.preparePullRequestThread")(
      (input, options) =>
        input.mode === "local"
          ? withCheckoutLease(
              input.cwd,
              (options?.beforeCheckout ?? Effect.void).pipe(
                Effect.andThen(manager.preparePullRequestThread(input)),
              ),
            )
          : manager.preparePullRequestThread(input),
    ),
    pullCurrentBranch: Effect.fn("GitWorkflowService.pullCurrentBranch")((cwd) =>
      withCheckoutLease(cwd, workflow(cwd).pipe(Effect.flatMap((workflow) => workflow.fetch(cwd)))),
    ),
    listRefs: Effect.fn("GitWorkflowService.listRefs")((input) =>
      detect(input.cwd).pipe(
        Effect.flatMap((handle) =>
          handle
            ? refs(input.cwd, (refs) => refs.listRefs(input))
            : Effect.succeed({
                refs: [],
                isRepo: false,
                hasPrimaryRemote: false,
                nextCursor: null,
                totalCount: 0,
              }),
        ),
      ),
    ),
    validateWorktreePath: Effect.fn("GitWorkflowService.validateWorktreePath")((input) =>
      refs(input.cwd, (refs) => refs.validateWorktreePath(input)),
    ),
    createWorktree: manager.createWorktree,
    prepareWorktreeCheckout: manager.prepareWorktreeCheckout,
    updateWorktreeSubmodules: manager.updateWorktreeSubmodules,
    resolvePublishedBranchRef: Effect.fn("GitWorkflowService.resolvePublishedBranchRef")(
      (cwd, branch) =>
        workflow(cwd).pipe(
          Effect.flatMap((w) =>
            w.kind === "jj" ? Effect.succeed(null) : git.resolvePublishedBranchRef(cwd, branch),
          ),
        ),
    ),
    autoPullDefaultBranch: Effect.fn("GitWorkflowService.autoPullDefaultBranch")(
      (cwd, expectedBranch) =>
        withCheckoutLease(
          cwd,
          Effect.gen(function* () {
            if ((yield* workflow(cwd)).kind === "jj") return "not-on-default-branch" as const;
            const local = yield* git.statusDetailsLocal(cwd, {
              includeNumstat: false,
              fullStatCheck: true,
            });
            if (
              !local.isRepo ||
              local.branch !== expectedBranch ||
              !local.hasUpstream ||
              local.aheadCount > 0 ||
              local.behindCount <= 0
            )
              return "checkout-changed" as const;
            if (!local.isDefaultBranch) return "not-on-default-branch" as const;
            if (local.hasWorkingTreeChanges) return "working-tree-changes" as const;
            return yield* git.pullCurrentBranch(cwd);
          }),
        ),
    ),
    listLocalBranchNames: Effect.fn("GitWorkflowService.listLocalBranchNames")((cwd) =>
      refs(cwd, (refs) => refs.listLocalBranchNames(cwd)),
    ),
    fetchRemote: Effect.fn("GitWorkflowService.fetchRemote")((input) =>
      refs(input.cwd, (refs) => refs.fetchRemote(input)),
    ),
    remoteExists: Effect.fn("GitWorkflowService.remoteExists")((input) =>
      refs(input.cwd, (refs) => refs.remoteExists(input)),
    ),
    remoteBranchExists: Effect.fn("GitWorkflowService.remoteBranchExists")((input) =>
      refs(input.cwd, (refs) => refs.remoteBranchExists(input)),
    ),
    resolveRemoteTrackingCommit: Effect.fn("GitWorkflowService.resolveRemoteTrackingCommit")(
      (input) => refs(input.cwd, (refs) => refs.resolveRemoteTrackingCommit(input)),
    ),
    removeWorktree: Effect.fn("GitWorkflowService.removeWorktree")((input) =>
      refs(input.cwd, (refs) => refs.removeWorktree(input)),
    ),
    pruneWorktrees: Effect.fn("GitWorkflowService.pruneWorktrees")((input) =>
      refs(input.cwd, (refs) => refs.pruneWorktrees(input)),
    ),
    recoverWorktree: Effect.fn("GitWorkflowService.recoverWorktree")((input) =>
      refs(input.cwd, (refs) => refs.recoverWorktree(input)),
    ),
    removeKeepingHead: Effect.fn("GitWorkflowService.removeKeepingHead")((input, removal) =>
      workflow(input.path).pipe(
        Effect.flatMap((w) => (w.kind === "jj" ? removal : git.removeKeepingHead(input, removal))),
      ),
    ),
    findSavedWorktreeHead: Effect.fn("GitWorkflowService.findSavedWorktreeHead")((input) =>
      workflow(input.cwd).pipe(
        Effect.flatMap((w) =>
          w.kind === "jj" ? Effect.succeed(null) : git.findSavedWorktreeHead(input),
        ),
      ),
    ),
    forgetWorktreeHead: Effect.fn("GitWorkflowService.forgetWorktreeHead")((input) =>
      workflow(input.cwd).pipe(
        Effect.flatMap((w) => (w.kind === "jj" ? Effect.void : git.forgetWorktreeHead(input))),
      ),
    ),
    deleteLocalBranch: Effect.fn("GitWorkflowService.deleteLocalBranch")((input) =>
      refs(input.cwd, (refs) => refs.deleteLocalBranch(input)),
    ),
    createRef: Effect.fn("GitWorkflowService.createRef")((input, options) =>
      input.switchRef
        ? withCheckoutLease(
            input.cwd,
            (options?.beforeCheckout ?? Effect.void).pipe(
              Effect.andThen(refs(input.cwd, (refs) => refs.createRef(input))),
            ),
          )
        : refs(input.cwd, (refs) => refs.createRef(input)),
    ),
    switchRef: Effect.fn("GitWorkflowService.switchRef")((input, options) =>
      withCheckoutLease(
        input.cwd,
        (options?.beforeCheckout ?? Effect.void).pipe(
          Effect.andThen(refs(input.cwd, (refs) => refs.switchRef(input))),
        ),
      ),
    ),
    renameBranch: Effect.fn("GitWorkflowService.renameBranch")((input) =>
      refs(input.cwd, (refs) => refs.renameBranch(input)),
    ),
  });
});
export const make = Effect.gen(function* () {
  return yield* makeWithManager(yield* GitManager.GitManager);
});
export const layer = Layer.effect(GitWorkflowService, make);
export const layerGitOnly = Layer.effect(
  GitWorkflowService,
  Effect.gen(function* () {
    const git = yield* GitVcsDriver.GitVcsDriver;
    const unsupported = () => Effect.die("Git manager is unavailable in layerGitOnly");
    return yield* makeWithManager({
      status: unsupported,
      localStatus: unsupported,
      remoteStatus: unsupported,
      invalidateLocalStatus: () => Effect.void,
      invalidateRemoteStatus: () => Effect.void,
      invalidateStatus: () => Effect.void,
      resolvePullRequest: unsupported,
      preparePullRequestThread: unsupported,
      runStackedAction: unsupported,
      createWorktree: (input, options) => git.createWorktree(input, options),
      prepareWorktreeCheckout: git.prepareWorktreeCheckout,
      updateWorktreeSubmodules: (input) => git.updateWorktreeSubmodules(input.worktreePath),
    });
  }),
);
