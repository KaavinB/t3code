import type {
  AntigravityAuthMethod,
  ServerProviderUsageLimits,
  ServerProviderUsageWindow,
} from "@t3tools/contracts";
import { compareSemverVersions, parseSemver } from "@t3tools/shared/semver";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { collectUint8StreamText } from "@t3tools/provider-core/server/collectStreamText";
import {
  makeUnavailableUsageLimits,
  makeUsageLimits,
} from "@t3tools/provider-core/server/usageLimits";

/** The first agy release whose print mode answers `/usage` itself, without starting an agent turn. */
const ANTIGRAVITY_USAGE_MIN_VERSION = "1.1.11";
/** agy's documented read-only quota command: structured JSON, no turn, no quota spent, no conversation saved. */
export const ANTIGRAVITY_USAGE_ARGS = ["-p", "/usage", "--output-format", "json"] as const;

const READ_TIMEOUT = "30 seconds";
const MIN_READ_INTERVAL = "5 minutes";
const MAX_OUTPUT_BYTES = 1024 * 1024;
// agy exits 2 when the sign-in has no account quota to show, such as a GEMINI_API_KEY.
const NO_ACCOUNT_QUOTA_EXIT_CODE = 2;
// Without a sign-in, print mode starts an interactive login and waits for it.
const SIGN_IN_PROMPTS = ["Authentication required", "__T3_ANTIGRAVITY_AUTH_URL__"];
// Sign-ins T3 keeps inside the instance profile, which `agy -p` never reads.
const PROFILE_SIGN_IN_FILES = ["antigravity-oauth-token", "acp_token.json"];
const WINDOWS = {
  "5h": { kind: "session", label: "5-hour", minutes: 5 * 60 },
  weekly: { kind: "weekly", label: "Weekly", minutes: 7 * 24 * 60 },
} as const;

const Bucket = Schema.Struct({
  id: Schema.NonEmptyString,
  name: Schema.optional(Schema.String),
  window: Schema.optional(Schema.String),
  remaining_fraction: Schema.optional(Schema.Number),
  reset_time: Schema.optional(Schema.String),
});
const UsageOutput = Schema.Struct({
  status: Schema.String,
  error: Schema.optional(Schema.String),
  command: Schema.optional(
    Schema.Struct({
      name: Schema.String,
      data: Schema.optional(
        Schema.Struct({
          groups: Schema.optional(
            Schema.Array(
              Schema.Struct({
                name: Schema.optional(Schema.String),
                buckets: Schema.optional(Schema.Array(Bucket)),
              }),
            ),
          ),
        }),
      ),
    }),
  ),
});
const decodeUsageOutput = Schema.decodeUnknownOption(Schema.fromJsonString(UsageOutput));

function resetsAt(value: string | undefined): string | undefined {
  const parsed = value === undefined ? Option.none() : DateTime.make(value);
  // A bucket nobody has spent from reports the Unix epoch.
  return Option.isSome(parsed) && DateTime.toEpochMillis(parsed.value) > 0
    ? DateTime.formatIso(parsed.value)
    : undefined;
}

/**
 * Windows from the stdout of `agy -p /usage --output-format json`, or undefined when it is not a
 * successful `/usage` answer.
 */
export function parseAntigravityUsageOutput(
  stdout: string,
): ReadonlyArray<ServerProviderUsageWindow> | undefined {
  const output = decodeUsageOutput(stdout.trim());
  if (Option.isNone(output)) return undefined;
  const { status, command } = output.value;
  if (status !== "SUCCESS" || command?.name !== "usage") return undefined;
  const windows = new Map<string, ServerProviderUsageWindow>();
  for (const group of command.data?.groups ?? []) {
    for (const bucket of group.buckets ?? []) {
      const remaining = bucket.remaining_fraction;
      if (remaining === undefined || !Number.isFinite(remaining)) continue;
      const known =
        bucket.window === "5h" || bucket.window === "weekly" ? WINDOWS[bucket.window] : undefined;
      const family = group.name?.trim() || bucket.id;
      const reset = resetsAt(bucket.reset_time);
      windows.set(bucket.id, {
        id: bucket.id,
        label: `${family} · ${known?.label ?? (bucket.name?.trim() || "Quota")}`,
        kind: known?.kind ?? "other",
        usedPercent: (1 - Math.max(0, Math.min(1, remaining))) * 100,
        ...(reset ? { resetsAt: reset } : {}),
        ...(known ? { windowDurationMins: known.minutes } : {}),
      });
    }
  }
  return [...windows.values()];
}

/** How to launch the instance's Antigravity executable, with the environment T3 gives its ACP runtime. */
export interface AntigravityUsageCommand {
  readonly command: string;
  readonly env: NodeJS.ProcessEnv;
  readonly cwd: string;
  /** The executable's version, or null when T3 has not learned it yet. */
  readonly version: string | null;
}

/** The executable or its profile could not be prepared for a limits read. */
export class AntigravityUsageCommandError extends Schema.TaggedError<AntigravityUsageCommandError>()(
  "AntigravityUsageCommandError",
  { cause: Schema.Defect() },
) {}

type UsageRead =
  | { readonly _tag: "output"; readonly stdout: string; readonly exitCode: number }
  | { readonly _tag: "signInRequired" }
  | { readonly _tag: "timedOut" };

const runUsageCommand = Effect.fn("AntigravityUsageProbe.run")(function* (
  target: AntigravityUsageCommand,
  timeout: Duration.Input,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const read = Effect.gen(function* () {
    const child = yield* spawner.spawn(
      ChildProcess.make(target.command, [...ANTIGRAVITY_USAGE_ARGS], {
        cwd: target.cwd,
        env: target.env,
        // The environment already drops API keys and other variables that would change the sign-in.
        extendEnv: false,
        shell: false,
        stdin: "ignore",
        forceKillAfter: "1 second",
      }),
    );
    let stderr = "";
    const signInPrompt = child.stderr.pipe(
      Stream.decodeText(),
      Stream.takeUntil((chunk) => {
        stderr = (stderr + chunk).slice(-4_096);
        return SIGN_IN_PROMPTS.some((prompt) => stderr.includes(prompt));
      }),
      Stream.runDrain,
      Effect.map(() => SIGN_IN_PROMPTS.some((prompt) => stderr.includes(prompt))),
    );
    const output = Effect.all(
      [
        collectUint8StreamText({ stream: child.stdout, maxBytes: MAX_OUTPUT_BYTES }),
        child.exitCode,
      ],
      { concurrency: "unbounded" },
    );
    // Whichever finishes first wins; closing the scope stops the other and the child.
    return yield* Effect.raceFirst(
      output.pipe(
        Effect.map(([stdout, exitCode]): UsageRead => ({
          _tag: "output",
          stdout: stdout.text,
          exitCode: Number(exitCode),
        })),
      ),
      signInPrompt.pipe(
        Effect.flatMap((prompted) =>
          prompted ? Effect.succeed<UsageRead>({ _tag: "signInRequired" }) : Effect.never,
        ),
      ),
    );
  });
  return yield* read.pipe(
    Effect.scoped,
    Effect.timeoutOrElse({
      duration: timeout,
      orElse: () => Effect.succeed<UsageRead>({ _tag: "timedOut" }),
    }),
  );
});

/**
 * Reads Antigravity limits through agy's own `/usage` print-mode command. T3 never reads the
 * sign-in itself or calls Google: agy answers from the sign-in it shares across profiles.
 */
export const makeAntigravityUsageProbe = Effect.fn("makeAntigravityUsageProbe")(function* (input: {
  readonly authMethod: AntigravityAuthMethod;
  readonly profileDirectory: string;
  readonly resolveCommand: Effect.Effect<AntigravityUsageCommand, AntigravityUsageCommandError>;
  readonly timeout?: Duration.Input;
  readonly minReadInterval?: Duration.Input;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const minReadIntervalMs = Duration.toMillis(
    Duration.fromInputUnsafe(input.minReadInterval ?? MIN_READ_INTERVAL),
  );
  let cached: { readonly limits: ServerProviderUsageLimits; readonly readAt: number } | undefined;
  let generation = 0;

  const read = Effect.gen(function* () {
    const checkedAt = DateTime.formatIso(yield* DateTime.now);
    const unavailable = (reason: "unsupported" | "probeFailed", message: string) =>
      makeUnavailableUsageLimits({ checkedAt, reason, message });
    if (input.authMethod !== "oauth-personal" && input.authMethod !== "oauth-business") {
      return unavailable("unsupported", "Antigravity reports limits only for Google sign-ins.");
    }
    const acpDirectory = path.join(input.profileDirectory, "antigravity-acp");
    for (const file of PROFILE_SIGN_IN_FILES) {
      if (yield* fs.exists(path.join(acpDirectory, file)).pipe(Effect.orElseSucceed(() => false))) {
        return unavailable(
          "unsupported",
          "This Antigravity instance keeps its own sign-in, which the agy CLI cannot read limits for.",
        );
      }
    }
    const target = yield* input.resolveCommand;
    if (target.version === null) {
      return unavailable(
        "probeFailed",
        "Start an Antigravity session so T3 can check its version, then refresh limits.",
      );
    }
    // A binary that predates print-mode `/usage` would run it as a prompt and spend quota.
    if (
      parseSemver(target.version) === null ||
      compareSemverVersions(target.version, ANTIGRAVITY_USAGE_MIN_VERSION) < 0
    ) {
      return unavailable(
        "unsupported",
        `Update Antigravity to ${ANTIGRAVITY_USAGE_MIN_VERSION} or later to see its limits.`,
      );
    }
    const result = yield* runUsageCommand(target, input.timeout ?? READ_TIMEOUT).pipe(
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
    );
    switch (result._tag) {
      case "signInRequired":
        return unavailable("unsupported", "Sign in to Antigravity to see its limits.");
      case "timedOut":
        return unavailable("probeFailed", "Antigravity did not report its limits in time.");
      case "output": {
        if (result.exitCode === NO_ACCOUNT_QUOTA_EXIT_CODE) {
          return unavailable("unsupported", "This Antigravity sign-in has no account quota.");
        }
        const windows =
          result.exitCode === 0 ? parseAntigravityUsageOutput(result.stdout) : undefined;
        if (!windows?.length) {
          return unavailable("probeFailed", "Antigravity did not return usable quota information.");
        }
        return makeUsageLimits({ checkedAt, windows });
      }
    }
  }).pipe(
    Effect.catchCause(() =>
      Effect.map(DateTime.now, (now) =>
        makeUnavailableUsageLimits({
          checkedAt: DateTime.formatIso(now),
          reason: "probeFailed",
          message: "Could not read Antigravity limits. Refresh provider status to retry.",
        }),
      ),
    ),
  );

  // The health check runs every minute; agy is a large binary, so reuse a recent answer.
  const probe = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    if (cached && now - cached.readAt < minReadIntervalMs) return cached.limits;
    const startedGeneration = generation;
    const limits = yield* read;
    // Failures retry on the next check; a sign-in change since the read started discards it.
    if (limits.unavailable?.reason !== "probeFailed" && generation === startedGeneration) {
      cached = { limits, readAt: now };
    }
    return limits;
  });

  return {
    probe,
    clear: Effect.sync(() => {
      cached = undefined;
      generation++;
    }),
  };
});
