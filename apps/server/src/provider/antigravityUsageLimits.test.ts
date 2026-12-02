import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";
import type { AntigravityAuthMethod } from "@t3tools/contracts";

import {
  ANTIGRAVITY_USAGE_ARGS,
  makeAntigravityUsageProbe,
  parseAntigravityUsageOutput,
} from "./antigravityUsageLimits.ts";

const usageOutput = (groups: unknown, status = "SUCCESS") =>
  JSON.stringify({ status, command: { name: "usage", data: { groups } } });

const quotaGroups = [
  {
    name: "Gemini",
    buckets: [
      {
        id: "gemini-5h",
        window: "5h",
        remaining_fraction: 0.75,
        reset_time: "2026-10-09T16:06:01Z",
      },
      {
        id: "gemini-weekly",
        window: "weekly",
        remaining_fraction: 0.5,
        reset_time: "2026-10-12T19:41:43Z",
      },
    ],
  },
];

describe("parseAntigravityUsageOutput", () => {
  it("maps 5-hour and weekly buckets to session and weekly windows", () => {
    const windows = parseAntigravityUsageOutput(`${usageOutput(quotaGroups)}\n`);

    expect(windows).toEqual([
      {
        id: "gemini-5h",
        label: "Gemini · 5-hour",
        kind: "session",
        usedPercent: 25,
        resetsAt: "2026-10-09T16:06:01.000Z",
        windowDurationMins: 300,
      },
      {
        id: "gemini-weekly",
        label: "Gemini · Weekly",
        kind: "weekly",
        usedPercent: 50,
        resetsAt: "2026-10-12T19:41:43.000Z",
        windowDurationMins: 10_080,
      },
    ]);
  });

  it("reports a bucket with an unknown window as an other quota", () => {
    const windows = parseAntigravityUsageOutput(
      usageOutput([
        { buckets: [{ id: "3p-daily", window: "daily", name: "Daily", remaining_fraction: 1 }] },
        { name: "Claude & GPT", buckets: [{ id: "3p-misc", remaining_fraction: 1 }] },
      ]),
    );

    expect(windows).toEqual([
      { id: "3p-daily", label: "3p-daily · Daily", kind: "other", usedPercent: 0 },
      { id: "3p-misc", label: "Claude & GPT · Quota", kind: "other", usedPercent: 0 },
    ]);
  });

  it("omits the reset time of an untouched bucket that reports the Unix epoch", () => {
    const windows = parseAntigravityUsageOutput(
      usageOutput([
        {
          name: "Gemini",
          buckets: [
            {
              id: "gemini-5h",
              window: "5h",
              remaining_fraction: 1,
              reset_time: "1970-01-01T00:00:00Z",
            },
          ],
        },
      ]),
    );

    expect(windows?.[0]?.resetsAt).toBeUndefined();
  });

  it.each([
    { remaining: 1.5, usedPercent: 0 },
    { remaining: -0.5, usedPercent: 100 },
  ])("clamps remaining fraction $remaining to $usedPercent% used", ({ remaining, usedPercent }) => {
    const windows = parseAntigravityUsageOutput(
      usageOutput([
        { name: "Gemini", buckets: [{ id: "gemini-5h", remaining_fraction: remaining }] },
      ]),
    );

    expect(windows?.[0]?.usedPercent).toBe(usedPercent);
  });

  it("keeps one window per bucket id and skips buckets without a remaining fraction", () => {
    const windows = parseAntigravityUsageOutput(
      usageOutput([
        { name: "Old", buckets: [{ id: "gemini-5h", window: "5h", remaining_fraction: 0.5 }] },
        { name: "Gemini", buckets: [{ id: "gemini-5h", window: "5h", remaining_fraction: 0.25 }] },
        { name: "Unmetered", buckets: [{ id: "free" }] },
        { name: "Empty" },
      ]),
    );

    expect(windows).toEqual([
      {
        id: "gemini-5h",
        label: "Gemini · 5-hour",
        kind: "session",
        usedPercent: 75,
        windowDurationMins: 300,
      },
    ]);
  });

  it.each([
    { name: "invalid JSON", stdout: "Usage: agy [options]" },
    { name: "a failed command", stdout: usageOutput(quotaGroups, "ERROR") },
    {
      name: "another command's answer",
      stdout: JSON.stringify({ status: "SUCCESS", command: { name: "help" } }),
    },
  ])("rejects $name", ({ stdout }) => {
    expect(parseAntigravityUsageOutput(stdout)).toBeUndefined();
  });
});

interface FakeAgyRun {
  readonly stdout?: string;
  readonly stderr?: string;
  readonly exitCode?: Effect.Effect<number>;
}

const fakeAgy = (run: FakeAgyRun) => {
  const spawned: Array<{ readonly command: string; readonly args: ReadonlyArray<unknown> }> = [];
  const spawner = ChildProcessSpawner.make((command) =>
    Effect.sync(() => {
      if (command._tag === "StandardCommand") {
        spawned.push({ command: command.command, args: command.args });
      }
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: (run.exitCode ?? Effect.succeed(0)).pipe(
          Effect.map(ChildProcessSpawner.ExitCode),
        ),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.drain,
        stdout: Stream.encodeText(Stream.make(run.stdout ?? "")),
        stderr: Stream.encodeText(Stream.make(run.stderr ?? "")),
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  return { spawner, spawned };
};

const makeProbe = Effect.fn("makeProbe")(function* (options: {
  readonly agy: ReturnType<typeof fakeAgy>;
  readonly authMethod?: AntigravityAuthMethod;
  readonly version?: string | null;
  readonly profileFiles?: ReadonlyArray<string>;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const profileDirectory = yield* fs.makeTempDirectoryScoped();
  const acpDirectory = path.join(profileDirectory, "antigravity-acp");
  yield* fs.makeDirectory(acpDirectory, { recursive: true });
  for (const file of options.profileFiles ?? []) {
    yield* fs.writeFileString(path.join(acpDirectory, file), "{}");
  }
  return yield* makeAntigravityUsageProbe({
    authMethod: options.authMethod ?? "oauth-personal",
    profileDirectory,
    resolveCommand: Effect.succeed({
      command: "/opt/agy",
      env: {},
      cwd: profileDirectory,
      version: options.version === undefined ? "1.1.11" : options.version,
    }),
    timeout: "30 seconds",
    minReadInterval: "5 minutes",
  }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, options.agy.spawner));
});

it.layer(NodeServices.layer)("makeAntigravityUsageProbe", (it) => {
  it.effect("reads limits with agy's read-only /usage command", () =>
    Effect.gen(function* () {
      const agy = fakeAgy({ stdout: usageOutput(quotaGroups) });
      const usage = yield* makeProbe({ agy });

      const limits = yield* usage.probe;

      expect(agy.spawned).toEqual([{ command: "/opt/agy", args: [...ANTIGRAVITY_USAGE_ARGS] }]);
      expect(limits.unavailable).toBeUndefined();
      expect(limits.windows.map((window) => [window.id, window.usedPercent])).toEqual([
        ["gemini-5h", 25],
        ["gemini-weekly", 50],
      ]);
    }),
  );

  it.effect("reports a non-Google sign-in as unsupported without running agy", () =>
    Effect.gen(function* () {
      const agy = fakeAgy({ stdout: usageOutput(quotaGroups) });
      const usage = yield* makeProbe({ agy, authMethod: "gemini-api-key" });

      const limits = yield* usage.probe;

      expect(limits.unavailable?.reason).toBe("unsupported");
      expect(agy.spawned).toHaveLength(0);
    }),
  );

  it.effect.each(["antigravity-oauth-token", "acp_token.json"])(
    "reports a profile sign-in in %s as unsupported without running agy",
    (file) =>
      Effect.gen(function* () {
        const agy = fakeAgy({ stdout: usageOutput(quotaGroups) });
        const usage = yield* makeProbe({ agy, profileFiles: [file] });

        const limits = yield* usage.probe;

        expect(limits.unavailable?.reason).toBe("unsupported");
        expect(agy.spawned).toHaveLength(0);
      }),
  );

  it.effect("asks for a session when the agy version is still unknown", () =>
    Effect.gen(function* () {
      const agy = fakeAgy({ stdout: usageOutput(quotaGroups) });
      const usage = yield* makeProbe({ agy, version: null });

      const limits = yield* usage.probe;

      expect(limits.unavailable?.reason).toBe("probeFailed");
      expect(agy.spawned).toHaveLength(0);
    }),
  );

  it.effect.each(["1.1.10", "nightly"])(
    "never runs /usage on agy %s, which would spend it as a prompt",
    (version) =>
      Effect.gen(function* () {
        const agy = fakeAgy({ stdout: usageOutput(quotaGroups) });
        const usage = yield* makeProbe({ agy, version });

        const limits = yield* usage.probe;

        expect(limits.unavailable?.reason).toBe("unsupported");
        expect(agy.spawned).toHaveLength(0);
      }),
  );

  it.effect.each([
    { name: "a sign-in without account quota", run: { exitCode: Effect.succeed(2) } },
    {
      name: "a missing sign-in",
      run: { stderr: "Authentication required. Open this URL:\n", exitCode: Effect.never },
    },
  ])("reports $name as unsupported", ({ run }) =>
    Effect.gen(function* () {
      const usage = yield* makeProbe({ agy: fakeAgy(run) });

      const limits = yield* usage.probe;

      expect(limits.unavailable?.reason).toBe("unsupported");
    }),
  );

  it.effect("reports a failed read when agy returns no quota, and retries on the next probe", () =>
    Effect.gen(function* () {
      const agy = fakeAgy({ stdout: usageOutput([]) });
      const usage = yield* makeProbe({ agy });

      const limits = yield* usage.probe;
      yield* usage.probe;

      expect(limits.unavailable?.reason).toBe("probeFailed");
      expect(agy.spawned).toHaveLength(2);
    }),
  );

  it.effect("reports a failed read when agy does not answer in time", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const agy = fakeAgy({
        exitCode: Deferred.succeed(started, undefined).pipe(Effect.andThen(Effect.never)),
      });
      const usage = yield* makeProbe({ agy });

      const fiber = yield* usage.probe.pipe(Effect.forkChild);
      yield* Deferred.await(started);
      yield* TestClock.adjust("30 seconds");
      const limits = yield* Fiber.join(fiber);

      expect(limits.unavailable?.reason).toBe("probeFailed");
    }),
  );

  it.effect("reuses a successful read until the minimum read interval passes", () =>
    Effect.gen(function* () {
      const agy = fakeAgy({ stdout: usageOutput(quotaGroups) });
      const usage = yield* makeProbe({ agy });

      const first = yield* usage.probe;
      yield* TestClock.adjust("4 minutes");
      const cached = yield* usage.probe;
      const spawnsWhileCached = agy.spawned.length;
      yield* TestClock.adjust("1 minute");
      yield* usage.probe;

      expect(cached).toBe(first);
      expect(spawnsWhileCached).toBe(1);
      expect(agy.spawned).toHaveLength(2);
    }),
  );

  it.effect("reads again after clear", () =>
    Effect.gen(function* () {
      const agy = fakeAgy({ stdout: usageOutput(quotaGroups) });
      const usage = yield* makeProbe({ agy });

      yield* usage.probe;
      yield* usage.clear;
      yield* usage.probe;

      expect(agy.spawned).toHaveLength(2);
    }),
  );

  it.effect("does not cache a read that was in flight when cleared", () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const agy = fakeAgy({
        stdout: usageOutput(quotaGroups),
        exitCode: Deferred.succeed(started, undefined).pipe(
          Effect.andThen(Deferred.await(release)),
          Effect.as(0),
        ),
      });
      const usage = yield* makeProbe({ agy });

      const fiber = yield* usage.probe.pipe(Effect.forkChild);
      yield* Deferred.await(started);
      yield* usage.clear;
      yield* Deferred.succeed(release, undefined);
      const staleRead = yield* Fiber.join(fiber);
      yield* usage.probe;

      expect(staleRead.unavailable).toBeUndefined();
      expect(agy.spawned).toHaveLength(2);
    }),
  );
});
