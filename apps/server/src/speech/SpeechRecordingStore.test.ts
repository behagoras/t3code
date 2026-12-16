import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as TestClock from "effect/testing/TestClock";
import { expect } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as SpeechRecordingStore from "./SpeechRecordingStore.ts";

const makeLayer = () =>
  SpeechRecordingStore.layer.pipe(
    Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-speech-rec-" })),
    Layer.provide(NodeCrypto.layerSecureRandom),
    Layer.provideMerge(NodeServices.layer),
  );

it.effect("writes a WAV recording and JSON metadata under speech/recordings", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-12-16T04:05:06.789Z"));
    const store = yield* SpeechRecordingStore.SpeechRecordingStore;
    const config = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;

    const samples = new Float32Array([0, 0.5, -0.5, 0.25]);
    yield* store.save({
      audio: samples,
      text: "hello world",
      provider: "local",
      mode: "batch",
      model: "handy-computer/parakeet-unified-en-0.6b-gguf",
      language: "en",
    });

    const directory = path.join(config.stateDir, "speech", "recordings");
    const entries = (yield* fs.readDirectory(directory)).toSorted();
    expect(entries).toHaveLength(2);
    const jsonFile = entries.find((entry) => entry.endsWith(".json"));
    const wavFile = entries.find((entry) => entry.endsWith(".wav"));
    expect(jsonFile).toMatch(/^2026-12-16T04-05-06-789Z-[0-9a-f]{8}\.json$/);
    expect(wavFile).toBe(jsonFile?.replace(/\.json$/, ".wav"));

    const metadata = JSON.parse(yield* fs.readFileString(path.join(directory, jsonFile!)));
    expect(metadata).toEqual({
      timestamp: "2026-12-16T04:05:06.789Z",
      audioFile: wavFile,
      text: "hello world",
      provider: "local",
      mode: "batch",
      model: "handy-computer/parakeet-unified-en-0.6b-gguf",
      language: "en",
      sampleRate: 16_000,
      durationSeconds: 0,
    });

    const wavBytes = yield* fs.readFile(path.join(directory, wavFile!));
    expect(wavBytes.byteLength).toBe(44 + samples.length * 2);
    expect(Buffer.from(wavBytes.subarray(0, 4)).toString("ascii")).toBe("RIFF");
    const view = new DataView(wavBytes.buffer, wavBytes.byteOffset, wavBytes.byteLength);
    expect(view.getUint32(24, true)).toBe(16_000);
    expect(view.getInt16(46, true)).toBe(16_384);
  }).pipe(Effect.provide(makeLayer())),
);

it.effect("swallows storage failures and removes orphan WAV files when metadata write fails", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const realFs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const failingFs = Layer.succeed(
      FileSystem.FileSystem,
      FileSystem.FileSystem.of({
        ...realFs,
        writeFileString: () =>
          Effect.fail(
            PlatformError.systemError({
              _tag: "Unknown",
              module: "FileSystem",
              method: "writeFileString",
              description: "disk full",
            }),
          ),
      }),
    );

    const store = yield* SpeechRecordingStore.SpeechRecordingStore.pipe(
      Effect.provide(
        SpeechRecordingStore.layer.pipe(
          Layer.provide(failingFs),
          Layer.provide(Layer.succeed(ServerConfig.ServerConfig, config)),
          Layer.provide(NodeCrypto.layerSecureRandom),
          Layer.provide(NodeServices.layer),
        ),
      ),
    );

    yield* store.save({
      audio: new Float32Array([0.5]),
      text: "should not fail",
      provider: "local",
      mode: "batch",
    });

    const directory = path.join(config.stateDir, "speech", "recordings");
    expect(yield* realFs.readDirectory(directory)).toEqual([]);
  }).pipe(
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-speech-rec-fail-" }).pipe(
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  ),
);
