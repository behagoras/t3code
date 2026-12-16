import { CloudSpeechProvider } from "@t3tools/contracts";
import { fromJsonStringPretty } from "@t3tools/shared/schemaJson";
import { encodeSpeechWav } from "@t3tools/shared/speech";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";

const SPEECH_SAMPLE_RATE = 16_000;
const WAV_HEADER_BYTES = 44;
const BYTES_PER_SECOND = SPEECH_SAMPLE_RATE * Int16Array.BYTES_PER_ELEMENT;

const SpeechRecordingMetadata = Schema.Struct({
  timestamp: Schema.String,
  audioFile: Schema.String,
  text: Schema.String,
  provider: Schema.Union([Schema.Literal("local"), CloudSpeechProvider]),
  mode: Schema.Literals(["batch", "stream"]),
  model: Schema.optionalKey(Schema.String),
  language: Schema.optionalKey(Schema.String),
  sampleRate: Schema.Finite,
  durationSeconds: Schema.Finite,
});

const encodeMetadataJson = Schema.encodeEffect(fromJsonStringPretty(SpeechRecordingMetadata));

type SpeechRecordingInput = {
  readonly audio: Float32Array | { readonly s16le: Uint8Array } | { readonly wav: Uint8Array };
  readonly text: string;
  readonly provider: "local" | CloudSpeechProvider;
  readonly mode: "batch" | "stream";
  readonly model?: string;
  readonly language?: string;
};

export class SpeechRecordingStore extends Context.Service<
  SpeechRecordingStore,
  {
    /** Persists a dictation recording and its metadata, logging and swallowing storage errors. */
    readonly save: (input: SpeechRecordingInput) => Effect.Effect<void>;
  }
>()("t3/speech/SpeechRecordingStore") {}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const random = yield* SecureRandom.SecureRandom;
  const directory = path.join(config.stateDir, "speech", "recordings");

  const save = Effect.fn("SpeechRecordingStore.save")(function* (input: SpeechRecordingInput) {
    const wavBytes = "wav" in input.audio ? input.audio.wav : encodeSpeechWav(input.audio);
    if (wavBytes.byteLength <= WAV_HEADER_BYTES) return;
    const timestamp = DateTime.formatIso(yield* DateTime.now);
    const stem = `${timestamp.replace(/[:.]/g, "-")}-${(yield* random.uuidV4()).slice(0, 8)}`;
    const audioFile = `${stem}.wav`;
    const wavPath = path.join(directory, audioFile);
    const metadataPath = path.join(directory, `${stem}.json`);
    const durationSeconds =
      Math.round(((wavBytes.byteLength - WAV_HEADER_BYTES) / BYTES_PER_SECOND) * 1000) / 1000;
    const metadata = {
      timestamp,
      audioFile,
      text: input.text,
      provider: input.provider,
      mode: input.mode,
      ...(input.model ? { model: input.model } : {}),
      ...(input.language ? { language: input.language } : {}),
      sampleRate: SPEECH_SAMPLE_RATE,
      durationSeconds,
    };

    yield* Effect.gen(function* () {
      const serialized = yield* encodeMetadataJson(metadata);
      yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
      yield* fs.writeFile(wavPath, wavBytes, { mode: 0o600 });
      yield* fs
        .writeFileString(metadataPath, `${serialized}\n`, { mode: 0o600 })
        .pipe(Effect.onError(() => fs.remove(wavPath, { force: true }).pipe(Effect.ignore)));
    }).pipe(
      Effect.catch((cause) => Effect.logWarning("Failed to save dictation recording.", cause)),
    );
  });

  return SpeechRecordingStore.of({ save });
});

export const layer = Layer.effect(SpeechRecordingStore, make);

export const layerNoop = Layer.succeed(
  SpeechRecordingStore,
  SpeechRecordingStore.of({
    save: Effect.fn("SpeechRecordingStore.save")(() => Effect.void),
  }),
);
