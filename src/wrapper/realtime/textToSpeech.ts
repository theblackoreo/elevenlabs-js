import { EventEmitter } from "node:events";
import WebSocket from "ws";
import type * as ElevenLabs from "../../api";
import type { TextToSpeechClient } from "../../api/resources/textToSpeech/client/Client";
import * as core from "../../core";
import * as environments from "../../environments";
import * as serializers from "../../serialization/index";
import { getWifAuth, type WorkloadIdentityAuth } from "../wif/auth";

/**
 * Options for {@link TextToSpeechRealtime.connect}. The handshake options mirror the
 * query parameters of `/v1/text-to-speech/{voice_id}/stream-input`; `voiceSettings`,
 * `generationConfig` and `pronunciationDictionaryLocators` go in the first message.
 */
export interface TextToSpeechRealtimeOptions {
    /** The voice to speak with. */
    voiceId: string;
    /**
     * The model to use. Must support text to speech.
     * @default "eleven_multilingual_v2" (server default)
     */
    modelId?: string;
    /** ISO 639-1 language code to enforce. Not supported by every model. */
    languageCode?: string;
    /**
     * Output audio format, as `codec_sampleRate_bitrate`, e.g. `"mp3_44100_128"` or `"pcm_24000"`.
     * @default "mp3_44100_128" (server default)
     */
    outputFormat?: ElevenLabs.TextToSpeechOutputFormatEnum | (string & {});
    /**
     * Seconds without text after which the server closes the connection. At most 180.
     * Send text (or call {@link TextToSpeechRealtimeConnection.flush}) to keep it open.
     * @default 20 (server default)
     */
    inactivityTimeout?: number;
    /**
     * Send each audio chunk together with its alignment, without waiting for the alignment
     * of the following chunk.
     * @default false
     */
    syncAlignment?: boolean;
    /**
     * Lower latency by generating as soon as a full sentence is buffered, ignoring the
     * chunk length schedule. Best when the text arrives in whole sentences or phrases.
     * @default false
     */
    autoMode?: boolean;
    /** Text normalization (spelling out numbers and the like): `"auto"`, `"on"` or `"off"`. */
    applyTextNormalization?: ElevenLabs.TextToSpeechApplyTextNormalizationEnum;
    /** Seed for best-effort deterministic generation. An integer from 0 to 4294967295. */
    seed?: number;
    /**
     * Parse SSML phoneme tags in the text.
     * @default false
     */
    enableSsmlParsing?: boolean;
    /**
     * Set to `false` for zero retention mode (enterprise only).
     * @default true
     */
    enableLogging?: boolean;
    /** Voice settings for this session, sent in the first message. */
    voiceSettings?: ElevenLabs.RealtimeVoiceSettings;
    /** Generation settings such as `chunkLengthSchedule`, sent in the first message. */
    generationConfig?: ElevenLabs.GenerationConfig;
    /** Pronunciation dictionaries to apply, sent in the first message. */
    pronunciationDictionaryLocators?: ElevenLabs.PronunciationDictionaryLocator[];
    /**
     * A single-use token that authenticates the session instead of an API key, for
     * connecting from a client where an API key must not be exposed. When set, the
     * `xi-api-key` header is not sent. Create one with `client.tokens.singleUse.create()`.
     */
    token?: string;
}

/** Character timing for an audio chunk. Times are relative to the chunk, not the stream. */
export interface TextToSpeechRealtimeAlignment {
    chars: string[];
    charStartTimesMs: number[];
    charDurationsMs: number[];
}

/** A chunk of generated audio. */
export interface TextToSpeechRealtimeAudio {
    /** The decoded audio, in the requested output format. */
    audio: Buffer;
    /** Timing of the characters of the text as sent. */
    alignment?: TextToSpeechRealtimeAlignment;
    /** Timing of the characters of the normalized text the model spoke. */
    normalizedAlignment?: TextToSpeechRealtimeAlignment;
}

/** How the connection closed. */
export interface TextToSpeechRealtimeClose {
    code: number;
    reason: string;
}

/**
 * An error the server reported, or a connection failure. A server error is usually
 * followed by the server closing the connection.
 */
export class TextToSpeechRealtimeError extends Error {
    /** The server's message as received, when the error came from the server. */
    public readonly body?: unknown;
    /** The underlying error, for a connection failure. */
    public readonly cause?: unknown;

    constructor(message: string, options: { body?: unknown; cause?: unknown } = {}) {
        super(message);
        Object.setPrototypeOf(this, new.target.prototype);
        this.name = "TextToSpeechRealtimeError";
        this.body = options.body;
        this.cause = options.cause;
    }
}

export enum TextToSpeechRealtimeEvents {
    /** A chunk of audio, with its alignment when the server sends one. */
    AUDIO = "audio",
    /** The server finished generating all audio for the text sent before {@link TextToSpeechRealtimeConnection.end}. */
    FINAL = "final",
    /**
     * A server error or a connection failure. Without a listener, errors are logged with
     * `console.error` instead of being thrown, so they never crash the process.
     */
    ERROR = "error",
    /** The connection closed, for whatever reason. Emitted once. */
    CLOSE = "close",
}

export interface TextToSpeechRealtimeEventMap {
    [TextToSpeechRealtimeEvents.AUDIO]: TextToSpeechRealtimeAudio;
    [TextToSpeechRealtimeEvents.FINAL]: undefined;
    [TextToSpeechRealtimeEvents.ERROR]: TextToSpeechRealtimeError;
    [TextToSpeechRealtimeEvents.CLOSE]: TextToSpeechRealtimeClose;
}

/** Options for {@link TextToSpeechRealtimeConnection.send}. */
export interface TextToSpeechRealtimeSendOptions {
    /** Generate audio for everything buffered so far, without waiting for more text. */
    flush?: boolean;
    /**
     * Advanced: try to generate now if enough text is buffered, overriding the chunk length
     * schedule. Prefer tuning `generationConfig.chunkLengthSchedule`.
     */
    tryTriggerGeneration?: boolean;
}

const SERIALIZER_OPTIONS = { unrecognizedObjectKeys: "strip", omitUndefined: true } as const;
const DEFAULT_HANDSHAKE_TIMEOUT_SECONDS = 60;
const CREDENTIAL_HEADERS = new Set(["xi-api-key", "authorization"]);

function readApiKeyFromEnv(): string | undefined {
    return typeof process === "undefined" ? undefined : process.env?.ELEVENLABS_API_KEY || undefined;
}

/**
 * A text-to-speech session over `/v1/text-to-speech/{voice_id}/stream-input`: send text as
 * it becomes available (for example LLM tokens) and receive audio as it is generated.
 *
 * Create one with `client.textToSpeech.realtime.connect()`.
 */
export class TextToSpeechRealtimeConnection {
    private readonly eventEmitter = new EventEmitter();
    private ending: Promise<void> | null = null;
    private closed = false;
    private closeEvent: TextToSpeechRealtimeClose | undefined;
    private receivedFinal = false;

    /** @internal Use `client.textToSpeech.realtime.connect()`. */
    constructor(
        private readonly websocket: WebSocket,
        private readonly wif?: { auth: WorkloadIdentityAuth; token: string },
    ) {
        websocket.on("message", (data: WebSocket.RawData) => this.handleMessage(data));
        websocket.on("error", (error: Error) => {
            this.fail(new TextToSpeechRealtimeError(`WebSocket error: ${error.message}`, { cause: error }));
        });
        websocket.on("close", (code: number, reason: Buffer) => {
            this.closed = true;
            this.closeEvent = { code, reason: reason.toString() };
            this.eventEmitter.emit(TextToSpeechRealtimeEvents.CLOSE, this.closeEvent);
            this.eventEmitter.removeAllListeners();
        });
    }

    /**
     * Sends text to speak. Text is buffered on the server and spoken in chunks; end each
     * piece at a word boundary (for example with a trailing space) so words aren't split.
     * Empty text is ignored (LLM streams often yield empty deltas): call {@link end} to
     * finish the input.
     */
    public send(text: string, options: TextToSpeechRealtimeSendOptions = {}): void {
        if (text === "" && !options.flush) {
            // An empty text message is the protocol's end-of-input signal, so never send one.
            if (this.ending) {
                throw new Error("Cannot send text after end()");
            }
            return;
        }
        this.sendMessage({
            text: text === "" ? " " : text,
            flush: options.flush,
            tryTriggerGeneration: options.tryTriggerGeneration,
        });
    }

    /**
     * Generates audio for all text sent so far, keeping the connection open for more.
     * Useful at the end of an LLM turn when more turns will follow.
     */
    public flush(): void {
        this.sendMessage({ text: " ", flush: true });
    }

    /**
     * Finishes the input: the server generates the remaining audio, emits
     * {@link TextToSpeechRealtimeEvents.FINAL} and closes the connection.
     * The returned promise resolves once the connection has closed after FINAL, so every
     * {@link TextToSpeechRealtimeEvents.AUDIO} event has been delivered. It rejects with a
     * {@link TextToSpeechRealtimeError} if the connection closes before FINAL, for example
     * after a server error or a call to {@link close}.
     */
    public end(): Promise<void> {
        if (this.ending) {
            return this.ending;
        }
        this.ending = new Promise((resolve, reject) => {
            const settle = ({ code, reason }: TextToSpeechRealtimeClose) => {
                if (this.receivedFinal) {
                    resolve();
                } else {
                    const detail = reason ? `${code} ${reason}` : `${code}`;
                    reject(
                        new TextToSpeechRealtimeError(
                            `The connection closed before all audio was generated (${detail})`,
                            {
                                body: { code, reason },
                            },
                        ),
                    );
                }
            };
            if (this.closed) {
                settle(this.closeEvent ?? { code: 1006, reason: "" });
            } else {
                this.eventEmitter.once(TextToSpeechRealtimeEvents.CLOSE, settle);
            }
        });
        if (!this.closed) {
            const close: ElevenLabs.CloseConnection = { text: "" };
            this.websocket.send(JSON.stringify(close));
        }
        return this.ending;
    }

    /** Closes the connection now, dropping any audio not yet received. */
    public close(): void {
        if (!this.closed) {
            this.websocket.close();
        }
    }

    /** Whether text can still be sent. */
    public isOpen(): boolean {
        return !this.closed && this.ending === null && this.websocket.readyState === WebSocket.OPEN;
    }

    public on<E extends TextToSpeechRealtimeEvents>(
        event: E,
        listener: (data: TextToSpeechRealtimeEventMap[E]) => void,
    ): void {
        this.eventEmitter.on(event, listener);
    }

    public once<E extends TextToSpeechRealtimeEvents>(
        event: E,
        listener: (data: TextToSpeechRealtimeEventMap[E]) => void,
    ): void {
        this.eventEmitter.once(event, listener);
    }

    public off<E extends TextToSpeechRealtimeEvents>(
        event: E,
        listener: (data: TextToSpeechRealtimeEventMap[E]) => void,
    ): void {
        this.eventEmitter.off(event, listener);
    }

    private sendMessage(message: ElevenLabs.SendText): void {
        if (this.ending) {
            throw new Error("Cannot send text after end()");
        }
        if (this.closed || this.websocket.readyState !== WebSocket.OPEN) {
            throw new Error("WebSocket is not connected");
        }
        this.websocket.send(JSON.stringify(serializers.SendText.jsonOrThrow(message, SERIALIZER_OPTIONS)));
    }

    private handleMessage(data: WebSocket.RawData): void {
        let message: unknown;
        try {
            message = JSON.parse(data.toString());
        } catch (error) {
            this.fail(new TextToSpeechRealtimeError("Received a message that is not JSON", { cause: error }));
            return;
        }
        if (!isRecord(message)) {
            return;
        }

        const audio = message.audio;
        if (typeof audio === "string" && audio.length > 0) {
            this.eventEmitter.emit(TextToSpeechRealtimeEvents.AUDIO, {
                audio: Buffer.from(audio, "base64"),
                alignment: parseAlignment(message.alignment),
                normalizedAlignment: parseAlignment(message.normalizedAlignment ?? message.normalized_alignment),
            } satisfies TextToSpeechRealtimeAudio);
        }

        if (message.isFinal === true || message.is_final === true) {
            this.receivedFinal = true;
            this.eventEmitter.emit(TextToSpeechRealtimeEvents.FINAL);
            return;
        }

        if (audio === undefined && (message.error !== undefined || message.message !== undefined)) {
            this.handleServerError(message);
        }
    }

    private handleServerError(body: Record<string, unknown>): void {
        // An auth failure arrives as an error message, not a handshake status. A token the
        // server never accepted must not be reused for the next session.
        if (this.wif && isAuthError(body)) {
            this.wif.auth.manager.invalidate(this.wif.token);
        }
        const text = [body.error, body.message].filter((part) => typeof part === "string" && part).join(": ");
        this.fail(new TextToSpeechRealtimeError(text || "The server reported an error", { body }));
    }

    private fail(error: TextToSpeechRealtimeError): void {
        // EventEmitter throws an "error" event that has no listener, which would crash the process.
        if (this.eventEmitter.listenerCount(TextToSpeechRealtimeEvents.ERROR) > 0) {
            this.eventEmitter.emit(TextToSpeechRealtimeEvents.ERROR, error);
        } else {
            console.error(error);
        }
    }
}

/** `client.textToSpeech.realtime`: low-latency text to speech from streamed text. */
export class TextToSpeechRealtime {
    constructor(private readonly options: TextToSpeechClient.Options = {}) {}

    /**
     * Opens a text-to-speech session and resolves once it is ready for text.
     *
     * @remarks
     * **Node.js only**: uses the `ws` package.
     *
     * @example
     * ```typescript
     * const connection = await client.textToSpeech.realtime.connect({
     *     voiceId: "JBFqnCBsd6RMkjVDRZzb",
     *     modelId: "eleven_flash_v2_5",
     *     outputFormat: "pcm_24000",
     * });
     * connection.on(TextToSpeechRealtimeEvents.AUDIO, ({ audio }) => speaker.write(audio));
     *
     * for await (const token of llmStream) {
     *     connection.send(token);
     * }
     * await connection.end(); // resolves after the last audio chunk
     * ```
     */
    public async connect(options: TextToSpeechRealtimeOptions): Promise<TextToSpeechRealtimeConnection> {
        if (!options.voiceId) {
            throw new Error("voiceId is required");
        }
        const uri = await this.buildWebSocketUri(options);
        const initialize = serializers.InitializeConnection.jsonOrThrow(
            {
                text: " ",
                voiceSettings: options.voiceSettings,
                generationConfig: options.generationConfig,
                pronunciationDictionaryLocators: options.pronunciationDictionaryLocators,
            },
            SERIALIZER_OPTIONS,
        );

        // A single-use token authenticates the session on its own, so no API key is sent with it.
        if (options.token !== undefined) {
            return this.open(uri, {}, initialize);
        }

        const wif = getWifAuth(this.options);
        if (wif !== undefined) {
            const headers = await wif.headers(uri);
            const token = headers.Authorization.slice("Bearer ".length);
            return this.open(uri, headers, initialize, { auth: wif, token });
        }

        const apiKey = (await core.Supplier.get(this.options.apiKey)) ?? readApiKeyFromEnv();
        if (!apiKey) {
            throw new Error("API key is required");
        }
        return this.open(uri, { "xi-api-key": apiKey }, initialize);
    }

    private async open(
        uri: string,
        authHeaders: Record<string, string>,
        initialize: unknown,
        wif?: { auth: WorkloadIdentityAuth; token: string },
    ): Promise<TextToSpeechRealtimeConnection> {
        const headers = { ...(await this.customHeaders()), ...authHeaders };
        const handshakeTimeout = (this.options.timeoutInSeconds ?? DEFAULT_HANDSHAKE_TIMEOUT_SECONDS) * 1000;
        return new Promise((resolve, reject) => {
            const websocket = new WebSocket(uri, { headers, handshakeTimeout });
            const onHandshakeError = (error: Error) => {
                reject(new TextToSpeechRealtimeError(`Could not connect: ${error.message}`, { cause: error }));
            };
            websocket.once("error", onHandshakeError);
            websocket.once("unexpected-response", (_request, response) => {
                const status = response.statusCode ?? 0;
                if (wif && (status === 401 || status === 403)) {
                    wif.auth.manager.invalidate(wif.token);
                }
                websocket.removeListener("error", onHandshakeError);
                websocket.on("error", () => {});
                websocket.terminate();
                reject(
                    new TextToSpeechRealtimeError(`Could not connect: the server answered ${status}`, {
                        body: { statusCode: status, statusMessage: response.statusMessage },
                    }),
                );
            });
            websocket.once("open", () => {
                websocket.removeListener("error", onHandshakeError);
                const connection = new TextToSpeechRealtimeConnection(websocket, wif);
                websocket.send(JSON.stringify(initialize));
                resolve(connection);
            });
        });
    }

    /** The client's own headers, without credentials: those come from the chosen auth only. */
    private async customHeaders(): Promise<Record<string, string>> {
        const headers: Record<string, string> = {};
        for (const [name, value] of Object.entries(this.options.headers ?? {})) {
            if (CREDENTIAL_HEADERS.has(name.toLowerCase())) {
                continue;
            }
            const resolved = await core.Supplier.get(value);
            if (resolved != null) {
                headers[name] = resolved;
            }
        }
        return headers;
    }

    private async buildWebSocketUri(options: TextToSpeechRealtimeOptions): Promise<string> {
        const baseUrl =
            (await core.Supplier.get(this.options.baseUrl)) ??
            (await core.Supplier.get(this.options.environment)) ??
            environments.ElevenLabsEnvironment.Production;
        const wsUrl = baseUrl
            .replace(/\/+$/, "")
            .replace(/^https?:\/\//i, (match: string) => (match.toLowerCase() === "https://" ? "wss://" : "ws://"));

        const params = new URLSearchParams();
        if (options.modelId !== undefined) {
            params.append("model_id", options.modelId);
        }
        if (options.languageCode !== undefined) {
            params.append("language_code", options.languageCode);
        }
        if (options.outputFormat !== undefined) {
            params.append("output_format", options.outputFormat);
        }
        if (options.inactivityTimeout !== undefined) {
            if (
                !Number.isInteger(options.inactivityTimeout) ||
                options.inactivityTimeout < 1 ||
                options.inactivityTimeout > 180
            ) {
                throw new Error("inactivityTimeout must be an integer between 1 and 180");
            }
            params.append("inactivity_timeout", options.inactivityTimeout.toString());
        }
        if (options.syncAlignment !== undefined) {
            params.append("sync_alignment", options.syncAlignment.toString());
        }
        if (options.autoMode !== undefined) {
            params.append("auto_mode", options.autoMode.toString());
        }
        if (options.applyTextNormalization !== undefined) {
            params.append("apply_text_normalization", options.applyTextNormalization);
        }
        if (options.seed !== undefined) {
            if (!Number.isInteger(options.seed) || options.seed < 0 || options.seed > 4294967295) {
                throw new Error("seed must be an integer between 0 and 4294967295");
            }
            params.append("seed", options.seed.toString());
        }
        if (options.enableSsmlParsing !== undefined) {
            params.append("enable_ssml_parsing", options.enableSsmlParsing.toString());
        }
        if (options.enableLogging !== undefined) {
            params.append("enable_logging", options.enableLogging.toString());
        }
        if (options.token !== undefined) {
            params.append("single_use_token", options.token);
        }

        const query = params.toString();
        const path = `/v1/text-to-speech/${encodeURIComponent(options.voiceId)}/stream-input`;
        return `${wsUrl}${path}${query ? `?${query}` : ""}`;
    }
}

function isAuthError(body: Record<string, unknown>): boolean {
    const text = [body.error, body.message, body.code].map((part) => String(part ?? "")).join(" ");
    return /auth|unauthori[sz]ed|invalid[ _-]?(api[ _-]?key|token)|expired/i.test(text);
}

function isRecord(value: unknown): value is Record<string, unknown> {
    return typeof value === "object" && value !== null && !Array.isArray(value);
}

function numbers(value: unknown): number[] | undefined {
    return Array.isArray(value) && value.every((item) => typeof item === "number") ? value : undefined;
}

// The API reference documents snake_case alignment keys, while the generated types and
// some server responses use camelCase (including `charsDurationsMs`), so accept each.
function parseAlignment(value: unknown): TextToSpeechRealtimeAlignment | undefined {
    if (!isRecord(value)) {
        return undefined;
    }
    const chars =
        Array.isArray(value.chars) && value.chars.every((c) => typeof c === "string") ? value.chars : undefined;
    const charStartTimesMs = numbers(value.charStartTimesMs ?? value.char_start_times_ms);
    const charDurationsMs = numbers(value.charDurationsMs ?? value.charsDurationsMs ?? value.char_durations_ms);
    if (!chars || !charStartTimesMs || !charDurationsMs) {
        return undefined;
    }
    return { chars, charStartTimesMs, charDurationsMs };
}
