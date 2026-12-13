import type { AddressInfo } from "node:net";
import { afterEach, beforeEach, describe, expect, it, jest } from "@jest/globals";
import WebSocket, { WebSocketServer } from "ws";
import { ElevenLabsClient } from "../../src";
import {
    TextToSpeechRealtime,
    type TextToSpeechRealtimeAudio,
    type TextToSpeechRealtimeConnection,
    TextToSpeechRealtimeError,
    TextToSpeechRealtimeEvents,
} from "../../src/wrapper/realtime/textToSpeech";
import { WIF_AUTH, WorkloadIdentityAuth } from "../../src/wrapper/wif/auth";
import type { TokenManager } from "../../src/wrapper/wif/token";

const VOICE_ID = "JBFqnCBsd6RMkjVDRZzb";
const API_KEY = "test_api_key";

/** A local stand-in for the stream-input endpoint that records what the client sends. */
class FakeServer {
    readonly server: WebSocketServer;
    readonly requests: Array<{ url: URL; headers: Record<string, string | string[] | undefined> }> = [];
    readonly messages: unknown[] = [];
    socket: WebSocket | undefined;
    private nextSocket: Array<(socket: WebSocket) => void> = [];
    private nextMessage: Array<() => void> = [];

    constructor(options: { verifyStatus?: number } = {}) {
        this.server = new WebSocketServer({
            port: 0,
            verifyClient:
                options.verifyStatus === undefined
                    ? undefined
                    : (_info, callback) => callback(false, options.verifyStatus),
        });
        this.server.on("connection", (socket, request) => {
            this.requests.push({ url: new URL(request.url ?? "/", this.baseUrl), headers: request.headers });
            this.socket = socket;
            socket.on("message", (data) => {
                this.messages.push(JSON.parse(data.toString()));
                for (const resolve of this.nextMessage.splice(0)) resolve();
            });
            for (const resolve of this.nextSocket.splice(0)) resolve(socket);
        });
    }

    get baseUrl(): string {
        return `http://127.0.0.1:${(this.server.address() as AddressInfo).port}`;
    }

    send(message: unknown): void {
        this.socket?.send(JSON.stringify(message));
    }

    /** Resolves once the server holds `count` messages. */
    async waitForMessages(count: number): Promise<unknown[]> {
        while (this.messages.length < count) {
            await new Promise<void>((resolve) => this.nextMessage.push(resolve));
        }
        return this.messages;
    }

    close(): Promise<void> {
        for (const client of this.server.clients) {
            client.terminate();
        }
        return new Promise((resolve) => this.server.close(() => resolve()));
    }
}

function nextEvent<E extends TextToSpeechRealtimeEvents>(
    connection: TextToSpeechRealtimeConnection,
    event: E,
): Promise<unknown> {
    return new Promise((resolve) => connection.once(event, resolve as never));
}

describe("client.textToSpeech.realtime", () => {
    let server: FakeServer;

    beforeEach(() => {
        server = new FakeServer();
    });

    afterEach(async () => {
        await server.close();
        jest.restoreAllMocks();
    });

    function realtime(options: Record<string, unknown> = { apiKey: API_KEY }) {
        return new TextToSpeechRealtime({ baseUrl: server.baseUrl, ...options });
    }

    it("is reachable from the client and keeps the generated methods", () => {
        const client = new ElevenLabsClient({ apiKey: API_KEY });

        expect(client.textToSpeech.realtime).toBeInstanceOf(TextToSpeechRealtime);
        expect(client.textToSpeech.realtime).toBe(client.textToSpeech.realtime);
        expect(typeof client.textToSpeech.convert).toBe("function");
    });

    it("opens the stream-input endpoint with the API key and only the options that were set", async () => {
        const connection = await realtime().connect({ voiceId: VOICE_ID });

        const [{ url, headers }] = server.requests;
        expect(url.pathname).toBe(`/v1/text-to-speech/${VOICE_ID}/stream-input`);
        expect([...url.searchParams.keys()]).toEqual([]);
        expect(headers["xi-api-key"]).toBe(API_KEY);
        connection.close();
    });

    it("serializes every handshake option to its documented query parameter", async () => {
        const connection = await realtime().connect({
            voiceId: VOICE_ID,
            modelId: "eleven_flash_v2_5",
            languageCode: "it",
            outputFormat: "pcm_24000",
            inactivityTimeout: 60,
            syncAlignment: true,
            autoMode: false,
            applyTextNormalization: "off",
            seed: 42,
            enableSsmlParsing: true,
            enableLogging: false,
        });

        expect(Object.fromEntries(server.requests[0].url.searchParams)).toEqual({
            model_id: "eleven_flash_v2_5",
            language_code: "it",
            output_format: "pcm_24000",
            inactivity_timeout: "60",
            sync_alignment: "true",
            auto_mode: "false",
            apply_text_normalization: "off",
            seed: "42",
            enable_ssml_parsing: "true",
            enable_logging: "false",
        });
        connection.close();
    });

    it("sends a single-use token as a query parameter and no API key", async () => {
        const connection = await realtime().connect({ voiceId: VOICE_ID, token: "sutkn_123" });

        const [{ url, headers }] = server.requests;
        expect(url.searchParams.get("single_use_token")).toBe("sutkn_123");
        expect(headers["xi-api-key"]).toBeUndefined();
        connection.close();
    });

    it("authenticates with a workload identity token and drops it when the server rejects the session", async () => {
        const manager = { getToken: jest.fn(async () => "wif_token"), invalidate: jest.fn() };
        const auth = new WorkloadIdentityAuth(manager as unknown as TokenManager, async () => server.baseUrl, fetch);
        const connection = await realtime({ [WIF_AUTH]: auth }).connect({ voiceId: VOICE_ID });
        const error = nextEvent(connection, TextToSpeechRealtimeEvents.ERROR);

        const [{ headers }] = server.requests;
        expect(headers.authorization).toBe("Bearer wif_token");
        expect(headers["xi-api-key"]).toBeUndefined();

        server.send({ message: "Invalid token", error: "authentication_error" });
        await error;
        expect(manager.invalidate).toHaveBeenCalledWith("wif_token");
        connection.close();
    });

    it("requires an API key unless a token is given", async () => {
        await expect(realtime({}).connect({ voiceId: VOICE_ID })).rejects.toThrow("API key is required");
        expect(server.requests).toHaveLength(0);
    });

    it("rejects invalid options before connecting", async () => {
        await expect(realtime().connect({ voiceId: "" })).rejects.toThrow("voiceId is required");
        await expect(realtime().connect({ voiceId: VOICE_ID, inactivityTimeout: 181 })).rejects.toThrow(
            "inactivityTimeout",
        );
        await expect(realtime().connect({ voiceId: VOICE_ID, seed: -1 })).rejects.toThrow("seed");
        expect(server.requests).toHaveLength(0);
    });

    it("starts with the initialize message, then sends text, flushes and ends in snake_case", async () => {
        const connection = await realtime().connect({
            voiceId: VOICE_ID,
            voiceSettings: { stability: 0.5, similarityBoost: 0.8, speed: 1.1 },
            generationConfig: { chunkLengthSchedule: [50, 120] },
        });

        connection.send("Hello there, ");
        connection.send("how are you? ", { tryTriggerGeneration: true });
        connection.flush();
        const ended = connection.end();

        expect(await server.waitForMessages(5)).toEqual([
            {
                text: " ",
                voice_settings: { stability: 0.5, similarity_boost: 0.8, speed: 1.1 },
                generation_config: { chunk_length_schedule: [50, 120] },
            },
            { text: "Hello there, " },
            { text: "how are you? ", try_trigger_generation: true },
            { text: " ", flush: true },
            { text: "" },
        ]);

        server.send({ isFinal: true });
        server.socket?.close(1000);
        await ended;
    });

    it("emits decoded audio with alignment in either casing, then final, and end() waits for the close", async () => {
        const connection = await realtime().connect({ voiceId: VOICE_ID, syncAlignment: true });
        const chunks: TextToSpeechRealtimeAudio[] = [];
        const events: string[] = [];
        connection.on(TextToSpeechRealtimeEvents.AUDIO, (chunk) => {
            chunks.push(chunk);
            events.push("audio");
        });
        connection.on(TextToSpeechRealtimeEvents.FINAL, () => events.push("final"));
        connection.on(TextToSpeechRealtimeEvents.CLOSE, ({ code }) => events.push(`close ${code}`));

        connection.send("Hi ");
        const ended = connection.end();
        await server.waitForMessages(3);
        server.send({
            audio: Buffer.from("first").toString("base64"),
            isFinal: null,
            normalizedAlignment: { chars: ["H"], charStartTimesMs: [0], charsDurationsMs: [10] },
            alignment: { chars: ["H"], charStartTimesMs: [0], charDurationsMs: [10] },
        });
        server.send({
            audio: Buffer.from("second").toString("base64"),
            is_final: false,
            alignment: { chars: ["i"], char_start_times_ms: [0], char_durations_ms: [12] },
        });
        // A null audio chunk carries nothing to play.
        server.send({ audio: null, isFinal: null });
        server.send({ isFinal: true });
        server.socket?.close(1000);
        await ended;

        expect(chunks.map(({ audio }) => audio.toString())).toEqual(["first", "second"]);
        expect(chunks[0].alignment).toEqual({ chars: ["H"], charStartTimesMs: [0], charDurationsMs: [10] });
        expect(chunks[0].normalizedAlignment).toEqual({ chars: ["H"], charStartTimesMs: [0], charDurationsMs: [10] });
        expect(chunks[1].alignment).toEqual({ chars: ["i"], charStartTimesMs: [0], charDurationsMs: [12] });
        expect(chunks[1].normalizedAlignment).toBeUndefined();
        expect(events).toEqual(["audio", "audio", "final", "close 1000"]);
        expect(connection.isOpen()).toBe(false);
    });

    it("reports a server error through the ERROR event", async () => {
        const connection = await realtime().connect({ voiceId: VOICE_ID });
        const error = nextEvent(connection, TextToSpeechRealtimeEvents.ERROR);

        server.send({ message: "Invalid model", error: "invalid_request", code: 1008 });

        const received = (await error) as TextToSpeechRealtimeError;
        expect(received).toBeInstanceOf(TextToSpeechRealtimeError);
        expect(received.message).toBe("invalid_request: Invalid model");
        expect(received.body).toEqual({ message: "Invalid model", error: "invalid_request", code: 1008 });
        connection.close();
    });

    it("logs a server error instead of crashing when no ERROR listener is attached", async () => {
        const consoleError = jest.spyOn(console, "error").mockImplementation(() => {});
        const connection = await realtime().connect({ voiceId: VOICE_ID });
        const closed = nextEvent(connection, TextToSpeechRealtimeEvents.CLOSE);

        server.send({ message: "quota exceeded" });
        server.socket?.close(1008, "quota exceeded");

        expect(await closed).toEqual({ code: 1008, reason: "quota exceeded" });
        expect(consoleError).toHaveBeenCalledWith(expect.any(TextToSpeechRealtimeError));
    });

    it("rejects connect() when the handshake is refused", async () => {
        await server.close();
        server = new FakeServer({ verifyStatus: 401 });

        await expect(realtime().connect({ voiceId: VOICE_ID })).rejects.toThrow("the server answered 401");
    });

    it("rejects connect() when nothing is listening", async () => {
        const { baseUrl } = server;
        await server.close();
        server = new FakeServer();

        await expect(
            new TextToSpeechRealtime({ apiKey: API_KEY, baseUrl }).connect({ voiceId: VOICE_ID }),
        ).rejects.toThrow("Could not connect");
    });

    it("ignores empty text, and refuses text after end()", async () => {
        const connection = await realtime().connect({ voiceId: VOICE_ID });

        connection.send("");
        connection.send("Hi ");
        connection.send("", { flush: true });
        const ended = connection.end();
        expect(connection.end()).toBe(ended);
        expect(() => connection.send("more ")).toThrow("after end()");
        expect(() => connection.send("")).toThrow("after end()");
        expect(connection.isOpen()).toBe(false);

        expect(await server.waitForMessages(4)).toEqual([
            { text: " " },
            { text: "Hi " },
            { text: " ", flush: true },
            { text: "" },
        ]);
        server.send({ isFinal: true });
        server.socket?.close(1000);
        await ended;
    });

    it("rejects end() when the connection closes before the final message", async () => {
        const connection = await realtime().connect({ voiceId: VOICE_ID });
        connection.on(TextToSpeechRealtimeEvents.ERROR, () => {});
        const ended = connection.end();
        await server.waitForMessages(2);

        server.send({ message: "quota exceeded" });
        server.socket?.close(1008, "quota exceeded");

        await expect(ended).rejects.toThrow("closed before all audio was generated (1008 quota exceeded)");
        await expect(connection.end()).rejects.toBeInstanceOf(TextToSpeechRealtimeError);
    });

    it("rejects end() after close()", async () => {
        const connection = await realtime().connect({ voiceId: VOICE_ID });
        const closed = nextEvent(connection, TextToSpeechRealtimeEvents.CLOSE);

        connection.close();
        await closed;

        await expect(connection.end()).rejects.toThrow("closed before all audio was generated");
    });

    it("falls back to ELEVENLABS_API_KEY and forwards the client's custom headers, but not its credentials", async () => {
        const previous = process.env.ELEVENLABS_API_KEY;
        process.env.ELEVENLABS_API_KEY = "env_key";
        try {
            const connection = await realtime({
                headers: { "X-Trace": () => "trace-1", "xi-api-key": "stale_key", Empty: null },
            }).connect({ voiceId: VOICE_ID });

            const [{ headers }] = server.requests;
            expect(headers["xi-api-key"]).toBe("env_key");
            expect(headers["x-trace"]).toBe("trace-1");
            expect(headers.empty).toBeUndefined();
            connection.close();
        } finally {
            if (previous === undefined) delete process.env.ELEVENLABS_API_KEY;
            else process.env.ELEVENLABS_API_KEY = previous;
        }
    });

    it("keeps the workload identity token after a server error that is not about auth", async () => {
        const manager = { getToken: jest.fn(async () => "wif_token"), invalidate: jest.fn() };
        const auth = new WorkloadIdentityAuth(manager as unknown as TokenManager, async () => server.baseUrl, fetch);
        const connection = await realtime({ [WIF_AUTH]: auth }).connect({ voiceId: VOICE_ID });
        const error = nextEvent(connection, TextToSpeechRealtimeEvents.ERROR);

        server.send({ message: "Have not received a new text input for 20 seconds", error: "input_timeout_exceeded" });
        await error;

        expect(manager.invalidate).not.toHaveBeenCalled();
        connection.close();
    });

    it("upgrades an https base URL to wss", async () => {
        const sockets: string[] = [];
        const original = WebSocket.prototype.once;
        jest.spyOn(WebSocket.prototype, "once").mockImplementation(function (
            this: WebSocket,
            ...args: Parameters<typeof original>
        ) {
            if (!sockets.includes(this.url)) sockets.push(this.url);
            return original.apply(this, args);
        });

        await expect(
            new TextToSpeechRealtime({ apiKey: API_KEY, baseUrl: "https://127.0.0.1:1/" }).connect({
                voiceId: VOICE_ID,
            }),
        ).rejects.toThrow("Could not connect");
        expect(sockets).toEqual([`wss://127.0.0.1:1/v1/text-to-speech/${VOICE_ID}/stream-input`]);
    });
});
