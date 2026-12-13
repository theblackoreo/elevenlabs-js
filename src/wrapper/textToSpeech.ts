import { TextToSpeechClient as GeneratedTextToSpeech } from "../api/resources/textToSpeech/client/Client";
import { TextToSpeechRealtime } from "./realtime/textToSpeech";

export class TextToSpeech extends GeneratedTextToSpeech {
    private _realtime: TextToSpeechRealtime | undefined;

    /** Text to speech from text sent as it becomes available, over a WebSocket. */
    public get realtime(): TextToSpeechRealtime {
        if (!this._realtime) {
            this._realtime = new TextToSpeechRealtime(this._options);
        }
        return this._realtime;
    }
}
