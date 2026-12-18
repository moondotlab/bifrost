package inworld

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

var _ schemas.RealtimeProvider = (*InworldProvider)(nil)
var _ schemas.RealtimeTranslatorProvider = (*InworldProvider)(nil)

func (p *InworldProvider) wsBase() string {
	return strings.Replace(strings.Replace(p.Network.BaseURL, "https://", "wss://", 1), "http://", "ws://", 1)
}
func (p *InworldProvider) RealtimeHeaders(_ *schemas.BifrostContext, k schemas.Key) (map[string]string, *schemas.BifrostError) {
	h := map[string]string{"Authorization": "Basic " + strings.TrimPrefix(strings.TrimSpace(k.Value.GetValue()), "Basic ")}
	for name, value := range p.Network.ExtraHeaders {
		if !strings.EqualFold(name, "Authorization") {
			h[name] = value.GetValue()
		}
	}
	return h, nil
}
func (p *InworldProvider) SupportsRealtimeAPI() bool    { return true }
func (p *InworldProvider) SupportsRealtimeWebRTC() bool { return false }
func (p *InworldProvider) ExchangeRealtimeWebRTCSDP(*schemas.BifrostContext, schemas.Key, string, string, json.RawMessage) (string, *schemas.BifrostError) {
	return "", utils.NewUnsupportedOperationError(schemas.RealtimeRequest, schemas.Inworld)
}
func (p *InworldProvider) RealtimeWebSocketURL(_ *schemas.BifrostContext, _ schemas.Key, model, intent string) (string, *schemas.BifrostError) {
	if intent != "transcription" || !streamSTTModel(model) {
		return "", utils.NewBifrostBadRequestError("expected Inworld STT with intent=transcription")
	}
	return p.wsBase() + "/stt/v1/transcribe:streamBidirectional", nil
}
func streamSTTModel(model string) bool                            { return model == "inworld-stt-1" || model == "inworld-stt-1.5" }
func (p *InworldProvider) RealtimeWebSocketSubprotocol() string   { return "" }
func (p *InworldProvider) RealtimeWebRTCDataChannelLabel() string { return "" }
func (p *InworldProvider) ToBifrostRealtimeEvent(raw json.RawMessage) (*schemas.BifrostRealtimeEvent, error) {
	return schemas.ParseRealtimeEvent(raw)
}
func (p *InworldProvider) ToProviderRealtimeEvent(*schemas.BifrostRealtimeEvent) (json.RawMessage, error) {
	return nil, errors.New("Inworld requires a transcription session")
}
func (p *InworldProvider) ShouldStartRealtimeTurn(e *schemas.BifrostRealtimeEvent) bool {
	return e.Type == schemas.RTEventInputAudioCommit
}
func (p *InworldProvider) RealtimeTurnFinalEvent() schemas.RealtimeEventType {
	return schemas.RTEventInputAudioTransCompleted
}
func (p *InworldProvider) ShouldForwardRealtimeEvent(*schemas.BifrostRealtimeEvent) bool { return true }
func (p *InworldProvider) ShouldAccumulateRealtimeOutput(t schemas.RealtimeEventType) bool {
	return t == schemas.RTEventInputAudioTransCompleted
}
func (p *InworldProvider) NewRealtimeTranslator(_ *schemas.BifrostContext, _ schemas.Key, model string) (schemas.RealtimeTranslator, *schemas.BifrostError) {
	if !streamSTTModel(model) {
		return nil, utils.NewBifrostBadRequestError("unsupported Inworld transcription model")
	}
	return &transcriber{model: model}, nil
}

// The gateway serializes both directions. One manual turn is in flight at a time.
type transcriber struct {
	model, partial, prefix  string
	finalAt                 int
	configured, committed   bool
	samples, turn, sequence int
}
type fields = map[string]any

func frame(v fields) json.RawMessage { b, _ := json.Marshal(v); return b }
func (t *transcriber) event(kind string, data fields) json.RawMessage {
	t.sequence++
	data["type"] = kind
	data["event_id"] = fmt.Sprintf("event_%d", t.sequence)
	return frame(data)
}
func (t *transcriber) item() string { return fmt.Sprintf("item_%d", t.turn) }
func (t *transcriber) session() fields {
	return fields{"session": fields{"type": "transcription", "audio": fields{"input": fields{"format": fields{"type": "audio/pcm", "rate": 16000}, "turn_detection": nil, "transcription": fields{"model": t.model}}}}}
}
func (t *transcriber) Open() schemas.RealtimeTranslation {
	return schemas.RealtimeTranslation{Client: []json.RawMessage{t.event("session.created", t.session())}}
}
func (t *transcriber) Close(int, string) schemas.RealtimeTranslation {
	return schemas.RealtimeTranslation{}
}
func (t *transcriber) ToProvider(e *schemas.BifrostRealtimeEvent) (out schemas.RealtimeTranslation, err error) {
	switch e.Type {
	case schemas.RTEventSessionUpdate:
		input := utils.GetJSONField(e.RawData, "session.audio.input")
		if t.configured || input.Get("format.type").String() != "audio/pcm" || input.Get("format.rate").Int() != 16000 || input.Get("turn_detection").Value() != nil {
			return out, errors.New("expected a single manual PCM16 16000 Hz transcription session")
		}
		t.configured = true
		out.Provider = []json.RawMessage{frame(fields{"transcribeConfig": fields{"modelId": "inworld/" + t.model, "audioEncoding": "LINEAR16", "sampleRateHertz": 16000, "numberOfChannels": 1, "inworldSttV1Config": fields{"vadThreshold": 0}}})}
		out.Client = []json.RawMessage{t.event("session.updated", t.session())}
	case schemas.RTEventInputAudioAppend:
		audio := e.Audio
		if len(audio) == 0 {
			audio, err = base64.StdEncoding.DecodeString(utils.GetJSONField(e.RawData, "audio").String())
			if err != nil {
				return out, errors.New("invalid PCM encoding")
			}
		}
		if !t.configured || t.committed || len(audio) == 0 || len(audio)%2 != 0 {
			return out, errors.New("expected PCM16 audio in an open turn")
		}
		t.samples += len(audio) / 2
		out.Provider = []json.RawMessage{frame(fields{"audioChunk": fields{"content": audio}})}
	case schemas.RTEventInputAudioCommit:
		if t.samples == 0 || t.committed {
			return out, errors.New("no uncommitted audio")
		}
		t.committed = true
		out.Provider = []json.RawMessage{json.RawMessage(`{"endTurn":{}}`)}
		out.Client = []json.RawMessage{t.event("input_audio_buffer.committed", fields{"item_id": t.item()})}
		if t.finalAt == t.samples {
			out.Provider = nil
			out.Client = append(out.Client, t.complete(t.prefix))
		}
	default:
		return out, errors.New("unsupported Inworld transcription event")
	}
	return out, nil
}
func (t *transcriber) ToClient(raw json.RawMessage) (out schemas.RealtimeTranslation, err error) {
	var f struct {
		Error  json.RawMessage
		Result struct {
			Status        struct{ Code int }
			Transcription *struct {
				Transcript string
				IsFinal    bool
			}
		}
	}
	if json.Unmarshal(raw, &f) != nil || len(f.Error) > 0 || f.Result.Status.Code != 0 {
		return out, errors.New("Inworld transcription failed")
	}
	v := f.Result.Transcription
	if v == nil || t.samples == 0 {
		return out, nil
	}
	// Even a provider-side segment boundary must not submit an unfinished
	// manual turn. Keep its text when subsequent audio starts another segment.
	text := t.prefix + v.Transcript
	if v.IsFinal && t.committed {
		out.Client = []json.RawMessage{t.complete(text)}
		return out, nil
	}
	if v.IsFinal {
		t.finalAt = t.samples
		t.prefix = text
	}
	if t.partial != text {
		delta := ""
		if strings.HasPrefix(text, t.partial) {
			delta = strings.TrimPrefix(text, t.partial)
		}
		t.partial = text
		data := fields{"item_id": t.item(), "content_index": 0, "transcript": text, "delta": delta}
		out.Client = []json.RawMessage{t.event(string(schemas.RTEventInputAudioTransDelta), data)}
	}
	return out, nil
}

func (t *transcriber) complete(text string) json.RawMessage {
	data := fields{"item_id": t.item(), "content_index": 0, "transcript": text,
		"usage": fields{"type": "duration", "seconds": float64(t.samples) / 16000}}
	t.turn++
	t.committed = false
	t.samples, t.finalAt = 0, 0
	t.partial, t.prefix = "", ""
	return t.event(string(schemas.RTEventInputAudioTransCompleted), data)
}
