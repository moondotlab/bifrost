package inworld_test

import (
	"encoding/json"
	"io"
	"testing"
	"time"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/providers/inworld"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/require"
)

func TestInworldTranscriptionSession(t *testing.T) {
	p := inworld.NewInworldProvider(&schemas.ProviderConfig{}, bifrost.NewNoOpLogger())
	url, err := p.RealtimeWebSocketURL(nil, schemas.Key{}, "inworld-stt-1", "transcription")
	require.Nil(t, err)
	require.Equal(t, "wss://api.inworld.ai/stt/v1/transcribe:streamBidirectional", url)
	tr, err := p.NewRealtimeTranslator(nil, schemas.Key{}, "inworld-stt-1")
	require.Nil(t, err)
	send := func(raw string) schemas.RealtimeTranslation {
		e, parseErr := schemas.ParseRealtimeEvent([]byte(raw))
		require.NoError(t, parseErr)
		out, sendErr := tr.ToProvider(e)
		require.NoError(t, sendErr)
		return out
	}
	require.Contains(t, string(tr.Open().Client[0]), "session.created")
	update := send(`{"type":"session.update","session":{"type":"transcription","audio":{"input":{"format":{"type":"audio/pcm","rate":16000},"transcription":{"model":"inworld/inworld-stt-1"},"turn_detection":null}}}}`)
	require.Contains(t, string(update.Provider[0]), "inworld/inworld-stt-1")
	require.Contains(t, string(update.Client[0]), "session.updated")
	require.JSONEq(t, `{"audioChunk":{"content":"AQI="}}`, string(send(`{"type":"input_audio_buffer.append","audio":"AQI="}`).Provider[0]))
	for _, text := range []string{"he", "hello", "hallo"} {
		out, e := tr.ToClient(json.RawMessage(`{"result":{"transcription":{"transcript":"` + text + `","isFinal":false}}}`))
		require.NoError(t, e)
		require.Contains(t, string(out.Client[0]), `"transcript":"`+text+`"`)
	}
	require.JSONEq(t, `{"endTurn":{}}`, string(send(`{"type":"input_audio_buffer.commit"}`).Provider[0]))
	out, e := tr.ToClient(json.RawMessage(`{"result":{"transcription":{"transcript":"Hallo!","isFinal":true}}}`))
	require.NoError(t, e)
	require.Contains(t, string(out.Client[0]), "transcription.completed")
	require.Contains(t, string(out.Client[0]), "Hallo!")
	send(`{"type":"input_audio_buffer.append","audio":"AQI="}`)
	early, e := tr.ToClient(json.RawMessage(`{"result":{"transcription":{"transcript":"Early","isFinal":true}}}`))
	require.NoError(t, e)
	require.Contains(t, string(early.Client[0]), "transcription.delta")
	committed := send(`{"type":"input_audio_buffer.commit"}`)
	require.Empty(t, committed.Provider)
	require.Contains(t, string(committed.Client[1]), "transcription.completed")
}

type speechWire struct {
	incoming chan string
	sent     []string
}

func (w *speechWire) ReadMessage() (int, []byte, error) {
	v, ok := <-w.incoming
	if !ok {
		return 0, nil, io.EOF
	}
	return 1, []byte(v), nil
}
func (w *speechWire) WriteMessage(_ int, b []byte) error {
	w.sent = append(w.sent, string(b))
	return nil
}
func (w *speechWire) Close() error { close(w.incoming); return nil }

func TestInworldSpeechSession(t *testing.T) {
	p := inworld.NewInworldProvider(&schemas.ProviderConfig{}, bifrost.NewNoOpLogger())
	w := &speechWire{incoming: make(chan string, 8)}
	req := &schemas.BifrostSpeechRequest{Model: "inworld-tts-2", Params: &schemas.SpeechParameters{VoiceConfig: &schemas.SpeechVoiceInput{Voice: new("Ashley")}, ResponseFormat: "pcm"}}
	s, failure := p.OpenSpeechSession(nil, schemas.Key{Value: *schemas.NewSecretVar("Basic dGVzdA==")}, req, func(_ *schemas.BifrostContext, url string, h map[string]string) (schemas.RealtimeUpstream, *schemas.BifrostError) {
		require.Equal(t, "wss://api.inworld.ai/tts/v1/voice:streamBidirectional", url)
		require.Equal(t, "Basic dGVzdA==", h["Authorization"])
		return w, nil
	})
	require.Nil(t, failure)
	defer s.Close()
	require.Contains(t, w.sent[0], `"sampleRateHertz":24000`)
	require.NoError(t, s.SendText("first"))
	require.NoError(t, s.Flush())
	// Fill the event queue, then leave the provider reader blocked on one
	// more delta. Cancelling must work even while the client is not reading.
	for i := 0; i < cap(s.Events())+1; i++ {
		w.incoming <- `{"result":{"contextId":"1","audioChunk":{"audioContent":"AgI="}}}`
	}
	require.Eventually(t, func() bool { return len(s.Events()) == cap(s.Events()) }, time.Second, time.Millisecond)
	cancelled := make(chan error, 1)
	go func() { cancelled <- s.Cancel() }()
	select {
	case err := <-cancelled:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("cancellation blocked by outstanding audio")
	}

	require.NoError(t, s.SendText("second"))
	require.NoError(t, s.End())
	require.Contains(t, w.sent[len(w.sent)-1], "close_context")
	w.incoming <- `{"result":{"contextId":"1","audioChunk":{"audioContent":"AQI="}}}`
	w.incoming <- `{"result":{"contextId":"2","audioChunk":{"audioContent":"AwQ="}}}`
	w.incoming <- `{"result":{"contextId":"2","flushCompleted":{}}}`
	w.incoming <- `{"result":{"contextId":"2","contextClosed":{}}}`
	for _, kind := range []schemas.SpeechSessionEventType{schemas.SpeechSessionEventCancelled, schemas.SpeechSessionEventAudioDelta, schemas.SpeechSessionEventSegmentDone, schemas.SpeechSessionEventAudioDone} {
		select {
		case event := <-s.Events():
			require.NotNil(t, event)
			require.Equal(t, kind, event.Type)
			if kind == schemas.SpeechSessionEventAudioDelta {
				require.Equal(t, "AwQ=", event.Audio)
			}
		case <-time.After(time.Second):
			t.Fatal("missing speech event")
		}
	}
	_, ok := <-s.Events()
	require.False(t, ok)
	require.Nil(t, s.Err())
}

func BenchmarkInworldRealtime(b *testing.B) {
	p := inworld.NewInworldProvider(&schemas.ProviderConfig{}, bifrost.NewNoOpLogger())
	tr, _ := p.NewRealtimeTranslator(nil, schemas.Key{}, "inworld-stt-1")
	update, _ := schemas.ParseRealtimeEvent([]byte(`{"type":"session.update","session":{"audio":{"input":{"format":{"type":"audio/pcm","rate":16000}}}}}`))
	if _, err := tr.ToProvider(update); err != nil {
		b.Fatal(err)
	}
	packet := &schemas.BifrostRealtimeEvent{Type: schemas.RTEventInputAudioAppend, Audio: make([]byte, 4800)}
	for b.Loop() {
		if _, err := tr.ToProvider(packet); err != nil {
			b.Fatal(err)
		}
	}
}
