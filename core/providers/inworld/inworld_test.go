package inworld_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/providers/inworld"
	"github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInworld(t *testing.T) {
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()
	key := schemas.Key{ID: "k", Value: *schemas.NewSecretVar("dGVzdA=="), Models: schemas.WhiteList{"inworld-stt-1", "inworld-tts-2"}, BlacklistedModels: schemas.BlackList{"inworld-tts-2"}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Basic dGVzdA==" {
			w.WriteHeader(401)
			fmt.Fprint(w, `{"message":"invalid credential"}`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		data, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		switch r.URL.RequestURI() {
		case "/voices/v1/voices?pageSize=1":
			assert.Equal(t, "GET", r.Method)
			fmt.Fprint(w, `{"voices":[]}`)
		case "/tts/v1/voice":
			assert.Equal(t, "POST", r.Method)
			assert.JSONEq(t, `{"text":"你好","language":"zh","voiceId":"Ashley","modelId":"inworld-tts-2","audioConfig":{"audioEncoding":"MP3","bitRate":64000,"speakingRate":1.1}}`, string(data))
			fmt.Fprint(w, `{"audioContent":"SUQz","usage":{"processedCharactersCount":7}}`)
		case "/stt/v1/transcribe":
			assert.JSONEq(t, `{"transcribeConfig":{"modelId":"inworld/inworld-stt-1","audioEncoding":"AUTO_DETECT","language":"zh"},"audioData":{"content":"UklGRg=="}}`, string(data))
			fmt.Fprint(w, `{"transcription":{"transcript":"你好"},"usage":{"transcribedAudioMs":1234}}`)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	p := inworld.NewInworldProvider(&schemas.ProviderConfig{NetworkConfig: schemas.NetworkConfig{BaseURL: server.URL + "/", AllowPrivateNetwork: true}}, bifrost.NewNoOpLogger())
	require.Equal(t, schemas.Inworld, p.GetProviderKey())
	models, e := p.ListModels(ctx, []schemas.Key{key}, &schemas.BifrostListModelsRequest{Provider: schemas.Inworld})
	require.Nil(t, e)
	require.Len(t, models.Data, 1)
	require.Equal(t, "inworld/inworld-stt-1", models.Data[0].ID)
	bad := key
	bad.Value = *schemas.NewSecretVar("bad")
	_, e = p.ListModels(ctx, []schemas.Key{bad}, &schemas.BifrostListModelsRequest{Provider: schemas.Inworld})
	require.NotNil(t, e)
	require.Equal(t, 401, *e.StatusCode)
	req := &schemas.BifrostSpeechRequest{Model: "inworld-tts-2", Input: &schemas.SpeechInput{Input: "你好"}, Params: &schemas.SpeechParameters{VoiceConfig: &schemas.SpeechVoiceInput{Voice: new("Ashley")}, LanguageCode: new("zh"), Speed: new(1.1)}}
	tts, e := p.Speech(ctx, key, req)
	require.Nil(t, e)
	require.Equal(t, "ID3", string(tts.Audio))
	require.Equal(t, 7, tts.Usage.InputChars)
	require.Nil(t, tts.ExtraFields.RawRequest)
	require.Equal(t, 3, (&inworld.InworldSpeechResponse{}).ToBifrostSpeechResponse("中🙂").Usage.InputChars)
	for format, encoding := range map[string]string{"pcm": "PCM", "wav": "WAV", "flac": "FLAC", "opus": "OGG_OPUS"} {
		req.Params.ResponseFormat = format
		got, err := inworld.ToInworldSpeechRequest(req)
		require.NoError(t, err)
		require.Equal(t, encoding, got.AudioConfig.Encoding)
	}
	req.Params.ResponseFormat = "aac"
	_, e = p.Speech(ctx, key, req)
	require.Equal(t, 400, *e.StatusCode)
	transcribe := &schemas.BifrostTranscriptionRequest{Model: "inworld-stt-1", Input: &schemas.TranscriptionInput{Filename: "audio.wav", File: []byte("RIFF")}, Params: &schemas.TranscriptionParameters{Language: new("zh")}}
	stt, e := p.Transcription(ctx, key, transcribe)
	require.Nil(t, e)
	require.Equal(t, "你好", stt.Text)
	require.Equal(t, 1.234, *stt.Usage.Seconds)
	transcribe.Input.Filename = "audio.pcm"
	pcm, err := inworld.ToInworldTranscriptionRequest(transcribe)
	require.NoError(t, err)
	require.Equal(t, "LINEAR16", pcm.Config.Encoding)
	require.Equal(t, 16000, pcm.Config.SampleRate)
	require.Equal(t, 1, pcm.Config.Channels)
	_, e = p.SpeechStream(ctx, nil, nil, key, req)
	require.NotNil(t, e)
	_, e = p.ChatCompletion(ctx, key, nil)
	require.NotNil(t, e)
}

func TestInworldInvalidResponse(t *testing.T) {
	for _, payload := range []string{`<html>unavailable</html>`, `{}`, `{"audioContent":"%%%"}`, `null`, `{"transcription":{}}`} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, payload) }))
		p := inworld.NewInworldProvider(&schemas.ProviderConfig{NetworkConfig: schemas.NetworkConfig{BaseURL: server.URL, AllowPrivateNetwork: true}}, bifrost.NewNoOpLogger())
		ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
		key := schemas.Key{Value: *schemas.NewSecretVar("fake")}
		_, e := p.Speech(ctx, key, &schemas.BifrostSpeechRequest{Model: "inworld-tts-2", Input: &schemas.SpeechInput{Input: "test"}, Params: &schemas.SpeechParameters{VoiceConfig: &schemas.SpeechVoiceInput{Voice: new("Ashley")}}})
		require.NotNil(t, e)
		require.Equal(t, new(http.StatusBadGateway), e.StatusCode)
		_, e = p.Transcription(ctx, key, &schemas.BifrostTranscriptionRequest{Model: "inworld-stt-1", Input: &schemas.TranscriptionInput{File: []byte("test")}})
		require.NotNil(t, e)
		require.Equal(t, new(http.StatusBadGateway), e.StatusCode)
		server.Close()
		ctx.Cancel()
	}
}

func BenchmarkInworldAudio(b *testing.B) {
	r := &schemas.BifrostTranscriptionRequest{Model: "inworld-stt-1", Input: &schemas.TranscriptionInput{File: make([]byte, 32000), Filename: "audio.pcm"}}
	for b.Loop() {
		req, _ := inworld.ToInworldTranscriptionRequest(r)
		utils.MarshalProviderRequest(req)
	}
}
