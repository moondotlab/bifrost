package deepinfra_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/providers/deepinfra"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeepinfra(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer test-key", r.Header.Get("Authorization"))
		switch r.URL.Path {
		case "/v1/openai/models":
			fmt.Fprint(w, `{"data":[{"id":"hexgrad/Kokoro-82M","metadata":{"tags":["tts"]}},{"id":"openai/whisper-large-v3-turbo","metadata":{"tags":["stt"]}},{"id":"text","metadata":{"tags":["llm"]}}]}`)
		case "/v1/openai/audio/speech":
			if r.Header.Get("X-Empty") == "true" {
				return
			}
			data, err := io.ReadAll(r.Body)
			assert.NoError(t, err)
			assert.JSONEq(t, `{"input":"hello","model":"hexgrad/Kokoro-82M","voice":"af_bella","response_format":"mp3"}`, string(data))
			w.Header().Set("Content-Type", "audio/mpeg")
			fmt.Fprint(w, "ID3")
		case "/v1/openai/audio/transcriptions":
			if r.FormValue("model") == "other/asr" {
				assert.Equal(t, "json", r.FormValue("response_format"))
				fmt.Fprint(w, `{"text":"hello","usage":{"type":"duration","seconds":2.5}}`)
				return
			}
			assert.Equal(t, "openai/whisper-large-v3-turbo", r.FormValue("model"))
			assert.Equal(t, "verbose_json", r.FormValue("response_format"))
			file, h, err := r.FormFile("file")
			if !assert.NoError(t, err) {
				return
			}
			defer file.Close()
			assert.Equal(t, "test.wav", h.Filename)
			data, err := io.ReadAll(file)
			assert.NoError(t, err)
			assert.Equal(t, "RIFF", string(data))
			fmt.Fprint(w, `{"text":"hello","duration":1.25,"language":"en"}`)
		default:
			t.Errorf("unexpected route %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	p := deepinfra.NewDeepInfraProvider(&schemas.ProviderConfig{NetworkConfig: schemas.NetworkConfig{BaseURL: server.URL + "/v1/openai/", AllowPrivateNetwork: true}}, bifrost.NewNoOpLogger())
	require.Equal(t, schemas.DeepInfra, p.GetProviderKey())
	key := schemas.Key{ID: "k", Value: *schemas.NewSecretVar("test-key"), Models: schemas.WhiteList{"*"}}
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	defer ctx.Cancel()
	models, e := p.ListModels(ctx, []schemas.Key{key}, &schemas.BifrostListModelsRequest{Provider: schemas.DeepInfra})
	require.Nil(t, e)
	require.Len(t, models.Data, 2)
	for _, model := range models.Data {
		require.Equal(t, map[string]string{"deepinfra/openai/whisper-large-v3-turbo": "audio_transcription", "deepinfra/hexgrad/Kokoro-82M": "audio_speech"}[model.ID], model.Mode)
	}
	tts, e := p.Speech(ctx, key, &schemas.BifrostSpeechRequest{Model: "hexgrad/Kokoro-82M", Input: &schemas.SpeechInput{Input: "hello"}, Params: &schemas.SpeechParameters{VoiceConfig: &schemas.SpeechVoiceInput{Voice: new("af_bella")}, ResponseFormat: "mp3"}})
	require.Nil(t, e)
	require.Equal(t, "ID3", string(tts.Audio))
	req := &schemas.BifrostTranscriptionRequest{Model: "openai/whisper-large-v3-turbo", Input: &schemas.TranscriptionInput{File: []byte("RIFF"), Filename: "test.wav"}, Params: &schemas.TranscriptionParameters{ResponseFormat: new("text")}}
	stt, e := p.Transcription(ctx, key, req)
	require.Nil(t, e)
	require.Equal(t, "hello", stt.Text)
	require.Equal(t, 1.25, *stt.Usage.Seconds)
	require.Equal(t, "text", *req.Params.ResponseFormat)
	require.Nil(t, stt.Language)
	req.Model = "other/asr"
	req.Params.ResponseFormat = new("json")
	stt, e = p.Transcription(ctx, key, req)
	require.Nil(t, e)
	require.Equal(t, 2.5, *stt.Usage.Seconds)
	p.Network.ExtraHeaders = map[string]schemas.SecretVar{"X-Empty": *schemas.NewSecretVar("true")}
	_, e = p.Speech(ctx, key, &schemas.BifrostSpeechRequest{Model: "hexgrad/Kokoro-82M", Input: &schemas.SpeechInput{Input: "hello"}})
	require.NotNil(t, e)
	require.Equal(t, http.StatusBadGateway, *e.StatusCode)
	_, e = p.TranscriptionStream(ctx, nil, nil, key, req)
	require.NotNil(t, e)
	_, e = p.ChatCompletion(ctx, key, nil)
	require.NotNil(t, e)
}

func BenchmarkDeepInfraVoiceSelection(b *testing.B) {
	req := &schemas.BifrostSpeechRequest{ProviderVoices: map[schemas.ModelProvider]string{schemas.DeepInfra: "af_bella"}}
	for b.Loop() {
		req.ForProvider(schemas.DeepInfra)
	}
}
