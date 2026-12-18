package inworld

import (
	"errors"
	"path/filepath"
	"strings"

	"github.com/maximhq/bifrost/core/schemas"
)

func ToInworldTranscriptionRequest(r *schemas.BifrostTranscriptionRequest) (*InworldTranscriptionRequest, error) {
	if r == nil || r.Model == "" || r.Input == nil || len(r.Input.File) == 0 {
		return nil, errors.New("model and audio file are required")
	}
	// Bifrost consumes the provider prefix. The STT API needs the namespace back.
	model := r.Model
	if !strings.Contains(model, "/") {
		model = "inworld/" + model
	}
	cfg := InworldTranscribeConfig{ModelID: model, Encoding: "AUTO_DETECT"}
	format := strings.TrimPrefix(filepath.Ext(r.Input.Filename), ".")
	if p := r.Params; p != nil {
		cfg.Language = p.Language
		if p.Format != nil && *p.Format != "" {
			format = *p.Format
		}
		if p.ResponseFormat != nil && *p.ResponseFormat != "" && *p.ResponseFormat != "json" && *p.ResponseFormat != "text" {
			return nil, errors.New("inworld transcription supports json and text")
		}
	}
	switch strings.ToLower(format) {
	case "pcm", "linear16", "pcm_s16le_16", "s16le":
		if len(r.Input.File)%2 != 0 {
			return nil, errors.New("expected complete 16-bit PCM samples")
		}
		cfg.Encoding = "LINEAR16"
		cfg.SampleRate = 16000
		cfg.Channels = 1
	}
	out := &InworldTranscriptionRequest{Config: cfg}
	out.AudioData.Content = r.Input.File
	return out, nil
}

func (r *InworldTranscriptionResponse) ToBifrostTranscriptionResponse() *schemas.BifrostTranscriptionResponse {
	if r.Transcription == nil || r.Transcription.Transcript == nil {
		return nil
	}
	out := &schemas.BifrostTranscriptionResponse{Text: *r.Transcription.Transcript}
	if ms := r.Usage.Milliseconds; ms != nil && *ms >= 0 {
		seconds := *ms / 1000
		out.Duration = &seconds
		out.Usage = &schemas.TranscriptionUsage{Type: "duration", Seconds: &seconds}
	}
	return out
}
